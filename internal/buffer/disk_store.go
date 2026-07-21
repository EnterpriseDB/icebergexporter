// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

package buffer

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/gofrs/flock"
	"go.uber.org/zap"
)

// sanitiseTableName makes a table name safe to use as a filesystem path
// component. Characters outside [A-Za-z0-9_-] are replaced with '_'. OTel
// table names (otel_traces, otel_metrics_gauge, etc.) are already safe;
// this is defensive against future naming conventions.
func sanitiseTableName(t string) string {
	if t == "" {
		return "_"
	}
	var b strings.Builder
	b.Grow(len(t))
	for _, r := range t {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('_')
		}
	}
	return b.String()
}

const (
	activeFilename     = "active.ipc"
	pendingFilenameFmt = "pending-%06d.ipc"
	dirLockFilename    = ".lock"
)

var pendingFilenameRE = regexp.MustCompile(`^pending-(\d+)\.ipc$`)

// syncDirectory persists directory-entry changes such as creates, renames,
// and removals after the affected file data has been synchronised.
func syncDirectory(path string) error {
	dir, err := os.Open(path) // #nosec G304 -- path is the configured spill directory.
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// pendingFile is a sealed record file awaiting flush.
type pendingFile struct {
	path      string
	bytes     int64
	rotatedAt time.Time
}

// schemaFieldList renders an Arrow schema as a compact "[name:type, …]" list
// for use in error messages — Schema.String produces a multi-line dump that
// is hard to read when tailed in logs.
func schemaFieldList(s *arrow.Schema) string {
	if s == nil {
		return "<nil>"
	}
	fields := s.Fields()
	parts := make([]string, len(fields))
	for i, f := range fields {
		parts[i] = f.Name + ":" + f.Type.String()
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// diskStore is an Arrow-IPC-stream-backed recordStore. Records are appended
// to a single active.ipc file. On Drain, the active file is rotated to a new
// pending-NNNNNN.ipc and all pending files are read back as the drained set;
// they are deleted only when the caller invokes commit (i.e. flush succeeded).
//
// Layout per buffer:
//
//	<dir>/active.ipc           — currently being written
//	<dir>/pending-NNNNNN.ipc   — drained-but-not-committed records
//	<dir>/.lock                — exclusive directory lock (flock)
//
// Crash recovery on construction: any orphaned active.ipc is renamed to a
// fresh pending file, and existing pending files roll into the drained set so
// the next Drain picks them up.
//
// When fsync is enabled, each appended Arrow record batch is synchronised
// before Append returns. Directory metadata is also synchronised after file
// creation, rotation, recovery, and removal. This improves durability across
// OS crashes and power loss at the cost of write latency.
//
// Concurrency is provided by the enclosing SignalBuffer's mu and flushMu;
// diskStore itself is not internally synchronised. Cross-process exclusion
// is enforced by an exclusive flock on <dir>/.lock taken at construction
// and held until Close.
type diskStore struct {
	dir             string
	lock            *flock.Flock
	logger          *zap.Logger
	fsync           bool
	fileSync        func(*os.File) error
	directorySync   func(string) error
	activeDirSynced bool

	activeFile   *os.File
	activeWriter *ipc.Writer
	activeRows   int64
	activeSchema *arrow.Schema

	drainingFiles []pendingFile // sorted ascending by sequence (== rotatedAt)
	drainingRows  int64
	drainingBytes int64

	nextSeq uint64
	alloc   memory.Allocator
}

// newDiskStore creates a disk-backed record store rooted at dir. The directory
// is created if missing and an exclusive flock is acquired on <dir>/.lock to
// prevent two processes from sharing the same spill directory. Any
// pre-existing active/pending files (e.g. from a previous crashed run) are
// recovered into the drained set.
//
// logger may be nil; if nil, no operational warnings are emitted.
func newDiskStore(dir string, fsync bool, alloc memory.Allocator, logger *zap.Logger) (*diskStore, error) {
	if alloc == nil {
		alloc = memory.DefaultAllocator
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create spill dir %s: %w", dir, err)
	}

	lockPath := filepath.Join(dir, dirLockFilename)
	lk := flock.New(lockPath)
	locked, err := lk.TryLock()
	if err != nil {
		return nil, fmt.Errorf("acquire spill dir lock %s: %w", lockPath, err)
	}
	if !locked {
		return nil, fmt.Errorf("spill dir %s is locked by another process", dir)
	}

	s := &diskStore{
		dir:           dir,
		lock:          lk,
		alloc:         alloc,
		logger:        logger,
		fsync:         fsync,
		fileSync:      func(file *os.File) error { return file.Sync() },
		directorySync: syncDirectory,
	}
	if err := s.recover(); err != nil {
		_ = lk.Unlock()
		return nil, fmt.Errorf("recover spill dir %s: %w", dir, err)
	}
	s.logger.Info("disk-backed buffer ready",
		zap.String("dir", dir),
		zap.Bool("fsync", fsync),
		zap.Int("recovered_pending_files", len(s.drainingFiles)),
		zap.Int64("recovered_rows", s.drainingRows),
		zap.Int64("recovered_bytes", s.drainingBytes),
	)
	return s, nil
}

func (s *diskStore) recover() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("read dir: %w", err)
	}

	// Collect pending entries with their parsed sequence numbers so we can
	// sort numerically rather than lexicographically. The %06d format width
	// is presentation-only; sequences past 999_999 widen and would defeat a
	// string sort.
	type pendingEntry struct {
		seq  uint64
		path string
	}

	var maxSeq uint64
	activePath := filepath.Join(s.dir, activeFilename)
	activeExists := false
	var pendings []pendingEntry

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == activeFilename {
			activeExists = true
			continue
		}
		if name == dirLockFilename {
			continue
		}
		m := pendingFilenameRE.FindStringSubmatch(name)
		if m == nil {
			continue
		}
		seq, err := strconv.ParseUint(m[1], 10, 64)
		if err != nil {
			continue
		}
		if seq > maxSeq {
			maxSeq = seq
		}
		pendings = append(pendings, pendingEntry{seq: seq, path: filepath.Join(s.dir, name)})
	}

	s.nextSeq = maxSeq + 1

	// Promote orphaned active.ipc to a pending file with the next sequence,
	// so it sorts after every existing pending.
	if activeExists {
		target := filepath.Join(s.dir, fmt.Sprintf(pendingFilenameFmt, s.nextSeq))
		if err := os.Rename(activePath, target); err != nil {
			return fmt.Errorf("promote orphaned active.ipc: %w", err)
		}
		if s.fsync {
			if err := s.directorySync(s.dir); err != nil {
				return fmt.Errorf("sync spill directory after recovering active file: %w", err)
			}
		}
		s.logger.Info("recovered orphaned active stream",
			zap.String("dir", s.dir),
			zap.String("promoted_to", filepath.Base(target)),
		)
		pendings = append(pendings, pendingEntry{seq: s.nextSeq, path: target})
		s.nextSeq++
	}

	sort.Slice(pendings, func(i, j int) bool { return pendings[i].seq < pendings[j].seq })

	for _, pe := range pendings {
		info, err := os.Stat(pe.path)
		if err != nil {
			return fmt.Errorf("stat pending file %s: %w", pe.path, err)
		}
		rows, err := s.countRowsInIPC(pe.path)
		if err != nil {
			return fmt.Errorf("count rows in %s: %w", pe.path, err)
		}
		s.drainingFiles = append(s.drainingFiles, pendingFile{
			path:      pe.path,
			bytes:     info.Size(),
			rotatedAt: info.ModTime(),
		})
		s.drainingRows += rows
		s.drainingBytes += info.Size()
	}
	return nil
}

func (s *diskStore) Append(rec arrow.RecordBatch) error {
	if s.activeWriter == nil {
		if err := s.openActive(rec.Schema()); err != nil {
			return err
		}
	} else if !s.activeSchema.Equal(rec.Schema()) {
		return fmt.Errorf("buffer schema mismatch: active stream fields=%s, record fields=%s",
			schemaFieldList(s.activeSchema), schemaFieldList(rec.Schema()))
	}

	if err := s.activeWriter.Write(rec); err != nil {
		// The writer is now in an undefined state. Try to preserve any
		// records that were successfully written before this failure by
		// rotating the active file to a pending file (truncated tails are
		// tolerated by the reader). If rotation also fails, discard the
		// active file entirely so the next Append starts clean.
		s.handleWriteFailure()
		return fmt.Errorf("write to active stream: %w", err)
	}
	s.activeRows += rec.NumRows()
	if s.fsync {
		if err := s.fileSync(s.activeFile); err != nil {
			return fmt.Errorf("sync active file after append: %w", err)
		}
		if !s.activeDirSynced {
			if err := s.directorySync(s.dir); err != nil {
				return fmt.Errorf("sync spill directory after creating active file: %w", err)
			}
			s.activeDirSynced = true
		}
	}
	return nil
}

// handleWriteFailure attempts to salvage the active stream after a Write
// error. State is reset to "no active stream" on either path so subsequent
// Append calls open a fresh file.
func (s *diskStore) handleWriteFailure() {
	if s.activeRows == 0 {
		// Nothing successfully written; just drop the file.
		s.closeActiveDiscarding()
		return
	}
	if err := s.rotateActive(); err != nil {
		s.logger.Warn("rotating poisoned active stream failed; discarding pending records",
			zap.String("dir", s.dir),
			zap.Error(err))
		s.closeActiveDiscarding()
	}
}

func (s *diskStore) openActive(schema *arrow.Schema) error {
	path := filepath.Join(s.dir, activeFilename)
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create active file: %w", err)
	}
	w := ipc.NewWriter(f, ipc.WithSchema(schema), ipc.WithAllocator(s.alloc))
	s.activeFile = f
	s.activeWriter = w
	s.activeSchema = schema
	s.activeRows = 0
	s.activeDirSynced = false
	return nil
}

func (s *diskStore) Drain() ([]arrow.RecordBatch, int64, func(), error) {
	// Rotate active stream to a pending file if it has any records.
	if s.activeWriter != nil && s.activeRows > 0 {
		if err := s.rotateActive(); err != nil {
			return nil, 0, nil, err
		}
	} else if s.activeWriter != nil {
		// Active is open but empty — discard the empty file rather than rotating.
		s.closeActiveDiscarding()
	}

	if len(s.drainingFiles) == 0 {
		return nil, 0, func() {}, nil
	}

	var allRecords []arrow.RecordBatch
	for _, pf := range s.drainingFiles {
		recs, err := s.readIPCFile(pf.path)
		if err != nil {
			for _, r := range allRecords {
				r.Release()
			}
			return nil, 0, nil, fmt.Errorf("read %s: %w", pf.path, err)
		}
		allRecords = append(allRecords, recs...)
	}

	rows := s.drainingRows
	snapshot := make([]pendingFile, len(s.drainingFiles))
	copy(snapshot, s.drainingFiles)

	commit := func() {
		// Clear in-memory state immediately so the store reflects the committed
		// view; then delete files. Failures to remove a file are logged — the
		// orphan would be picked up by recovery on next startup and could cause
		// a duplicate flush, so this is operationally significant.
		s.drainingFiles = nil
		s.drainingRows = 0
		s.drainingBytes = 0

		removed := false
		for _, pf := range snapshot {
			if err := os.Remove(pf.path); err != nil && !os.IsNotExist(err) {
				s.logger.Error("failed to remove committed pending file; recovery may re-flush",
					zap.String("path", pf.path),
					zap.Error(err))
			} else if err == nil {
				removed = true
			}
		}
		if s.fsync && removed {
			if err := s.directorySync(s.dir); err != nil {
				s.logger.Error("failed to sync spill directory after removing committed files; recovery may re-flush",
					zap.String("dir", s.dir),
					zap.Error(err))
			}
		}
	}

	return allRecords, rows, commit, nil
}

func (s *diskStore) rotateActive() error {
	if err := s.activeWriter.Close(); err != nil {
		return fmt.Errorf("close active writer: %w", err)
	}
	if s.fsync {
		if err := s.fileSync(s.activeFile); err != nil {
			return fmt.Errorf("sync active file before rotation: %w", err)
		}
	}
	if err := s.activeFile.Close(); err != nil {
		return fmt.Errorf("close active file: %w", err)
	}

	activePath := filepath.Join(s.dir, activeFilename)
	target := filepath.Join(s.dir, fmt.Sprintf(pendingFilenameFmt, s.nextSeq))
	if err := os.Rename(activePath, target); err != nil {
		return fmt.Errorf("rotate active to %s: %w", target, err)
	}
	info, err := os.Stat(target)
	if err != nil {
		return fmt.Errorf("stat rotated file %s: %w", target, err)
	}

	s.drainingFiles = append(s.drainingFiles, pendingFile{
		path:      target,
		bytes:     info.Size(),
		rotatedAt: time.Now(),
	})
	s.drainingRows += s.activeRows
	s.drainingBytes += info.Size()
	s.nextSeq++

	s.activeWriter = nil
	s.activeFile = nil
	s.activeSchema = nil
	s.activeRows = 0
	s.activeDirSynced = false

	if s.fsync {
		if err := s.directorySync(s.dir); err != nil {
			return fmt.Errorf("sync spill directory after rotation: %w", err)
		}
	}
	return nil
}

func (s *diskStore) closeActiveDiscarding() {
	_ = s.activeWriter.Close()
	_ = s.activeFile.Close()
	removed := os.Remove(filepath.Join(s.dir, activeFilename)) == nil
	if s.fsync && removed {
		if err := s.directorySync(s.dir); err != nil {
			s.logger.Warn("failed to sync spill directory after discarding active file",
				zap.String("dir", s.dir),
				zap.Error(err))
		}
	}
	s.activeWriter = nil
	s.activeFile = nil
	s.activeSchema = nil
	s.activeRows = 0
	s.activeDirSynced = false
}

func (s *diskStore) Rows() int64 {
	return s.activeRows + s.drainingRows
}

func (s *diskStore) IsEmpty() bool {
	return s.activeRows == 0 && len(s.drainingFiles) == 0
}

func (s *diskStore) Close() {
	if s.activeWriter != nil {
		if err := s.activeWriter.Close(); err != nil {
			s.logger.Error("failed to close active writer",
				zap.String("dir", s.dir),
				zap.Error(err))
		}
		if s.fsync {
			if err := s.fileSync(s.activeFile); err != nil {
				s.logger.Error("failed to sync active file during close",
					zap.String("dir", s.dir),
					zap.Error(err))
			}
		}
		if err := s.activeFile.Close(); err != nil {
			s.logger.Error("failed to close active file",
				zap.String("dir", s.dir),
				zap.Error(err))
		}
		if s.fsync && !s.activeDirSynced {
			if err := s.directorySync(s.dir); err != nil {
				s.logger.Error("failed to sync spill directory during close",
					zap.String("dir", s.dir),
					zap.Error(err))
			}
		}
		s.activeWriter = nil
		s.activeFile = nil
		// active.ipc remains on disk for recovery on next startup.
	}
	// drainingFiles remain on disk; recovery handles them next time.
	if s.lock != nil {
		_ = s.lock.Unlock()
		s.lock = nil
	}
}

func (s *diskStore) Metrics() StoreMetrics {
	var oldestAge float64
	if len(s.drainingFiles) > 0 {
		oldestAge = time.Since(s.drainingFiles[0].rotatedAt).Seconds()
	}
	return StoreMetrics{
		PendingFiles:            len(s.drainingFiles),
		PendingBytes:            s.drainingBytes,
		OldestPendingAgeSeconds: oldestAge,
	}
}

// readIPCFile reads all record batches from an Arrow IPC stream file.
// Truncated tails (e.g. from a crash mid-write) are tolerated: the reader
// returns whatever complete messages it parsed and the tail is dropped.
// A non-nil reader.Err() is logged at Warn level — operators see corruption
// signals while the buffer remains drainable for the rest of the data.
func (s *diskStore) readIPCFile(path string) ([]arrow.RecordBatch, error) {
	f, err := os.Open(path) // #nosec G304 — path is constructed by us under s.dir.
	if err != nil {
		return nil, err
	}
	defer f.Close()

	reader, err := ipc.NewReader(f, ipc.WithAllocator(s.alloc))
	if err != nil {
		return nil, fmt.Errorf("open ipc reader: %w", err)
	}
	defer reader.Release()

	var records []arrow.RecordBatch
	for reader.Next() {
		rec := reader.RecordBatch()
		rec.Retain() // outlive reader.Release
		records = append(records, rec)
	}
	if rerr := reader.Err(); rerr != nil {
		s.logger.Warn("ipc reader returned a non-nil error; accepting parsed prefix",
			zap.String("path", path),
			zap.Int("records_parsed", len(records)),
			zap.Error(rerr))
	}
	return records, nil
}

// countRowsInIPC scans an Arrow IPC stream file and returns its total row
// count. Used during recovery to populate drainingRows; the same files are
// re-read at the next Drain to materialise records. The double-read is
// acceptable because pending sets are bounded by max_size and only large
// failure backlogs make this visible. If recovery time becomes a concern,
// row count could be cached alongside pendingFile (or written into a
// trailing footer at rotate time).
//
// Truncated tails are tolerated; a non-nil reader.Err() is logged at Warn
// level so corruption is surfaced without aborting recovery.
func (s *diskStore) countRowsInIPC(path string) (int64, error) {
	f, err := os.Open(path) // #nosec G304 — path is constructed by us under s.dir.
	if err != nil {
		return 0, err
	}
	defer f.Close()

	reader, err := ipc.NewReader(f)
	if err != nil {
		return 0, fmt.Errorf("open ipc reader: %w", err)
	}
	defer reader.Release()

	var rows int64
	for reader.Next() {
		rows += reader.RecordBatch().NumRows()
	}
	if rerr := reader.Err(); rerr != nil {
		s.logger.Warn("ipc reader returned a non-nil error during row-count scan; accepting partial count",
			zap.String("path", path),
			zap.Int64("rows_counted", rows),
			zap.Error(rerr))
	}
	return rows, nil
}
