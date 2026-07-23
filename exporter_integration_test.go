// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

//go:build integration

package icebergexporter

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	arrowlib "github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	parquetfile "github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	iceberggo "github.com/apache/iceberg-go"
	icebergrest "github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	iarrow "github.com/enterprisedb/icebergexporter/internal/arrow"
	"github.com/enterprisedb/icebergexporter/internal/iceberg"
	"github.com/enterprisedb/icebergexporter/internal/integrationtest"
)

func TestExporterWritesAllSignals(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	ctx := env.Context

	cfg := integrationConfig(env)
	cfg.Buffer.FlushInterval = 250 * time.Millisecond

	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	tracesExporter, err := factory.CreateTraces(ctx, settings, cfg)
	if err != nil {
		t.Fatalf("create traces exporter: %v", err)
	}
	logsExporter, err := factory.CreateLogs(ctx, settings, cfg)
	if err != nil {
		t.Fatalf("create logs exporter: %v", err)
	}
	metricsExporter, err := factory.CreateMetrics(ctx, settings, cfg)
	if err != nil {
		t.Fatalf("create metrics exporter: %v", err)
	}

	components := []component.Component{tracesExporter, logsExporter, metricsExporter}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for i := len(components) - 1; i >= 0; i-- {
			if err := components[i].Shutdown(shutdownCtx); err != nil {
				t.Errorf("shut down exporter: %v", err)
			}
		}
	})
	for _, exporter := range components {
		if err := exporter.Start(ctx, componenttest.NewNopHost()); err != nil {
			t.Fatalf("start exporter: %v", err)
		}
	}

	if err := tracesExporter.ConsumeTraces(ctx, integrationTraces()); err != nil {
		t.Fatalf("consume traces: %v", err)
	}
	if err := logsExporter.ConsumeLogs(ctx, integrationLogs()); err != nil {
		t.Fatalf("consume logs: %v", err)
	}
	if err := metricsExporter.ConsumeMetrics(ctx, integrationMetrics()); err != nil {
		t.Fatalf("consume metrics: %v", err)
	}

	tables := []string{
		iarrow.TableTraces,
		iarrow.TableLogs,
		iarrow.TableGauge,
		iarrow.TableSum,
		iarrow.TableHistogram,
		iarrow.TableExpHistogram,
		iarrow.TableSummary,
	}
	firstSnapshots := waitForCatalogSnapshots(t, env, tables, 1)
	assertCatalogTableDefinitions(t, env, []catalogTableDefinition{
		{name: iarrow.TableTraces, timestampColumn: "start_time_unix_nano", signalColumn: "trace_id"},
		{name: iarrow.TableLogs, timestampColumn: "time_unix_nano", signalColumn: "body"},
		{name: iarrow.TableGauge, timestampColumn: "time_unix_nano", signalColumn: "value_double"},
		{name: iarrow.TableSum, timestampColumn: "time_unix_nano", signalColumn: "is_monotonic"},
		{name: iarrow.TableHistogram, timestampColumn: "time_unix_nano", signalColumn: "bucket_counts"},
		{name: iarrow.TableExpHistogram, timestampColumn: "time_unix_nano", signalColumn: "positive_bucket_counts"},
		{name: iarrow.TableSummary, timestampColumn: "time_unix_nano", signalColumn: "quantile_values"},
	})

	if err := tracesExporter.ConsumeTraces(ctx, integrationTraces()); err != nil {
		t.Fatalf("consume second traces batch: %v", err)
	}
	waitForCatalogSnapshotsAfter(t, env, []string{iarrow.TableTraces}, 1, firstSnapshots)

	fileIO := newVerificationFileIO(t, env)
	keys, err := fileIO.List(ctx, "")
	if err != nil {
		t.Fatalf("list exported objects: %v", err)
	}
	for _, tableName := range tables {
		wantPrefix := tableDataPrefix(t, env, tableName)
		if !slices.ContainsFunc(keys, func(key string) bool { return strings.HasPrefix(key, wantPrefix) }) {
			t.Errorf("exported objects do not contain data for %s: %v", tableName, keys)
		}
	}
	tracePrefix := tableDataPrefix(t, env, iarrow.TableTraces)
	traceFiles := 0
	for _, key := range keys {
		if strings.HasPrefix(key, tracePrefix) {
			traceFiles++
		}
	}
	if traceFiles != 2 {
		t.Errorf("trace data file count = %d, want 2", traceFiles)
	}
	assertParquetStringValues(t, env, fileIO, tracePrefix, map[string]string{
		"trace_id":          hex.EncodeToString(integrationTraceID[:]),
		"span_id":           hex.EncodeToString(integrationSpanID[:]),
		"name":              "integration-span",
		"attr_service_name": "integration-service",
	})
}

func TestExporterCommittedTableIsReadable(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	cfg := integrationConfig(env)
	cfg.Buffer.FlushInterval = 250 * time.Millisecond

	factory := NewFactory()
	exporter, err := factory.CreateTraces(env.Context, exportertest.NewNopSettings(factory.Type()), cfg)
	if err != nil {
		t.Fatalf("create traces exporter: %v", err)
	}
	t.Cleanup(func() { shutdownComponent(t, exporter) })
	if err := exporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start traces exporter: %v", err)
	}
	if err := exporter.ConsumeTraces(env.Context, integrationTraces()); err != nil {
		t.Fatalf("consume traces: %v", err)
	}
	waitForCatalogSnapshots(t, env, []string{iarrow.TableTraces}, 1)

	catalog := newVerificationCatalog(t, env)
	table, err := catalog.LoadTable(env.Context, icebergtable.Identifier{integrationtest.Namespace, iarrow.TableTraces})
	if err != nil {
		t.Fatalf("load traces table: %v", err)
	}
	result, err := table.Scan(icebergtable.WithSelectedFields(
		"trace_id",
		"span_id",
		"name",
		"attr_service_name",
	)).ToArrowTable(env.Context)
	if err != nil {
		t.Fatalf("scan committed traces table at %s: %v", table.Location(), err)
	}
	defer result.Release()
	if result.NumRows() != 1 {
		t.Fatalf("committed trace row count = %d, want 1", result.NumRows())
	}

	assertArrowTableStringValues(t, result, map[string]string{
		"trace_id":          hex.EncodeToString(integrationTraceID[:]),
		"span_id":           hex.EncodeToString(integrationSpanID[:]),
		"name":              "integration-span",
		"attr_service_name": "integration-service",
	})
}

func TestExporterRecoversDiskBufferAfterFailedFlush(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	bufferPath := t.TempDir()

	cfg := integrationConfig(env)
	cfg.Buffer.FlushInterval = time.Hour
	cfg.Buffer.Storage.Type = "disk"
	cfg.Buffer.Storage.Path = bufferPath

	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	firstExporter, err := factory.CreateTraces(env.Context, settings, cfg)
	if err != nil {
		t.Fatalf("create first traces exporter: %v", err)
	}
	firstRunning := true
	t.Cleanup(func() {
		if firstRunning {
			shutdownComponent(t, firstExporter)
		}
	})
	if err := firstExporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start first traces exporter: %v", err)
	}
	if err := firstExporter.ConsumeTraces(env.Context, integrationTraces()); err != nil {
		t.Fatalf("consume trace before catalog outage: %v", err)
	}

	env.StopCatalog(t)
	shutdownComponent(t, firstExporter)
	firstRunning = false

	pendingPattern := filepath.Join(bufferPath, iarrow.TableTraces, "pending-*.ipc")
	assertPendingFileCount(t, pendingPattern, 1)

	env.StartCatalog(t)
	cfg.Catalog.URI = env.CatalogEndpoint
	cfg.Buffer.FlushInterval = 250 * time.Millisecond
	secondExporter, err := factory.CreateTraces(env.Context, settings, cfg)
	if err != nil {
		t.Fatalf("create recovering traces exporter: %v", err)
	}
	secondRunning := true
	t.Cleanup(func() {
		if secondRunning {
			shutdownComponent(t, secondExporter)
		}
	})
	if err := secondExporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start recovering traces exporter: %v", err)
	}
	waitForCatalogSnapshots(t, env, []string{iarrow.TableTraces}, 1)
	// Writer.Flush returns success only after both the S3 upload and Iceberg
	// catalog append complete. Only then may FlushVia delete this pending file.
	assertPendingFileCount(t, pendingPattern, 0)

	shutdownComponent(t, secondExporter)
	secondRunning = false
}

func TestExporterShutdownDrainsBufferedTraces(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	cfg := integrationConfig(env)
	cfg.Buffer.FlushInterval = time.Hour

	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	exporter, err := factory.CreateTraces(env.Context, settings, cfg)
	if err != nil {
		t.Fatalf("create traces exporter: %v", err)
	}
	running := true
	t.Cleanup(func() {
		if running {
			shutdownComponent(t, exporter)
		}
	})
	if err := exporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start traces exporter: %v", err)
	}
	if err := exporter.ConsumeTraces(env.Context, integrationTraces()); err != nil {
		t.Fatalf("consume traces: %v", err)
	}

	shutdownComponent(t, exporter)
	running = false
	waitForCatalogSnapshots(t, env, []string{iarrow.TableTraces}, 1)
}

func TestExporterRecoversDiskBufferAfterS3Outage(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	bufferPath := t.TempDir()

	cfg := integrationConfig(env)
	// Keep the catalog's MinIO warehouse healthy while making the exporter's
	// S3 client unreachable for the first flush attempt.
	cfg.Storage.Endpoint = "http://127.0.0.1:1"
	cfg.Buffer.FlushInterval = time.Hour
	cfg.Buffer.Storage.Type = "disk"
	cfg.Buffer.Storage.Path = bufferPath

	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	firstExporter, err := factory.CreateTraces(env.Context, settings, cfg)
	if err != nil {
		t.Fatalf("create first traces exporter: %v", err)
	}
	firstRunning := true
	t.Cleanup(func() {
		if firstRunning {
			shutdownComponent(t, firstExporter)
		}
	})
	if err := firstExporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start first traces exporter: %v", err)
	}
	if err := firstExporter.ConsumeTraces(env.Context, integrationTraces()); err != nil {
		t.Fatalf("consume trace before S3 outage: %v", err)
	}

	shutdownComponent(t, firstExporter)
	firstRunning = false

	pendingPattern := filepath.Join(bufferPath, iarrow.TableTraces, "pending-*.ipc")
	assertPendingFileCount(t, pendingPattern, 1)

	cfg.Storage.Endpoint = env.S3Endpoint
	cfg.Buffer.FlushInterval = 250 * time.Millisecond
	secondExporter, err := factory.CreateTraces(env.Context, settings, cfg)
	if err != nil {
		t.Fatalf("create recovering traces exporter: %v", err)
	}
	secondRunning := true
	t.Cleanup(func() {
		if secondRunning {
			shutdownComponent(t, secondExporter)
		}
	})
	if err := secondExporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start recovering traces exporter: %v", err)
	}

	waitForCatalogSnapshots(t, env, []string{iarrow.TableTraces}, 1)
	assertPendingFileCount(t, pendingPattern, 0)
	shutdownComponent(t, secondExporter)
	secondRunning = false
}

func TestExporterConcurrentWritersPreserveAllRecords(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	cfg := integrationConfig(env)
	cfg.Buffer.FlushInterval = 100 * time.Millisecond

	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	type tracesComponent interface {
		component.Component
		ConsumeTraces(context.Context, ptrace.Traces) error
	}
	exporters := make([]tracesComponent, 2)
	t.Cleanup(func() {
		for _, exporter := range exporters {
			if exporter != nil {
				shutdownComponent(t, exporter)
			}
		}
	})
	for i := range exporters {
		exporter, err := factory.CreateTraces(env.Context, settings, cfg)
		if err != nil {
			t.Fatalf("create traces exporter %d: %v", i, err)
		}
		exporters[i] = exporter
		if err := exporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
			t.Fatalf("start traces exporter %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	errs := make([]error, len(exporters))
	for i, exporter := range exporters {
		wg.Add(1)
		go func(index int, exporter tracesComponent) {
			defer wg.Done()
			errs[index] = exporter.ConsumeTraces(env.Context, integrationTracesWithName("concurrent-span-"+strconv.Itoa(index), byte(index+20)))
		}(i, exporter)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("consume traces with exporter %d: %v", i, err)
		}
	}

	waitForCatalogTotalRecords(t, env, iarrow.TableTraces, 2, 2)
}

func TestExporterUsesDayPartitionsAndCustomPromotedAttributes(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackIceberg)
	cfg := integrationConfig(env)
	cfg.Buffer.FlushInterval = 250 * time.Millisecond
	cfg.Partition.Granularity = PartitionDay
	cfg.Promoted.Traces = []string{"tenant.id"}

	factory := NewFactory()
	settings := exportertest.NewNopSettings(factory.Type())
	exporter, err := factory.CreateTraces(env.Context, settings, cfg)
	if err != nil {
		t.Fatalf("create traces exporter: %v", err)
	}
	t.Cleanup(func() { shutdownComponent(t, exporter) })
	if err := exporter.Start(env.Context, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start traces exporter: %v", err)
	}
	traces := integrationTraces()
	traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().PutStr("tenant.id", "tenant-a")
	if err := exporter.ConsumeTraces(env.Context, traces); err != nil {
		t.Fatalf("consume traces: %v", err)
	}
	waitForCatalogSnapshots(t, env, []string{iarrow.TableTraces}, 1)

	catalog := newVerificationCatalog(t, env)
	table, err := catalog.LoadTable(env.Context, icebergtable.Identifier{integrationtest.Namespace, iarrow.TableTraces})
	if err != nil {
		t.Fatalf("load traces table: %v", err)
	}
	if _, ok := table.Schema().FindFieldByName("attr_tenant_id"); !ok {
		t.Error("trace schema does not contain custom promoted column attr_tenant_id")
	}
	if _, ok := table.Schema().FindFieldByName("attr_service_name"); ok {
		t.Error("trace schema contains default promoted column attr_service_name after override")
	}
	spec := table.Spec()
	partitionField := spec.Field(0)
	if partitionField.Name != "start_time_unix_nano_day" || partitionField.Transform.String() != "day" {
		t.Errorf("partition field = %s/%s, want start_time_unix_nano_day/day", partitionField.Name, partitionField.Transform)
	}

	fileIO := newVerificationFileIO(t, env)
	tracePrefix := tableDataPrefix(t, env, iarrow.TableTraces)
	keys, err := fileIO.List(env.Context, strings.TrimPrefix(tracePrefix, integrationtest.Prefix+"/"))
	if err != nil {
		t.Fatalf("list trace objects: %v", err)
	}
	if !slices.ContainsFunc(keys, func(key string) bool {
		return strings.HasPrefix(key, tracePrefix+"year=2023/month=11/day=14/") && !strings.Contains(key, "/hour=")
	}) {
		t.Fatalf("trace objects do not contain expected day partition: %v", keys)
	}
	assertParquetStringValues(t, env, fileIO, tracePrefix, map[string]string{"attr_tenant_id": "tenant-a"})
}

func integrationConfig(env *integrationtest.Environment) *Config {
	cfg := defaultConfig()
	cfg.Storage.Endpoint = env.S3Endpoint
	cfg.Storage.Bucket = integrationtest.Bucket
	cfg.Storage.Prefix = integrationtest.Prefix
	cfg.Storage.AccessKey = integrationtest.AccessKey
	cfg.Storage.SecretKey = integrationtest.SecretKey
	cfg.Catalog.URI = env.CatalogEndpoint
	cfg.Catalog.Namespace = integrationtest.Namespace
	cfg.Catalog.Warehouse = integrationtest.Warehouse
	return cfg
}

func shutdownComponent(t *testing.T, c component.Component) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Errorf("shut down exporter: %v", err)
	}
}

func assertPendingFileCount(t *testing.T, pattern string, want int) {
	t.Helper()

	files, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatalf("find pending buffer files: %v", err)
	}
	if len(files) != want {
		t.Fatalf("pending buffer files = %v, want %d", files, want)
	}
}

func waitForCatalogSnapshots(t *testing.T, env *integrationtest.Environment, tables []string, wantAddedRecords int) map[string]int64 {
	t.Helper()
	return waitForCatalogSnapshotsAfter(t, env, tables, wantAddedRecords, nil)
}

func waitForCatalogSnapshotsAfter(
	t *testing.T,
	env *integrationtest.Environment,
	tables []string,
	wantAddedRecords int,
	previousSnapshots map[string]int64,
) map[string]int64 {
	t.Helper()

	catalog := newVerificationCatalog(t, env)

	deadline := time.Now().Add(45 * time.Second)
	lastState := make(map[string]string, len(tables))
	currentSnapshots := make(map[string]int64, len(tables))
	wantRecords := strconv.Itoa(wantAddedRecords)
	for {
		complete := true
		for _, tableName := range tables {
			table, err := catalog.LoadTable(env.Context, icebergtable.Identifier{integrationtest.Namespace, tableName})
			if err != nil {
				lastState[tableName] = err.Error()
				complete = false
				continue
			}
			snapshot := table.CurrentSnapshot()
			if snapshot == nil {
				lastState[tableName] = "table has no current snapshot"
				complete = false
				continue
			}
			if previousSnapshot, ok := previousSnapshots[tableName]; ok {
				if snapshot.SnapshotID == previousSnapshot {
					lastState[tableName] = fmt.Sprintf("current snapshot is still %d", previousSnapshot)
					complete = false
					continue
				}
				if snapshot.ParentSnapshotID == nil || *snapshot.ParentSnapshotID != previousSnapshot {
					lastState[tableName] = fmt.Sprintf("snapshot %d parent = %v, want %d", snapshot.SnapshotID, snapshot.ParentSnapshotID, previousSnapshot)
					complete = false
					continue
				}
			}
			if snapshot.Summary.Operation != icebergtable.OpAppend ||
				snapshot.Summary.Properties["added-data-files"] != "1" ||
				snapshot.Summary.Properties["added-records"] != wantRecords {
				lastState[tableName] = fmt.Sprintf("unexpected current snapshot summary: %v", snapshot.Summary)
				complete = false
				continue
			}
			currentSnapshots[tableName] = snapshot.SnapshotID
			delete(lastState, tableName)
		}
		if complete {
			return currentSnapshots
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for catalog snapshots: %v", lastState)
		}
		select {
		case <-env.Context.Done():
			t.Fatalf("wait for catalog snapshots: %v", env.Context.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func newVerificationCatalog(t *testing.T, env *integrationtest.Environment) *icebergrest.Catalog {
	t.Helper()

	props := iceberggo.Properties{
		icebergio.S3Region:                 integrationtest.Region,
		icebergio.S3AccessKeyID:            integrationtest.AccessKey,
		icebergio.S3SecretAccessKey:        integrationtest.SecretKey,
		icebergio.S3EndpointURL:            env.S3Endpoint,
		icebergio.S3ForceVirtualAddressing: "false",
	}
	catalog, err := icebergrest.NewCatalog(env.Context, "integration-verifier", env.CatalogEndpoint,
		icebergrest.WithWarehouseLocation(integrationtest.Warehouse),
		icebergrest.WithAdditionalProps(props),
	)
	if err != nil {
		t.Fatalf("create verification catalog: %v", err)
	}
	return catalog
}

func newVerificationFileIO(t *testing.T, env *integrationtest.Environment) *iceberg.S3FileIO {
	t.Helper()

	fileIO, err := iceberg.NewS3FileIO(env.Context, iceberg.S3Config{
		Endpoint:  env.S3Endpoint,
		Region:    integrationtest.Region,
		Bucket:    integrationtest.Bucket,
		Prefix:    integrationtest.Prefix,
		AccessKey: integrationtest.AccessKey,
		SecretKey: integrationtest.SecretKey,
		PathStyle: true,
	})
	if err != nil {
		t.Fatalf("create verification FileIO: %v", err)
	}
	return fileIO
}

func tableDataPrefix(t *testing.T, env *integrationtest.Environment, tableName string) string {
	t.Helper()

	catalog := newVerificationCatalog(t, env)
	table, err := catalog.LoadTable(env.Context, icebergtable.Identifier{integrationtest.Namespace, tableName})
	if err != nil {
		t.Fatalf("load %s table location: %v", tableName, err)
	}
	location, err := url.Parse(table.Location())
	if err != nil {
		t.Fatalf("parse %s table location %q: %v", tableName, table.Location(), err)
	}
	if location.Scheme != "s3" || location.Host != integrationtest.Bucket {
		t.Fatalf("%s table location = %q, want s3://%s/...", tableName, table.Location(), integrationtest.Bucket)
	}
	return strings.TrimSuffix(strings.TrimPrefix(location.Path, "/"), "/") + "/data/"
}

func waitForCatalogTotalRecords(t *testing.T, env *integrationtest.Environment, tableName string, wantRecords, wantSnapshots int) {
	t.Helper()

	catalog := newVerificationCatalog(t, env)
	deadline := time.Now().Add(45 * time.Second)
	want := strconv.Itoa(wantRecords)
	lastState := "table not loaded"
	for {
		table, err := catalog.LoadTable(env.Context, icebergtable.Identifier{integrationtest.Namespace, tableName})
		if err != nil {
			lastState = err.Error()
		} else if snapshot := table.CurrentSnapshot(); snapshot == nil {
			lastState = "table has no current snapshot"
		} else if got := snapshot.Summary.Properties["total-records"]; got != want {
			lastState = fmt.Sprintf("total-records = %q, want %q", got, want)
		} else if got := len(table.Metadata().Snapshots()); got < wantSnapshots {
			lastState = fmt.Sprintf("snapshot count = %d, want at least %d", got, wantSnapshots)
		} else {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s: %s", tableName, lastState)
		}
		select {
		case <-env.Context.Done():
			t.Fatalf("wait for catalog records: %v", env.Context.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func assertParquetStringValues(
	t *testing.T,
	env *integrationtest.Environment,
	fileIO *iceberg.S3FileIO,
	fullPrefix string,
	want map[string]string,
) {
	t.Helper()

	listPrefix := strings.TrimPrefix(fullPrefix, integrationtest.Prefix+"/")
	keys, err := fileIO.List(env.Context, listPrefix)
	if err != nil {
		t.Fatalf("list Parquet objects: %v", err)
	}
	keyIndex := slices.IndexFunc(keys, func(key string) bool { return strings.HasPrefix(key, fullPrefix) })
	if keyIndex < 0 {
		t.Fatalf("no Parquet object found under %q: %v", fullPrefix, keys)
	}
	path := strings.TrimPrefix(keys[keyIndex], integrationtest.Prefix+"/")
	data, err := fileIO.Read(env.Context, path)
	if err != nil {
		t.Fatalf("read Parquet object %s: %v", path, err)
	}

	parquetReader, err := parquetfile.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("open Parquet object %s: %v", path, err)
	}
	defer parquetReader.Close()
	arrowReader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("create Arrow reader for %s: %v", path, err)
	}
	recordReader, err := arrowReader.GetRecordReader(env.Context, nil, nil)
	if err != nil {
		t.Fatalf("create record reader for %s: %v", path, err)
	}
	defer recordReader.Release()
	if !recordReader.Next() {
		t.Fatalf("read first record from %s: %v", path, recordReader.Err())
	}
	record := recordReader.RecordBatch()
	if record.NumRows() == 0 {
		t.Fatalf("Parquet object %s contains no rows", path)
	}
	for column, wantValue := range want {
		indices := record.Schema().FieldIndices(column)
		if len(indices) != 1 {
			t.Errorf("Parquet column %q indices = %v, want exactly one", column, indices)
			continue
		}
		values, ok := record.Column(indices[0]).(*array.String)
		if !ok {
			t.Errorf("Parquet column %q has type %T, want string", column, record.Column(indices[0]))
			continue
		}
		if values.IsNull(0) || values.Value(0) != wantValue {
			t.Errorf("Parquet column %q row 0 = %q (null=%t), want %q", column, values.Value(0), values.IsNull(0), wantValue)
		}
	}
}

func assertArrowTableStringValues(t *testing.T, table arrowlib.Table, want map[string]string) {
	t.Helper()

	for column, wantValue := range want {
		indices := table.Schema().FieldIndices(column)
		if len(indices) != 1 {
			t.Errorf("Iceberg result column %q indices = %v, want exactly one", column, indices)
			continue
		}
		var (
			gotValue string
			gotNull  bool
			gotRows  int
		)
		for _, chunk := range table.Column(indices[0]).Data().Chunks() {
			values, ok := chunk.(*array.String)
			if !ok {
				t.Errorf("Iceberg result column %q has type %T, want string", column, chunk)
				gotRows = -1
				break
			}
			for row := 0; row < values.Len(); row++ {
				gotRows++
				if gotRows == 1 {
					gotNull = values.IsNull(row)
					if !gotNull {
						gotValue = values.Value(row)
					}
				}
			}
		}
		if gotRows >= 0 && (gotRows != 1 || gotNull || gotValue != wantValue) {
			t.Errorf("Iceberg result column %q row 0 = %q (rows=%d, null=%t), want %q",
				column, gotValue, gotRows, gotNull, wantValue)
		}
	}
}

type catalogTableDefinition struct {
	name            string
	timestampColumn string
	signalColumn    string
}

func assertCatalogTableDefinitions(t *testing.T, env *integrationtest.Environment, definitions []catalogTableDefinition) {
	t.Helper()

	catalog := newVerificationCatalog(t, env)
	for _, definition := range definitions {
		table, err := catalog.LoadTable(env.Context, icebergtable.Identifier{integrationtest.Namespace, definition.name})
		if err != nil {
			t.Errorf("load %s table: %v", definition.name, err)
			continue
		}

		schema := table.Schema()
		timestampField, ok := schema.FindFieldByName(definition.timestampColumn)
		if !ok {
			t.Errorf("%s schema does not contain timestamp column %q", definition.name, definition.timestampColumn)
			continue
		}
		for _, column := range []string{definition.signalColumn, "attr_service_name"} {
			if _, ok := schema.FindFieldByName(column); !ok {
				t.Errorf("%s schema does not contain column %q", definition.name, column)
			}
		}

		spec := table.Spec()
		if spec.NumFields() != 1 {
			t.Errorf("%s partition field count = %d, want 1", definition.name, spec.NumFields())
			continue
		}
		partitionField := spec.Field(0)
		if partitionField.SourceID != timestampField.ID {
			t.Errorf("%s partition source ID = %d, want timestamp field ID %d", definition.name, partitionField.SourceID, timestampField.ID)
		}
		if partitionField.Name != definition.timestampColumn+"_hour" {
			t.Errorf("%s partition field name = %q, want %q", definition.name, partitionField.Name, definition.timestampColumn+"_hour")
		}
		if partitionField.Transform.String() != "hour" {
			t.Errorf("%s partition transform = %q, want hour", definition.name, partitionField.Transform)
		}
	}
}

var (
	integrationTraceID = pcommon.TraceID([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	integrationSpanID  = pcommon.SpanID([8]byte{1, 2, 3, 4, 5, 6, 7, 8})
)

func integrationTraces() ptrace.Traces {
	traces := ptrace.NewTraces()
	resourceSpans := traces.ResourceSpans().AppendEmpty()
	resourceSpans.Resource().Attributes().PutStr("service.name", "integration-service")
	scopeSpans := resourceSpans.ScopeSpans().AppendEmpty()
	scopeSpans.Scope().SetName("integration")

	span := scopeSpans.Spans().AppendEmpty()
	span.SetName("integration-span")
	span.SetTraceID(integrationTraceID)
	span.SetSpanID(integrationSpanID)
	span.SetKind(ptrace.SpanKindServer)
	span.SetStartTimestamp(1_700_000_000_000_000_000)
	span.SetEndTimestamp(1_700_000_001_000_000_000)
	span.Status().SetCode(ptrace.StatusCodeOk)
	return traces
}

func integrationTracesWithName(name string, traceIDSeed byte) ptrace.Traces {
	traces := integrationTraces()
	span := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	span.SetName(name)
	traceID := integrationTraceID
	traceID[0] = traceIDSeed
	span.SetTraceID(traceID)
	return traces
}

func integrationLogs() plog.Logs {
	logs := plog.NewLogs()
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	resourceLogs.Resource().Attributes().PutStr("service.name", "integration-service")
	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	scopeLogs.Scope().SetName("integration")

	record := scopeLogs.LogRecords().AppendEmpty()
	record.SetTimestamp(1_700_000_000_000_000_000)
	record.SetObservedTimestamp(1_700_000_001_000_000_000)
	record.SetSeverityNumber(plog.SeverityNumberInfo)
	record.SetSeverityText("INFO")
	record.Body().SetStr("integration log")
	return logs
}

func integrationMetrics() pmetric.Metrics {
	metrics := pmetric.NewMetrics()
	resourceMetrics := metrics.ResourceMetrics().AppendEmpty()
	resourceMetrics.Resource().Attributes().PutStr("service.name", "integration-service")
	scopeMetrics := resourceMetrics.ScopeMetrics().AppendEmpty()
	scopeMetrics.Scope().SetName("integration")

	const (
		startTimestamp = pcommon.Timestamp(1_699_999_999_000_000_000)
		timestamp      = pcommon.Timestamp(1_700_000_000_000_000_000)
	)

	gauge := scopeMetrics.Metrics().AppendEmpty()
	gauge.SetName("integration.gauge")
	gauge.SetUnit("1")
	gaugeDataPoint := gauge.SetEmptyGauge().DataPoints().AppendEmpty()
	gaugeDataPoint.SetStartTimestamp(startTimestamp)
	gaugeDataPoint.SetTimestamp(timestamp)
	gaugeDataPoint.SetDoubleValue(42.5)

	sum := scopeMetrics.Metrics().AppendEmpty()
	sum.SetName("integration.sum")
	sum.SetUnit("1")
	sumData := sum.SetEmptySum()
	sumData.SetIsMonotonic(true)
	sumData.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	sumDataPoint := sumData.DataPoints().AppendEmpty()
	sumDataPoint.SetStartTimestamp(startTimestamp)
	sumDataPoint.SetTimestamp(timestamp)
	sumDataPoint.SetIntValue(7)

	histogram := scopeMetrics.Metrics().AppendEmpty()
	histogram.SetName("integration.histogram")
	histogram.SetUnit("ms")
	histogramData := histogram.SetEmptyHistogram()
	histogramData.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	histogramDataPoint := histogramData.DataPoints().AppendEmpty()
	histogramDataPoint.SetStartTimestamp(startTimestamp)
	histogramDataPoint.SetTimestamp(timestamp)
	histogramDataPoint.SetCount(4)
	histogramDataPoint.SetSum(10)
	histogramDataPoint.SetMin(1)
	histogramDataPoint.SetMax(4)
	histogramDataPoint.ExplicitBounds().Append(1, 2, 4)
	histogramDataPoint.BucketCounts().Append(1, 1, 2, 0)

	exponentialHistogram := scopeMetrics.Metrics().AppendEmpty()
	exponentialHistogram.SetName("integration.exponential_histogram")
	exponentialHistogram.SetUnit("By")
	exponentialHistogramData := exponentialHistogram.SetEmptyExponentialHistogram()
	exponentialHistogramData.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	exponentialHistogramDataPoint := exponentialHistogramData.DataPoints().AppendEmpty()
	exponentialHistogramDataPoint.SetStartTimestamp(startTimestamp)
	exponentialHistogramDataPoint.SetTimestamp(timestamp)
	exponentialHistogramDataPoint.SetCount(5)
	exponentialHistogramDataPoint.SetSum(20)
	exponentialHistogramDataPoint.SetMin(-2)
	exponentialHistogramDataPoint.SetMax(8)
	exponentialHistogramDataPoint.SetScale(2)
	exponentialHistogramDataPoint.SetZeroCount(1)
	exponentialHistogramDataPoint.SetZeroThreshold(0.001)
	exponentialHistogramDataPoint.Positive().SetOffset(1)
	exponentialHistogramDataPoint.Positive().BucketCounts().Append(1, 2)
	exponentialHistogramDataPoint.Negative().SetOffset(0)
	exponentialHistogramDataPoint.Negative().BucketCounts().Append(1)

	summary := scopeMetrics.Metrics().AppendEmpty()
	summary.SetName("integration.summary")
	summary.SetUnit("ms")
	summaryDataPoint := summary.SetEmptySummary().DataPoints().AppendEmpty()
	summaryDataPoint.SetStartTimestamp(startTimestamp)
	summaryDataPoint.SetTimestamp(timestamp)
	summaryDataPoint.SetCount(2)
	summaryDataPoint.SetSum(15)
	quantile := summaryDataPoint.QuantileValues().AppendEmpty()
	quantile.SetQuantile(0.99)
	quantile.SetValue(10)
	return metrics
}
