// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

package arrow

import (
	"bytes"
	"testing"

	arrowlib "github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
)

func makeSimpleRecord(nRows int) arrowlib.RecordBatch {
	schema := arrowlib.NewSchema([]arrowlib.Field{
		{Name: "id", Type: arrowlib.PrimitiveTypes.Int64},
		{Name: "name", Type: arrowlib.BinaryTypes.String},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for i := 0; i < nRows; i++ {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		b.Field(1).(*array.StringBuilder).Append("row")
	}
	return b.NewRecordBatch()
}

func TestWriteParquet(t *testing.T) {
	rec := makeSimpleRecord(100)
	defer rec.Release()

	data, err := WriteParquet(rec, compress.Codecs.Zstd, BloomFilterOptions{})
	if err != nil {
		t.Fatalf("WriteParquet failed: %v", err)
	}
	if len(data) == 0 {
		t.Error("expected non-empty Parquet data")
	}
	// Parquet magic bytes: PAR1
	if string(data[:4]) != "PAR1" {
		t.Error("expected Parquet magic header")
	}

	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("opening Parquet data: %v", err)
	}
	defer rdr.Close()
	rowGroup, err := rdr.GetBloomFilterReader().RowGroup(0)
	if err != nil {
		t.Fatalf("getting Bloom filter row group: %v", err)
	}
	for column := 0; column < int(rec.NumCols()); column++ {
		filter, err := rowGroup.GetColumnBloomFilter(column)
		if err != nil {
			t.Fatalf("getting Bloom filter for column %d: %v", column, err)
		}
		if filter != nil {
			t.Errorf("expected no Bloom filter for column %d", column)
		}
	}
}

func TestWriteParquetSnappy(t *testing.T) {
	rec := makeSimpleRecord(10)
	defer rec.Release()

	data, err := WriteParquet(rec, compress.Codecs.Snappy, BloomFilterOptions{})
	if err != nil {
		t.Fatalf("WriteParquet (snappy) failed: %v", err)
	}
	if len(data) == 0 {
		t.Error("expected non-empty Parquet data")
	}
}

func TestParquetWriterPropertiesBloomFilters(t *testing.T) {
	rec := makeSimpleRecord(1)
	defer rec.Release()

	props := parquetWriterProperties(rec.Schema(), compress.Codecs.Zstd, BloomFilterOptions{
		Columns:                  []string{"name", "missing"},
		FalsePositiveProbability: 0.005,
	})

	if !props.BloomFilterEnabledFor("name") {
		t.Error("expected Bloom filter to be enabled for name")
	}
	if !props.AdaptiveBloomFilterEnabledFor("name") {
		t.Error("expected adaptive Bloom filter to be enabled for name")
	}
	if got := props.BloomFilterFPPFor("name"); got != 0.005 {
		t.Errorf("expected false-positive probability 0.005, got %v", got)
	}
	if props.BloomFilterEnabledFor("id") {
		t.Error("expected Bloom filter to be disabled for unconfigured id column")
	}
	if props.BloomFilterEnabledFor("missing") {
		t.Error("expected absent configured column to be ignored")
	}
	if got := props.MaxBloomFilterBytes(); got != parquet.DefaultMaxBloomFilterBytes {
		t.Errorf("expected Arrow default Bloom filter cap %d, got %d", parquet.DefaultMaxBloomFilterBytes, got)
	}
}

func TestWriteParquetBloomFilter(t *testing.T) {
	rec := makeSimpleRecord(100)
	defer rec.Release()

	data, err := WriteParquet(rec, compress.Codecs.Zstd, BloomFilterOptions{
		Columns:                  []string{"name"},
		FalsePositiveProbability: 0.01,
	})
	if err != nil {
		t.Fatalf("WriteParquet failed: %v", err)
	}

	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("opening Parquet data: %v", err)
	}
	defer rdr.Close()

	rowGroup, err := rdr.GetBloomFilterReader().RowGroup(0)
	if err != nil {
		t.Fatalf("getting Bloom filter row group: %v", err)
	}

	idFilter, err := rowGroup.GetColumnBloomFilter(0)
	if err != nil {
		t.Fatalf("getting id Bloom filter: %v", err)
	}
	if idFilter != nil {
		t.Error("expected no Bloom filter for unconfigured id column")
	}

	nameFilter, err := rowGroup.GetColumnBloomFilter(1)
	if err != nil {
		t.Fatalf("getting name Bloom filter: %v", err)
	}
	if nameFilter == nil {
		t.Fatal("expected Bloom filter for name column")
	}
	typedFilter := metadata.TypedBloomFilter[parquet.ByteArray]{BloomFilter: nameFilter}
	if !typedFilter.Check(parquet.ByteArray("row")) {
		t.Error("Bloom filter reported a false negative for an inserted value")
	}
}

func TestWriteParquetIgnoresMissingBloomFilterColumn(t *testing.T) {
	rec := makeSimpleRecord(10)
	defer rec.Release()

	data, err := WriteParquet(rec, compress.Codecs.Zstd, BloomFilterOptions{
		Columns:                  []string{"trace_id"},
		FalsePositiveProbability: 0.01,
	})
	if err != nil {
		t.Fatalf("WriteParquet with absent Bloom filter column failed: %v", err)
	}
	if len(data) == 0 {
		t.Error("expected non-empty Parquet data")
	}
}

func TestMergeRecords(t *testing.T) {
	r1 := makeSimpleRecord(5)
	defer r1.Release()
	r2 := makeSimpleRecord(10)
	defer r2.Release()

	merged, err := MergeRecords(memory.DefaultAllocator, []arrowlib.RecordBatch{r1, r2})
	if err != nil {
		t.Fatalf("MergeRecords failed: %v", err)
	}
	defer merged.Release()

	if merged.NumRows() != 15 {
		t.Errorf("expected 15 merged rows, got %d", merged.NumRows())
	}
}

func TestMergeRecordsSingle(t *testing.T) {
	r := makeSimpleRecord(5)
	defer r.Release()

	merged, err := MergeRecords(memory.DefaultAllocator, []arrowlib.RecordBatch{r})
	if err != nil {
		t.Fatalf("MergeRecords single failed: %v", err)
	}
	defer merged.Release()

	if merged.NumRows() != 5 {
		t.Errorf("expected 5 rows, got %d", merged.NumRows())
	}
}

func TestMergeRecordsEmpty(t *testing.T) {
	_, err := MergeRecords(memory.DefaultAllocator, nil)
	if err == nil {
		t.Error("expected error for empty records")
	}
}
