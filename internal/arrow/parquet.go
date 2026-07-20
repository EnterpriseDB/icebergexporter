// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

package arrow

import (
	"bytes"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// BloomFilterOptions controls adaptive Bloom filters written to Parquet column chunks.
type BloomFilterOptions struct {
	Columns                  []string
	FalsePositiveProbability float64
}

// Clone returns an independent copy of the options.
func (o BloomFilterOptions) Clone() BloomFilterOptions {
	o.Columns = append([]string(nil), o.Columns...)
	return o
}

// WriteParquet serialises an Arrow record to Parquet bytes using the given compression.
// Bloom filters are written only for configured columns present in the record schema.
func WriteParquet(rec arrow.RecordBatch, compression compress.Compression, bloomFilters BloomFilterOptions) ([]byte, error) {
	var buf bytes.Buffer
	writerProps := parquetWriterProperties(rec.Schema(), compression, bloomFilters)
	arrowProps := pqarrow.DefaultWriterProps()

	writer, err := pqarrow.NewFileWriter(rec.Schema(), &buf, writerProps, arrowProps)
	if err != nil {
		return nil, fmt.Errorf("creating parquet writer: %w", err)
	}

	if err := writer.Write(rec); err != nil {
		writer.Close()
		return nil, fmt.Errorf("writing parquet data: %w", err)
	}

	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("closing parquet writer: %w", err)
	}

	return buf.Bytes(), nil
}

// parquetWriterProperties enables adaptive Bloom filters for configured columns
// that are present in the record schema; absent columns are ignored.
func parquetWriterProperties(schema *arrow.Schema, compression compress.Compression, bloomFilters BloomFilterOptions) *parquet.WriterProperties {
	props := []parquet.WriterProperty{
		parquet.WithCompression(compression),
		parquet.WithDictionaryDefault(true),
		parquet.WithStats(true),
	}
	for _, column := range bloomFilters.Columns {
		if !schema.HasField(column) {
			continue
		}
		props = append(props,
			parquet.WithBloomFilterEnabledFor(column, true),
			parquet.WithAdaptiveBloomFilterEnabledFor(column, true),
			parquet.WithBloomFilterFPPFor(column, bloomFilters.FalsePositiveProbability),
		)
	}
	return parquet.NewWriterProperties(props...)
}

// MergeRecords concatenates multiple Arrow records with the same schema into one.
// All input records must share the same schema. Caller must release the returned record.
func MergeRecords(alloc memory.Allocator, records []arrow.RecordBatch) (arrow.RecordBatch, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf("no records to merge")
	}
	if len(records) == 1 {
		records[0].Retain()
		return records[0], nil
	}

	schema := records[0].Schema()
	var totalRows int64
	for _, r := range records {
		totalRows += r.NumRows()
	}

	builder := array.NewRecordBuilder(alloc, schema)
	defer builder.Release()

	// Reserve capacity
	for i := 0; i < schema.NumFields(); i++ {
		builder.Field(i).Reserve(int(totalRows))
	}

	// Append all records by rebuilding through the concatenation of arrays
	cols := make([]arrow.Array, schema.NumFields())
	for i := 0; i < schema.NumFields(); i++ {
		arrays := make([]arrow.Array, len(records))
		for j, rec := range records {
			arrays[j] = rec.Column(i)
		}
		concatenated, err := array.Concatenate(arrays, alloc)
		if err != nil {
			// Release any already-concatenated columns
			for k := 0; k < i; k++ {
				cols[k].Release()
			}
			return nil, fmt.Errorf("concatenating column %s: %w", schema.Field(i).Name, err)
		}
		cols[i] = concatenated
	}

	merged := array.NewRecordBatch(schema, cols, totalRows)
	// Release the concatenated arrays (the record holds references)
	for _, col := range cols {
		col.Release()
	}
	return merged, nil
}

// DefaultCompression returns the default Parquet compression codec.
func DefaultCompression() compress.Compression {
	return compress.Codecs.Zstd
}
