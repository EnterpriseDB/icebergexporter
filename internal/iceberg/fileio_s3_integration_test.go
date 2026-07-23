// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

//go:build integration

package iceberg

import (
	"bytes"
	"slices"
	"testing"

	"github.com/enterprisedb/icebergexporter/internal/integrationtest"
)

func TestS3FileIOLifecycle(t *testing.T) {
	env := integrationtest.NewEnvironment(t, integrationtest.StackS3)
	fileIO, err := NewS3FileIO(env.Context, S3Config{
		Endpoint:  env.S3Endpoint,
		Region:    integrationtest.Region,
		Bucket:    integrationtest.Bucket,
		Prefix:    "storage-test",
		AccessKey: integrationtest.AccessKey,
		SecretKey: integrationtest.SecretKey,
		PathStyle: true,
	})
	if err != nil {
		t.Fatalf("create S3 FileIO: %v", err)
	}

	const path = "otel_traces/data/test.parquet"
	want := []byte("parquet integration test payload")
	if err := fileIO.Write(env.Context, path, want); err != nil {
		t.Fatalf("write object: %v", err)
	}

	got, err := fileIO.Read(env.Context, path)
	if err != nil {
		t.Fatalf("read object: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("read object = %q, want %q", got, want)
	}

	keys, err := fileIO.List(env.Context, "otel_traces/data/")
	if err != nil {
		t.Fatalf("list objects: %v", err)
	}
	wantKey := "storage-test/" + path
	if !slices.Contains(keys, wantKey) {
		t.Fatalf("listed keys = %v, want %q", keys, wantKey)
	}

	if err := fileIO.Delete(env.Context, path); err != nil {
		t.Fatalf("delete object: %v", err)
	}
	keys, err = fileIO.List(env.Context, "otel_traces/data/")
	if err != nil {
		t.Fatalf("list objects after delete: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("listed keys after delete = %v, want none", keys)
	}
}
