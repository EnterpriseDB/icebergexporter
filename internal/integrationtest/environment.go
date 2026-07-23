// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

//go:build integration

// Package integrationtest provides isolated infrastructure for integration tests.
package integrationtest

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/compose"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	// Bucket is the MinIO bucket created for each test environment.
	Bucket = "icebergexporter-integration"
	// Namespace is the Iceberg namespace used by exporter integration tests.
	Namespace = "otel"
	// Warehouse is the Lakekeeper warehouse used by exporter integration tests.
	Warehouse = "otel"
	// Prefix is the object key prefix assigned to the test warehouse.
	Prefix = "iceberg"
	// Region is the S3 region exposed by the test MinIO service.
	Region = "us-east-1"
	// AccessKey authenticates clients to the test MinIO service.
	AccessKey = "minioadmin"
	// SecretKey authenticates clients to the test MinIO service.
	SecretKey = "minioadmin"
)

//go:embed testdata/docker-compose.yaml
var composeConfig string

// Stack selects the services required by an integration test.
type Stack int

const (
	// StackS3 starts MinIO and creates the test bucket.
	StackS3 Stack = iota
	// StackIceberg starts MinIO, Postgres, and Lakekeeper.
	StackIceberg
)

// Environment is an isolated set of services for an integration test.
type Environment struct {
	Context         context.Context
	S3Endpoint      string
	CatalogEndpoint string

	stack compose.ComposeStack
}

// NewEnvironment starts an isolated Compose stack and registers its cleanup
// with t. Ryuk is disabled because normal test teardown owns the stack lifecycle.
func NewEnvironment(t *testing.T, kind Stack) *Environment {
	t.Helper()

	services, readyService, strategy := stackSettings(t, kind)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	t.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")

	sharedHost, err := sharedHostName()
	if err != nil {
		t.Fatalf("get hostname shared with containers: %v", err)
	}

	stack, err := compose.NewDockerComposeWith(
		compose.WithStackReaders(strings.NewReader(composeConfig)),
	)
	if err != nil {
		t.Fatalf("create integration Compose stack: %v", err)
	}
	stack.WithEnv(map[string]string{"INTEGRATION_HOSTNAME": sharedHost})

	down := func() error {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()
		return errors.Join(stack.Down(cleanupCtx,
			compose.RemoveOrphans(true),
			compose.RemoveVolumes(true),
			compose.RemoveImagesLocal,
		), stack.Close())
	}
	if err := stack.
		WaitForService(readyService, strategy).
		Up(ctx, compose.RunServices(services...)); err != nil {
		_ = down()
		t.Fatalf("start integration Compose stack: %v", err)
	}
	t.Cleanup(func() {
		if err := down(); err != nil {
			t.Errorf("stop integration Compose stack: %v", err)
		}
	})

	minioContainer, err := stack.ServiceContainer(ctx, "minio")
	if err != nil {
		t.Fatalf("get MinIO container: %v", err)
	}
	minioPort, err := minioContainer.MappedPort(ctx, "9000/tcp")
	if err != nil {
		t.Fatalf("get MinIO port: %v", err)
	}
	s3Endpoint := "http://" + net.JoinHostPort(sharedHost, minioPort.Port())

	env := &Environment{
		Context:    ctx,
		S3Endpoint: s3Endpoint,
		stack:      stack,
	}
	if kind == StackS3 {
		ensureServiceExitedSuccessfully(t, ctx, stack, "minio-init")
		return env
	}

	lakekeeperContainer, err := stack.ServiceContainer(ctx, "lakekeeper")
	if err != nil {
		t.Fatalf("get Lakekeeper container: %v", err)
	}
	lakekeeperPort, err := lakekeeperContainer.MappedPort(ctx, "8181/tcp")
	if err != nil {
		t.Fatalf("get Lakekeeper port: %v", err)
	}
	catalogHost, err := lakekeeperContainer.Host(ctx)
	if err != nil {
		t.Fatalf("get Lakekeeper host: %v", err)
	}
	if catalogHost == "localhost" {
		catalogHost = "127.0.0.1"
	}
	catalogEndpoint := "http://" + net.JoinHostPort(catalogHost, lakekeeperPort.Port())
	configureLakekeeper(t, ctx, catalogEndpoint, s3Endpoint)
	env.CatalogEndpoint = catalogEndpoint + "/catalog"
	return env
}

// StopCatalog stops Lakekeeper while leaving its dependencies running.
func (e *Environment) StopCatalog(t *testing.T) {
	t.Helper()

	container, err := e.stack.ServiceContainer(e.Context, "lakekeeper")
	if err != nil {
		t.Fatalf("get Lakekeeper container: %v", err)
	}
	stopTimeout := 10 * time.Second
	if err := container.Stop(e.Context, &stopTimeout); err != nil {
		t.Fatalf("stop Lakekeeper: %v", err)
	}
}

// StartCatalog restarts Lakekeeper, refreshes CatalogEndpoint, and waits for
// its REST API to accept requests.
func (e *Environment) StartCatalog(t *testing.T) {
	t.Helper()

	container, err := e.stack.ServiceContainer(e.Context, "lakekeeper")
	if err != nil {
		t.Fatalf("get Lakekeeper container: %v", err)
	}
	if err := container.Start(e.Context); err != nil {
		t.Fatalf("start Lakekeeper: %v", err)
	}
	if err := wait.ForHTTP("/catalog/v1/config?warehouse="+Warehouse).
		WithPort("8181/tcp").
		WithForcedIPv4LocalHost().
		WithStatusCodeMatcher(func(status int) bool { return status == http.StatusOK }).
		WithStartupTimeout(2*time.Minute).
		WaitUntilReady(e.Context, container); err != nil {
		t.Fatalf("wait for Lakekeeper restart: %v", err)
	}
	lakekeeperPort, err := container.MappedPort(e.Context, "8181/tcp")
	if err != nil {
		t.Fatalf("get restarted Lakekeeper port: %v", err)
	}
	catalogHost, err := container.Host(e.Context)
	if err != nil {
		t.Fatalf("get restarted Lakekeeper host: %v", err)
	}
	if catalogHost == "localhost" {
		catalogHost = "127.0.0.1"
	}
	e.CatalogEndpoint = "http://" + net.JoinHostPort(catalogHost, lakekeeperPort.Port()) + "/catalog"
}

func stackSettings(t *testing.T, kind Stack) ([]string, string, wait.Strategy) {
	t.Helper()

	switch kind {
	case StackS3:
		return []string{"minio", "minio-init"}, "minio-init", wait.ForExit().WithExitTimeout(2 * time.Minute)
	case StackIceberg:
		return []string{"minio", "minio-init", "postgres", "lakekeeper-migrate", "lakekeeper"},
			"lakekeeper", wait.ForListeningPort("8181/tcp").WithStartupTimeout(5 * time.Minute)
	default:
		t.Fatalf("unknown integration stack %d", kind)
		return nil, "", nil
	}
}

func ensureServiceExitedSuccessfully(t *testing.T, ctx context.Context, stack compose.ComposeStack, service string) {
	t.Helper()

	container, err := stack.ServiceContainer(ctx, service)
	if err != nil {
		t.Fatalf("get %s container: %v", service, err)
	}
	state, err := container.State(ctx)
	if err != nil {
		t.Fatalf("get %s state: %v", service, err)
	}
	if state.ExitCode != 0 {
		t.Fatalf("%s exited with code %d", service, state.ExitCode)
	}
}

func configureLakekeeper(t *testing.T, ctx context.Context, endpoint, s3Endpoint string) {
	t.Helper()

	postJSON(t, ctx, endpoint+"/management/v1/bootstrap", map[string]any{
		"accept-terms-of-use": true,
	})
	postJSON(t, ctx, endpoint+"/management/v1/warehouse", map[string]any{
		"warehouse-name": Warehouse,
		"project-id":     "00000000-0000-0000-0000-000000000000",
		"storage-profile": map[string]any{
			"type":              "s3",
			"bucket":            Bucket,
			"key-prefix":        Prefix,
			"endpoint":          s3Endpoint,
			"region":            Region,
			"path-style-access": true,
			"flavor":            "minio",
			"sts-enabled":       true,
		},
		"storage-credential": map[string]any{
			"type":              "s3",
			"credential-type":   "access-key",
			"access-key-id":     AccessKey,
			"secret-access-key": SecretKey,
		},
	})
}

func sharedHostName() (string, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return "", fmt.Errorf("read hostname: %w", err)
	}
	if _, err := net.LookupHost(hostname); err != nil {
		return "", fmt.Errorf("resolve hostname %q: %w", hostname, err)
	}
	return hostname, nil
}

func postJSON(t *testing.T, ctx context.Context, endpoint string, value any) {
	t.Helper()

	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal request for %s: %v", endpoint, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("create request for %s: %v", endpoint, err)
	}
	request.Header.Set("Content-Type", "application/json")

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("POST %s: %v", endpoint, err)
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("POST %s returned %s: %s", endpoint, response.Status, body)
	}
}
