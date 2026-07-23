// Copyright 2026- EnterpriseDB
// SPDX-License-Identifier: Apache-2.0

package iceberg

import (
	"fmt"

	"github.com/google/uuid"
)

// DataFilePath generates a Hive-style partition path under a table name or
// catalog-managed table location.
// Format: {tableRoot}/data/{hivePath}/{uuid}.parquet
func DataFilePath(tableRoot, hivePath string) string {
	return fmt.Sprintf("%s/data/%s/%s.parquet", tableRoot, hivePath, uuid.New().String())
}

// MetadataPath generates a path for table metadata.
func MetadataPath(table string) string {
	return fmt.Sprintf("%s/metadata", table)
}
