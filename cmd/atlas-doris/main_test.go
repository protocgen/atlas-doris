package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/protocgen/atlas-doris/pkg/doris"
	"github.com/protocgen/atlas-doris/pkg/external"
)

func TestCLI_FullMigrationWorkflowAndErrorPaths(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	migDir := filepath.Join(tmpDir, "migrations")
	if err := os.MkdirAll(migDir, 0o755); err != nil {
		t.Fatalf("mkdir migrations: %v", err)
	}
	if err := os.WriteFile(filepath.Join(migDir, "00000000000000_tenant.sql"), nil, 0o644); err != nil {
		t.Fatalf("write baseline: %v", err)
	}

	// 1. migrate hash
	out, errOut, code := runCLI(ctx, "migrate", "hash", "--dir", "file://"+migDir)
	if code != 0 || !strings.Contains(out, "atlas.sum updated") {
		t.Fatalf("migrate hash failed (code=%d): %s", code, errOut)
	}

	// 2. Write desired v1 schema SQL file
	v1File := filepath.Join(tmpDir, "schema_v1_doris.sql")
	v1SQL := `
CREATE DATABASE IF NOT EXISTS internal.tenant_${TENANT_SLUG};

CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(32) NOT NULL DEFAULT "",
    publication_generation BIGINT NOT NULL DEFAULT "0",
    INDEX idx_patients_mrn (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation",
    "colocate_with" = "azra_patient_group"
);`
	if err := os.WriteFile(v1File, []byte(v1SQL), 0o644); err != nil {
		t.Fatalf("write v1 schema: %v", err)
	}

	// 3. migrate diff
	out, errOut, code = runCLI(ctx, "migrate", "diff", "initial_schema", "--dir", "file://"+migDir, "--to", "file://"+v1File, "--version", "20261024100000")
	if code != 0 || !strings.Contains(out, "Created migration 20261024100000_initial_schema.sql") {
		t.Fatalf("migrate diff v1 failed (code=%d): %s", code, errOut)
	}

	// 4. migrate validate & lint
	if out, errOut, code = runCLI(ctx, "migrate", "validate", "--dir", "file://"+migDir); code != 0 || !strings.Contains(out, "migrations directory is valid") {
		t.Fatalf("migrate validate failed (code=%d): %s", code, errOut)
	}
	if out, errOut, code = runCLI(ctx, "migrate", "lint", "--dir", "file://"+migDir, "--to", "file://"+v1File, "--include", tmpDir); code != 0 || !strings.Contains(out, "migrate lint passed") {
		t.Fatalf("migrate lint failed (code=%d): %s", code, errOut)
	}

	// 5. Write v2 schema
	v2File := filepath.Join(tmpDir, "schema_v2_doris.sql")
	v2SQL := strings.Replace(v1SQL, "mrn VARCHAR(32) NOT NULL DEFAULT \"\",", "mrn VARCHAR(64) NOT NULL DEFAULT \"\",", 1)
	v2SQL = strings.Replace(v2SQL, "publication_generation BIGINT NOT NULL DEFAULT \"0\",", "publication_generation BIGINT NOT NULL DEFAULT \"0\",\n    status VARCHAR(32) NOT NULL DEFAULT \"ACTIVE\",", 1)
	if err := os.WriteFile(v2File, []byte(v2SQL), 0o644); err != nil {
		t.Fatalf("write v2 schema: %v", err)
	}

	// 6. schema diff & migrate diff v2
	if out, errOut, code = runCLI(ctx, "schema", "diff", "--from", "file://"+v1File, "--to", "file://"+v2File); code != 0 || !strings.Contains(out, "ADD COLUMN status") {
		t.Fatalf("schema diff failed (code=%d): %s", code, errOut)
	}
	if _, errOut, code = runCLI(ctx, "migrate", "diff", "widen_mrn_add_status", "--dir", "file://"+migDir, "--to", "file://"+v2File, "--version", "20261024100001"); code != 0 {
		t.Fatalf("migrate diff v2 failed (code=%d): %s", code, errOut)
	}

	// 7. migrate apply --dry-run
	if out, errOut, code = runCLI(ctx, "migrate", "apply", "--dir", "file://"+migDir, "--dry-run", "--baseline", "00000000000000", "--var", "TENANT_SLUG=akron_general", "--var", "TENANT_BUCKETS=8"); code != 0 || !strings.Contains(out, "BUCKETS 8") {
		t.Fatalf("migrate apply --dry-run failed (code=%d): %s", code, errOut)
	}

	// 8. schema inspect, external-schema, help, version, no-ops
	outInspect, errOut, code := runCLI(ctx, "schema", "inspect", "--url", "file://"+migDir)
	if code != 0 {
		t.Fatalf("schema inspect failed (code=%d): %s", code, errOut)
	}
	outExt, errOut, code := runCLI(ctx, "external-schema", "--sql-file", v2File)
	if code != 0 || outInspect != outExt {
		t.Fatalf("external-schema mismatch (code=%d): %s", code, errOut)
	}
	outInspectHCL, errOut, code := runCLI(ctx, "schema", "inspect", "--url", "file://"+migDir, "--format", "hcl")
	if code != 0 || !strings.Contains(outInspectHCL, `table "patients"`) {
		t.Fatalf("schema inspect --format=hcl failed (code=%d): %s", code, errOut)
	}
	hclFile := filepath.Join(tmpDir, "schema_v2_doris.hcl")
	_ = os.WriteFile(hclFile, []byte(outInspectHCL), 0o644)
	if outExtHCL, errOut, code := runCLI(ctx, "external-schema", "--hcl-file", hclFile); code != 0 || outExtHCL != outInspect {
		t.Fatalf("external-schema --hcl-file failed (code=%d): %s", code, errOut)
	}
	if outVer, _, code := runCLI(ctx, "version"); code != 0 || !strings.Contains(outVer, "atlas-doris") {
		t.Errorf("unexpected version output: %q (code=%d)", outVer, code)
	}
	if outHelp, _, code := runCLI(ctx, "help"); code != 0 || !strings.Contains(outHelp, "Usage:") {
		t.Errorf("unexpected help output: %q (code=%d)", outHelp, code)
	}
	if outNoop, _, code := runCLI(ctx, "migrate", "diff", "noop_sync", "--dir", "file://"+migDir, "--to", "file://"+v2File); code != 0 || !strings.Contains(outNoop, "no changes to be made") {
		t.Errorf("expected no changes on synced migrate diff, got code=%d out=%q", code, outNoop)
	}
	if outDiffNoop, _, code := runCLI(ctx, "schema", "diff", "--from", "file://"+v2File, "--to", "file://"+v2File); code != 0 || !strings.Contains(outDiffNoop, "Schemas are identical") {
		t.Errorf("expected Schemas are identical, got code=%d out=%q", code, outDiffNoop)
	}

	// 9. Lint violation & diff error paths (destructive drop without --allow-destructive)
	emptyFile := filepath.Join(tmpDir, "empty_doris.sql")
	_ = os.WriteFile(emptyFile, []byte("CREATE DATABASE IF NOT EXISTS internal.tenant_${TENANT_SLUG};\n"), 0o644)
	if _, _, c := runCLI(ctx, "schema", "diff", "--from", "file://"+v2File, "--to", "file://"+emptyFile); c == 0 {
		t.Errorf("expected schema diff to fail on destructive drop without --allow-destructive")
	}
	if _, _, c := runCLI(ctx, "migrate", "diff", "drop_it", "--dir", "file://"+migDir, "--to", "file://"+emptyFile); c == 0 {
		t.Errorf("expected migrate diff to fail on destructive drop without --allow-destructive")
	}
	if _, _, c := runCLI(ctx, "migrate", "lint", "--dir", "file://"+migDir, "--to", "file://"+emptyFile); c == 0 {
		t.Errorf("expected migrate lint to fail on destructive drop without --allow-destructive")
	}

	// 10. All CLI validation and error paths
	errorCases := [][]string{
		{},
		{"unknown-cmd"},
		{"migrate"},
		{"migrate", "unknown-sub"},
		{"migrate", "diff"},
		{"migrate", "diff", "--unknown-flag"},
		{"migrate", "diff", "bad", "--dir", "file://" + migDir, "--to", "file:///nonexistent.sql", "--", "extra"},
		{"migrate", "validate"},
		{"migrate", "validate", "--unknown-flag"},
		{"migrate", "validate", "--dir", "file:///nonexistent_dir"},
		{"migrate", "hash"},
		{"migrate", "hash", "--unknown-flag"},
		{"migrate", "hash", "--dir", "file:///nonexistent_dir"},
		{"migrate", "lint"},
		{"migrate", "lint", "--unknown-flag"},
		{"migrate", "lint", "--dir", "file:///nonexistent_dir"},
		{"migrate", "lint", "--dir", "file://" + migDir, "--to", "file:///nonexistent.sql"},
		{"migrate", "status"},
		{"migrate", "status", "--unknown-flag"},
		{"migrate", "status", "--dir", "file://" + migDir, "--url", "invalid://url"},
		{"migrate", "apply"},
		{"migrate", "apply", "--unknown-flag"},
		{"migrate", "apply", "--dir", "file://" + migDir},
		{"migrate", "apply", "--dir", "file://" + migDir, "--url", "invalid://url"},
		{"migrate", "apply", "--dir", "file:///nonexistent_dir", "--dry-run"},
		{"migrate", "apply", "--dir", "file://" + migDir, "--dry-run", "--var", "BAD_VAR_NO_EQUALS"},
		{"schema"},
		{"schema", "unknown-sub"},
		{"schema", "inspect"},
		{"schema", "inspect", "--unknown-flag"},
		{"schema", "inspect", "--url", "file:///nonexistent.sql"},
		{"schema", "inspect", "--url", "file://" + v2File, "--format", "invalid"},
		{"schema", "diff"},
		{"schema", "diff", "--unknown-flag"},
		{"schema", "diff", "--from", "file:///nonexistent.sql", "--to", "file://" + v2File},
		{"schema", "diff", "--from", "file://" + v2File, "--to", "file:///nonexistent.sql"},
		{"schema", "parity"},
		{"schema", "parity", "--unknown-flag"},
		{"schema", "parity", "--doris", "/nonexistent.sql", "--iceberg", v2File},
		{"schema", "parity", "--doris", v2File, "--iceberg", "/nonexistent.sql"},
		{"external-schema"},
		{"external-schema", "--unknown-flag"},
	}
	for _, tc := range errorCases {
		if _, _, c := runCLI(ctx, tc...); c == 0 {
			t.Errorf("expected non-zero exit code for args %v", tc)
		}
	}
}

func TestCLI_SchemaParity_PassAndFailureCases(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	dorisSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_a.patients (
    patient_id VARCHAR(64) NOT NULL,
    notes TEXT,
    payload JSON,
    publication_generation BIGINT NOT NULL DEFAULT "0"
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 8
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation"
);`

	icebergSQL := `
CREATE TABLE IF NOT EXISTS azra_lake.tenant_a.patients (
    patient_id VARCHAR(64) NOT NULL,
    notes STRING,
    payload STRING,
    publication_generation BIGINT NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`

	dorisFile := filepath.Join(tmpDir, "patients_doris.sql")
	iceFile := filepath.Join(tmpDir, "patients_iceberg.sql")
	if err := os.WriteFile(dorisFile, []byte(dorisSQL), 0o644); err != nil {
		t.Fatalf("write dorisFile: %v", err)
	}
	if err := os.WriteFile(iceFile, []byte(icebergSQL), 0o644); err != nil {
		t.Fatalf("write iceFile: %v", err)
	}

	// 1. Passing parity check via --dir
	out, errOut, code := runCLI(ctx, "schema", "parity", "--dir", tmpDir)
	if code != 0 {
		t.Fatalf("schema parity --dir failed (code=%d): %s", code, errOut)
	}
	if !strings.Contains(out, "schema parity passed (1 table(s) verified)") {
		t.Errorf("unexpected schema parity stdout: %q", out)
	}

	// 2. Passing parity check via explicit --doris and --iceberg flags
	if _, errOut, code = runCLI(ctx, "schema", "parity", "--doris", dorisFile, "--iceberg", iceFile); code != 0 {
		t.Fatalf("schema parity explicit files failed (code=%d): %s", code, errOut)
	}

	// 3. Failing parity check via --dir when a malformed *_iceberg.sql file is present in --dir
	badIceDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(badIceDir, "patients_doris.sql"), []byte(dorisSQL), 0o644)
	_ = os.WriteFile(filepath.Join(badIceDir, "bad_iceberg.sql"), []byte("CREATE TABLE broken (\n"), 0o644)
	if _, errOut, code = runCLI(ctx, "schema", "parity", "--dir", badIceDir); code == 0 {
		t.Fatalf("expected schema parity --dir to fail when malformed bad_iceberg.sql is present in directory")
	} else if !strings.Contains(errOut, "load Iceberg schema") {
		t.Errorf("expected 'load Iceberg schema' error message, got: %s", errOut)
	}

	// 4. Failing parity checks: column count, type, nullability, and missing table
	badIceFile := filepath.Join(t.TempDir(), "bad_iceberg.sql")
	badIceSQL := `
CREATE TABLE IF NOT EXISTS azra_lake.tenant_a.patients (
    patient_id VARCHAR(64) NOT NULL,
    notes BIGINT NOT NULL,
    payload STRING,
    extra_col VARCHAR(16),
    publication_generation BIGINT NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);
CREATE TABLE IF NOT EXISTS azra_lake.tenant_a.ice_only_table (
    id BIGINT NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`
	_ = os.WriteFile(badIceFile, []byte(badIceSQL), 0o644)

	_, errOut, code = runCLI(ctx, "schema", "parity", "--doris", dorisFile, "--iceberg", badIceFile)
	if code == 0 {
		t.Fatalf("expected schema parity to fail on mismatched Iceberg schema")
	}
	for _, wantSub := range []string{
		"Iceberg column count mismatch",
		"Iceberg type mismatch",
		"nullability mismatch",
		"ice_only_table present in Iceberg schema but missing in Doris schema",
	} {
		if !strings.Contains(errOut, wantSub) {
			t.Errorf("expected parity error output to contain %q, got:\n%s", wantSub, errOut)
		}
	}

	// 5. Direct unit test of CheckSchemaParity edge cases
	if m := CheckSchemaParity(nil, nil); len(m) == 0 {
		t.Errorf("expected mismatch for nil schemas")
	}
	if m := CheckSchemaParity(doris.NewSchema(), doris.NewSchema()); len(m) == 0 {
		t.Errorf("expected mismatch for empty schemas")
	}

	sDoris, _ := doris.ParseSchema(dorisSQL)
	sReorderedIce, _ := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_a.patients (
    patient_id VARCHAR(64) NOT NULL,
    payload STRING,
    notes STRING,
    publication_generation BIGINT NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	mismatches := CheckSchemaParity(sDoris, sReorderedIce)
	if !strings.Contains(strings.Join(mismatches, "\n"), "order/name mismatch") {
		t.Errorf("expected CheckSchemaParity to report order/name mismatch, got: %v", mismatches)
	}

	// 6. Test LARGEINT <-> DECIMAL(38, 0), recursive ARRAY/MAP/STRUCT type compatibility, and partition presence mismatch
	sComplexDoris, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS internal.tenant_a.complex_items (
    item_id VARCHAR(64) NOT NULL,
    huge_seq LARGEINT NOT NULL,
    tags ARRAY<VARCHAR(64)> NOT NULL DEFAULT [],
    big_nums ARRAY<LARGEINT> NOT NULL DEFAULT [],
    attrs MAP<VARCHAR(32), LARGEINT>,
    meta STRUCT<label:VARCHAR(64), count:LARGEINT>
)
UNIQUE KEY(item_id)
PARTITION BY LIST (item_id) ()
DISTRIBUTED BY HASH(item_id) BUCKETS 4;`)
	if err != nil {
		t.Fatalf("ParseSchema(sComplexDoris): %v", err)
	}
	sComplexIce, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_a.complex_items (
    item_id STRING NOT NULL,
    huge_seq DECIMAL(38, 0) NOT NULL,
    tags ARRAY<STRING> NOT NULL,
    big_nums ARRAY<DECIMAL(38, 0)> NOT NULL,
    attrs MAP<STRING, DECIMAL(38, 0)>,
    meta STRUCT<label:STRING, count:DECIMAL(38, 0)>
)
PARTITION BY LIST (item_id) ()
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("ParseSchema(sComplexIce): %v", err)
	}
	if m := CheckSchemaParity(sComplexDoris, sComplexIce); len(m) != 0 {
		t.Fatalf("expected 0 parity mismatches for LARGEINT/ARRAY/MAP/STRUCT Doris<->Iceberg mappings, got: %v", m)
	}

	// Partition presence mismatch when one side is partitioned and the other is unpartitioned
	sUnpartitionedIce := sComplexIce.Clone()
	sUnpartitionedIce.Tables[0].Partition = nil
	if m := CheckSchemaParity(sComplexDoris, sUnpartitionedIce); !strings.Contains(strings.Join(m, "\n"), "Iceberg partition presence mismatch") {
		t.Errorf("expected Iceberg partition presence mismatch when Iceberg table is unpartitioned, got: %v", m)
	}
	sUnpartitionedDoris := sComplexDoris.Clone()
	sUnpartitionedDoris.Tables[0].Partition = nil
	if m := CheckSchemaParity(sUnpartitionedDoris, sComplexIce); !strings.Contains(strings.Join(m, "\n"), "Iceberg partition presence mismatch") {
		t.Errorf("expected Iceberg partition presence mismatch when Doris table is unpartitioned, got: %v", m)
	}

	// Inner type mismatch on ARRAY, MAP, and STRUCT
	sBadInnerIce := sComplexIce.Clone()
	sBadInnerIce.Tables[0].Columns[2].Type = "ARRAY<BIGINT>"
	sBadInnerIce.Tables[0].Columns[4].Type = "MAP<STRING, VARCHAR(16)>"
	sBadInnerIce.Tables[0].Columns[5].Type = "STRUCT<label:STRING>"
	innerMismatches := strings.Join(CheckSchemaParity(sComplexDoris, sBadInnerIce), "\n")
	for _, colName := range []string{`column "tags"`, `column "attrs"`, `column "meta"`} {
		if !strings.Contains(innerMismatches, colName) {
			t.Errorf("expected inner complex type mismatch on %s, got:\n%s", colName, innerMismatches)
		}
	}

	// 7. Test TINYINT / SMALLINT / ARRAY<SMALLINT> <-> Iceberg INT / ARRAY<INT> parity
	sSmallIntDoris, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS internal.tenant_a.small_int_items (
    item_id VARCHAR(64) NOT NULL,
    score TINYINT,
    part_index SMALLINT,
    scores ARRAY<SMALLINT>
)
UNIQUE KEY(item_id)
DISTRIBUTED BY HASH(item_id) BUCKETS 4;`)
	if err != nil {
		t.Fatalf("ParseSchema(sSmallIntDoris): %v", err)
	}
	sSmallIntIce, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_a.small_int_items (
    item_id VARCHAR(64) NOT NULL,
    score INT,
    part_index INT,
    scores ARRAY<INT>
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("ParseSchema(sSmallIntIce): %v", err)
	}
	if m := CheckSchemaParity(sSmallIntDoris, sSmallIntIce); len(m) != 0 {
		t.Fatalf("expected 0 parity mismatches for TINYINT/SMALLINT/ARRAY<SMALLINT> <-> INT/ARRAY<INT>, got: %v", m)
	}
	sBadSmallIntIce := sSmallIntIce.Clone()
	sBadSmallIntIce.Tables[0].Columns[2].Type = "STRING"
	if m := strings.Join(CheckSchemaParity(sSmallIntDoris, sBadSmallIntIce), "\n"); !strings.Contains(m, `column "part_index": Iceberg type mismatch`) {
		t.Errorf("expected Iceberg type mismatch for SMALLINT <-> STRING, got:\n%s", m)
	}
}

// TestProto2TypeCrossRepoGoldenContract verifies SQL/HCL equivalence, CheckSchemaParity
// (including non-key and expression Iceberg partition rules), and live proto2type contract parity.
func TestProto2TypeCrossRepoGoldenContract(t *testing.T) {
	dorisSQL := `
CREATE DATABASE IF NOT EXISTS internal.tenant_${TENANT_SLUG};

CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patient_profiles (
    tenant_id VARCHAR(64) NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    full_name VARCHAR(128) NOT NULL DEFAULT "",
    status VARCHAR(32) NOT NULL DEFAULT "ACTIVE",
    clinical_notes TEXT,
    profile_embedding ARRAY<FLOAT> NOT NULL,
    publication_generation BIGINT NOT NULL DEFAULT "0",
    INDEX idx_status (status) USING INVERTED,
    INDEX idx_clinical_notes (clinical_notes) USING INVERTED PROPERTIES("parser" = "english"),
    INDEX idx_ngram_full_name (full_name) USING NGRAM_BF PROPERTIES("gram_size" = "3", "bf_size" = "256"),
    INDEX idx_ann_profile_embedding (profile_embedding) USING ANN PROPERTIES("index_type" = "hnsw", "metric_type" = "cosine_distance", "dim" = "768")
)
UNIQUE KEY(tenant_id, patient_id)
PARTITION BY LIST (tenant_id) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation",
    "colocate_with" = "azra_patient_group",
    "bloom_filter_columns" = "patient_id, mrn"
);

CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patient_note_chunks (
    tenant_id VARCHAR(64) NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    chunk_id VARCHAR(64) NOT NULL,
    event_date DATE NOT NULL,
    chunk_text TEXT,
    chunk_embedding ARRAY<FLOAT> NOT NULL,
    INDEX idx_chunk_text (chunk_text) USING INVERTED PROPERTIES("parser" = "english"),
    INDEX idx_chunk_embedding (chunk_embedding) USING ANN PROPERTIES("index_type" = "hnsw", "metric_type" = "l2_distance", "dim" = "768")
)
DUPLICATE KEY(tenant_id, patient_id, chunk_id)
PARTITION BY RANGE (event_date) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "colocate_with" = "azra_patient_group"
);`

	dorisHCL := `
schema "tenant_${TENANT_SLUG}" {
  catalog = "internal"
}

table "patient_profiles" {
  schema = "schema.tenant_${TENANT_SLUG}"
  column "tenant_id" {
    type = varchar(64)
    null = false
  }
  column "patient_id" {
    type = varchar(64)
    null = false
  }
  column "mrn" {
    type = varchar(64)
    null = false
    default = ""
  }
  column "full_name" {
    type = varchar(128)
    null = false
    default = ""
  }
  column "status" {
    type = varchar(32)
    null = false
    default = "ACTIVE"
  }
  column "clinical_notes" {
    type = text
    null = true
  }
  column "profile_embedding" {
    type = array<float>
    null = false
  }
  column "publication_generation" {
    type = bigint
    null = false
    default = "0"
  }
  unique_key {
    columns = [column.tenant_id, column.patient_id]
    merge_on_write = true
    sequence_col = column.publication_generation
  }
  partition_by_list {
    columns = [column.tenant_id]
  }
  distributed_by_hash {
    columns = [column.patient_id]
    buckets = "${TENANT_BUCKETS}"
  }
  index "idx_status" {
    columns = [column.status]
    using = "INVERTED"
  }
  index "idx_clinical_notes" {
    columns = [column.clinical_notes]
    using = "INVERTED"
    properties = {
      parser = "english"
    }
  }
  index "idx_ngram_full_name" {
    columns = [column.full_name]
    using = "NGRAM_BF"
    properties = {
      gram_size = "3"
      bf_size = "256"
    }
  }
  index "idx_ann_profile_embedding" {
    columns = [column.profile_embedding]
    using = "ANN"
    properties = {
      index_type = "hnsw"
      metric_type = "cosine_distance"
      dim = "768"
    }
  }
  properties = {
    storage_vault_name = "azra_lakehouse_vault"
    enable_unique_key_merge_on_write = "true"
    "function_column.sequence_col" = "publication_generation"
    colocate_with = "azra_patient_group"
    bloom_filter_columns = "patient_id, mrn"
  }
}

table "patient_note_chunks" {
  schema = "schema.tenant_${TENANT_SLUG}"
  column "tenant_id" {
    type = varchar(64)
    null = false
  }
  column "patient_id" {
    type = varchar(64)
    null = false
  }
  column "chunk_id" {
    type = varchar(64)
    null = false
  }
  column "event_date" {
    type = date
    null = false
  }
  column "chunk_text" {
    type = text
    null = true
  }
  column "chunk_embedding" {
    type = array<float>
    null = false
  }
  duplicate_key {
    columns = [column.tenant_id, column.patient_id, column.chunk_id]
  }
  partition_by_range {
    columns = [column.event_date]
  }
  distributed_by_hash {
    columns = [column.patient_id]
    buckets = "${TENANT_BUCKETS}"
  }
  index "idx_chunk_text" {
    columns = [column.chunk_text]
    using = "INVERTED"
    properties = {
      parser = "english"
    }
  }
  index "idx_chunk_embedding" {
    columns = [column.chunk_embedding]
    using = "ANN"
    properties = {
      index_type = "hnsw"
      metric_type = "l2_distance"
      dim = "768"
    }
  }
  properties = {
    storage_vault_name = "azra_lakehouse_vault"
    colocate_with = "azra_patient_group"
  }
}`

	icebergSQL := `
CREATE DATABASE IF NOT EXISTS azra_lake.tenant_${TENANT_SLUG};

CREATE TABLE IF NOT EXISTS azra_lake.tenant_${TENANT_SLUG}.patient_profiles (
    tenant_id VARCHAR(64) NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL,
    full_name VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL,
    clinical_notes STRING,
    profile_embedding ARRAY<FLOAT> NOT NULL,
    publication_generation BIGINT NOT NULL
)
PARTITION BY LIST (tenant_id) ()
PROPERTIES (
    "compression_codec" = "zstd"
);

CREATE TABLE IF NOT EXISTS azra_lake.tenant_${TENANT_SLUG}.patient_note_chunks (
    tenant_id VARCHAR(64) NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    chunk_id VARCHAR(64) NOT NULL,
    event_date DATE NOT NULL,
    chunk_text STRING,
    chunk_embedding ARRAY<FLOAT> NOT NULL
)
PARTITION BY RANGE (event_date) ()
PROPERTIES (
    "compression_codec" = "zstd"
);`

	icebergHCL := `
schema "tenant_${TENANT_SLUG}" {
  catalog = "azra_lake"
}

table "patient_profiles" {
  catalog = "azra_lake"
  schema = "schema.tenant_${TENANT_SLUG}"
  column "tenant_id" {
    type = varchar(64)
    null = false
  }
  column "patient_id" {
    type = varchar(64)
    null = false
  }
  column "mrn" {
    type = varchar(64)
    null = false
  }
  column "full_name" {
    type = varchar(128)
    null = false
  }
  column "status" {
    type = varchar(32)
    null = false
  }
  column "clinical_notes" {
    type = string
    null = true
  }
  column "profile_embedding" {
    type = array<float>
    null = false
  }
  column "publication_generation" {
    type = bigint
    null = false
  }
  partition_by_list {
    columns = [column.tenant_id]
  }
  properties = {
    compression_codec = "zstd"
  }
}

table "patient_note_chunks" {
  catalog = "azra_lake"
  schema = "schema.tenant_${TENANT_SLUG}"
  column "tenant_id" {
    type = varchar(64)
    null = false
  }
  column "patient_id" {
    type = varchar(64)
    null = false
  }
  column "chunk_id" {
    type = varchar(64)
    null = false
  }
  column "event_date" {
    type = date
    null = false
  }
  column "chunk_text" {
    type = string
    null = true
  }
  column "chunk_embedding" {
    type = array<float>
    null = false
  }
  partition_by_range {
    columns = [column.event_date]
  }
  properties = {
    compression_codec = "zstd"
  }
}`

	sDorisSQL, err := doris.ParseSchemaAuto(dorisSQL, "profiles_doris.sql")
	if err != nil {
		t.Fatalf("ParseSchemaAuto(dorisSQL): %v", err)
	}
	sDorisHCL, err := doris.ParseSchemaAuto(dorisHCL, "profiles_doris.hcl")
	if err != nil {
		t.Fatalf("ParseSchemaAuto(dorisHCL): %v", err)
	}
	sIcebergSQL, err := doris.ParseSchemaAuto(icebergSQL, "profiles_iceberg.sql")
	if err != nil {
		t.Fatalf("ParseSchemaAuto(icebergSQL): %v", err)
	}
	sIcebergHCL, err := doris.ParseSchemaAuto(icebergHCL, "profiles_iceberg.hcl")
	if err != nil {
		t.Fatalf("ParseSchemaAuto(icebergHCL): %v", err)
	}

	// 1. SQL <-> HCL equivalence across Doris and Iceberg
	for _, pair := range []struct {
		name string
		sqlS *doris.Schema
		hclS *doris.Schema
	}{
		{"doris", sDorisSQL, sDorisHCL},
		{"iceberg", sIcebergSQL, sIcebergHCL},
	} {
		stmts, err := doris.Diff(pair.sqlS, pair.hclS)
		if err != nil || len(stmts) != 0 {
			t.Fatalf("%s SQL <-> HCL diff produced %d stmts (err=%v):\n%s", pair.name, len(stmts), err, doris.FormatStatements(stmts))
		}
		if v := doris.LintSchema(pair.sqlS); len(v) != 0 {
			t.Fatalf("%s SQL LintSchema failed: %v", pair.name, v)
		}
		if v := doris.LintSchema(pair.hclS); len(v) != 0 {
			t.Fatalf("%s HCL LintSchema failed: %v", pair.name, v)
		}
	}

	// 2. FormatHCL round-trip on Doris HCL
	formattedDorisHCL := doris.FormatHCL(sDorisHCL)
	reParsedDorisHCL, err := doris.ParseHCL(formattedDorisHCL)
	if err != nil {
		t.Fatalf("ParseHCL(formattedDorisHCL): %v", err)
	}
	if doris.FormatHCL(reParsedDorisHCL) != formattedDorisHCL {
		t.Fatalf("FormatHCL not idempotent on Doris golden HCL")
	}

	// 3. CheckSchemaParity passes with 0 mismatches on both SQL and HCL golden sets
	if m := CheckSchemaParity(sDorisSQL, sIcebergSQL); len(m) != 0 {
		t.Fatalf("CheckSchemaParity(SQL) failed: %v", m)
	}
	if m := CheckSchemaParity(sDorisHCL, sIcebergHCL); len(m) != 0 {
		t.Fatalf("CheckSchemaParity(HCL) failed: %v", m)
	}

	// 4. Verify CheckSchemaParity catches Iceberg partition column drift
	driftIce := sIcebergSQL.Clone()
	driftIce.Tables[0].Partition.Columns = []string{"patient_id"}
	driftMismatches := strings.Join(CheckSchemaParity(sDorisSQL, driftIce), "\n")
	if !strings.Contains(driftMismatches, "Iceberg partition columns mismatch") {
		t.Errorf("expected drift CheckSchemaParity to report Iceberg partition columns mismatch, got:\n%s", driftMismatches)
	}

	// Verify Doris UNIQUE KEY table with non-key Iceberg-only partition spec (e.g. event_month not in UNIQUE KEY) passes parity
	nonKeyPartDoris := sDorisSQL.Clone()
	nonKeyPartDoris.Tables[0].Partition = nil
	nonKeyPartIce := sIcebergSQL.Clone()
	nonKeyPartIce.Tables[0].Partition.Columns = []string{"status"}
	if m := CheckSchemaParity(nonKeyPartDoris, nonKeyPartIce); len(m) != 0 {
		t.Errorf("expected Doris UNIQUE KEY table with non-key Iceberg partition column to pass parity, got: %v", m)
	}
	// Verify mixed Iceberg partition containing a Doris key column and a non-key column still flags the missing Doris partition
	mixedKeyPartIce := sIcebergSQL.Clone()
	mixedKeyPartIce.Tables[0].Partition.Columns = []string{"tenant_id", "status"}
	if m := CheckSchemaParity(nonKeyPartDoris, mixedKeyPartIce); len(m) == 0 {
		t.Errorf("expected mixed key + non-key Iceberg partition (tenant_id, status) on unpartitioned Doris UNIQUE KEY table to fail parity")
	}
	// Verify Iceberg expression partition (RawExpr) on non-key column passes parity, while expression partition on key column fails
	exprNonKeyIce := sIcebergSQL.Clone()
	exprNonKeyIce.Tables[0].Partition = &doris.PartitionClause{
		Kind:    "EXPR",
		RawExpr: "day(`status`)",
	}
	if m := CheckSchemaParity(nonKeyPartDoris, exprNonKeyIce); len(m) != 0 {
		t.Errorf("expected Doris UNIQUE KEY table with non-key Iceberg expression partition to pass parity, got: %v", m)
	}
	exprKeyIce := sIcebergSQL.Clone()
	exprKeyIce.Tables[0].Partition = &doris.PartitionClause{
		Kind:    "EXPR",
		RawExpr: "bucket(16, tenant_id)",
	}
	if m := CheckSchemaParity(nonKeyPartDoris, exprKeyIce); len(m) == 0 {
		t.Errorf("expected Doris UNIQUE KEY table with key-column Iceberg expression partition to fail parity")
	}
	// Verify keyless Doris table (dt.Key == nil) with partitioned Iceberg table fails parity without panicking
	keylessDoris := nonKeyPartDoris.Clone()
	keylessDoris.Tables[0].Key = nil
	if m := CheckSchemaParity(keylessDoris, nonKeyPartIce); len(m) == 0 {
		t.Errorf("expected keyless Doris table with partitioned Iceberg table to fail parity")
	}
	// Whereas DUPLICATE KEY table with dt.Partition == nil && it.Partition != nil fails parity
	unpartDupDoris := sDorisSQL.Clone()
	unpartDupDoris.Tables[1].Partition = nil
	if m := CheckSchemaParity(unpartDupDoris, sIcebergSQL); len(m) == 0 {
		t.Errorf("expected Doris DUPLICATE KEY table with Iceberg-only partition spec to fail parity")
	}

	// 5. Exercise live ../proto2type plugin binary when sibling repository is present
	t.Run("live_proto2type_binary_contract", func(t *testing.T) {
		var proto2typeDir string
		for _, cand := range []string{
			filepath.Join("..", "..", "..", "proto2type"),
			filepath.Join("..", "..", "proto2type"),
		} {
			if _, err := os.Stat(filepath.Join(cand, "proto", "proto2type", "options.proto")); err == nil {
				proto2typeDir = filepath.Clean(cand)
				break
			}
		}
		if proto2typeDir == "" {
			t.Skip("skipping live proto2type binary subtest: sibling proto2type repository not found")
		}

		protoDir := t.TempDir()
		protoFile := filepath.Join(protoDir, "doris_tenant_profile.proto")
		protoContent := `syntax = "proto3";
package test.tenant.v1;
option go_package = "github.com/protocgen/atlas-doris/testdata/tenantv1";

import "proto2type/options.proto";

message PatientProfile {
  option (proto2type.message).table = {
    table_name: "patient_profiles"
    database_scope: "TENANT"
    unique_key_columns: ["tenant_id", "patient_id"]
    distributed_by_column: "patient_id"
    sequence_col: "publication_generation"
    colocate_group: "azra_patient_group"
    storage_vault_name: "azra_lakehouse_vault"
  };

  string tenant_id = 1 [(proto2type.field).column = { doris_type: "VARCHAR(64)", is_unique_key: true }];
  string patient_id = 2 [(proto2type.field).column = { doris_type: "VARCHAR(64)", is_unique_key: true }];
  string mrn = 3 [(proto2type.field).column = { doris_type: "VARCHAR(64)", default_value: "", inverted_index: true }];
  int64 publication_generation = 4 [(proto2type.field).column = { doris_type: "BIGINT", default_value: "0", is_sequence_col: true }];
}
`
		if err := os.WriteFile(protoFile, []byte(protoContent), 0o644); err != nil {
			t.Fatalf("write protoFile: %v", err)
		}

		pluginBin := filepath.Join(t.TempDir(), "protoc-gen-proto2type")
		buildCmd := exec.Command("go", "build", "-o", pluginBin, ".")
		buildCmd.Dir = proto2typeDir
		buildCmd.Env = append(os.Environ(), "GOWORK=off")
		if out, err := buildCmd.CombinedOutput(); err != nil {
			t.Fatalf("build protoc-gen-proto2type failed: %v\n%s", err, string(out))
		}

		protoInclude := filepath.Join(proto2typeDir, "proto")
		ctx := context.Background()
		loadOpts := func(target external.TargetFilter) external.LoadOptions {
			return external.LoadOptions{
				Target:        target,
				ProtoIncludes: []string{protoInclude},
				PluginPath:    pluginBin,
			}
		}

		liveDorisSQL, err := external.LoadSchema(ctx, "proto://"+protoFile+"?mode=ddl", loadOpts(external.TargetDoris))
		if err != nil {
			t.Fatalf("LoadSchema(live Doris SQL): %v", err)
		}
		liveDorisHCL, err := external.LoadSchema(ctx, "proto://"+protoFile+"?mode=hcl", loadOpts(external.TargetDoris))
		if err != nil {
			t.Fatalf("LoadSchema(live Doris HCL): %v", err)
		}
		liveIcebergSQL, err := external.LoadSchema(ctx, "proto://"+protoFile+"?mode=ddl", loadOpts(external.TargetIceberg))
		if err != nil {
			t.Fatalf("LoadSchema(live Iceberg SQL): %v", err)
		}
		liveIcebergHCL, err := external.LoadSchema(ctx, "proto://"+protoFile+"?mode=hcl", loadOpts(external.TargetIceberg))
		if err != nil {
			t.Fatalf("LoadSchema(live Iceberg HCL): %v", err)
		}

		if stmts, err := doris.Diff(liveDorisSQL, liveDorisHCL); err != nil || len(stmts) != 0 {
			t.Fatalf("live Doris SQL <-> HCL diff = %d stmts (err=%v):\n%s", len(stmts), err, doris.FormatStatements(stmts))
		}
		if stmts, err := doris.Diff(liveIcebergSQL, liveIcebergHCL); err != nil || len(stmts) != 0 {
			t.Fatalf("live Iceberg SQL -> HCL diff = %d stmts (err=%v):\n%s", len(stmts), err, doris.FormatStatements(stmts))
		}
		if stmts, err := doris.Diff(liveIcebergHCL, liveIcebergSQL); err != nil || len(stmts) != 0 {
			t.Fatalf("live Iceberg HCL -> SQL diff = %d stmts (err=%v):\n%s", len(stmts), err, doris.FormatStatements(stmts))
		}
		if v := doris.LintSchema(liveDorisSQL); len(v) != 0 {
			t.Fatalf("live Doris LintSchema violations: %v", v)
		}
		if v := doris.LintSchema(liveIcebergSQL); len(v) != 0 {
			t.Fatalf("live Iceberg LintSchema violations: %v", v)
		}
		if m := CheckSchemaParity(liveDorisSQL, liveIcebergSQL); len(m) != 0 {
			t.Fatalf("live CheckSchemaParity(SQL) mismatches: %v", m)
		}
		if m := CheckSchemaParity(liveDorisHCL, liveIcebergHCL); len(m) != 0 {
			t.Fatalf("live CheckSchemaParity(HCL) mismatches: %v", m)
		}

		out, errOut, code := runCLI(
			ctx,
			"schema", "parity",
			"--doris", "proto://"+protoFile,
			"--iceberg", "proto://"+protoFile,
			"--include", protoInclude,
			"--plugin", pluginBin,
		)
		if code != 0 || !strings.Contains(out, "schema parity passed") {
			t.Fatalf("schema parity CLI on live proto2type failed (code=%d): out=%q err=%s", code, out, errOut)
		}
	})
}

func runCLI(ctx context.Context, args ...string) (string, string, int) {
	var stdout, stderr bytes.Buffer
	code := Run(ctx, args, &stdout, &stderr)
	return stdout.String(), stderr.String(), code
}

func TestMainEntrypoint(t *testing.T) {
	origExit := exitFunc
	origArgs := os.Args
	defer func() {
		exitFunc = origExit
		os.Args = origArgs
	}()
	gotCode := -1
	exitFunc = func(c int) { gotCode = c }
	os.Args = []string{"atlas-doris", "version"}
	main()
	if gotCode != 0 {
		t.Errorf("expected exit code 0 from main(), got %d", gotCode)
	}
}

func TestReorderFlagsFirst_PreservesTerminator(t *testing.T) {
	got := reorderFlagsFirst(
		[]string{"--dir", "file://m", "--to", "file://s.sql", "--", "-my-name"},
		nil,
	)
	want := []string{"--dir", "file://m", "--to", "file://s.sql", "--", "-my-name"}
	if len(got) != len(want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("at index %d: expected %q, got %q (full: %v)", i, want[i], got[i], got)
		}
	}
}

func TestCLI_Stage1B_RepeatableToAndV030(t *testing.T) {
	ctx := context.Background()

	// 1. Version must report Version
	wantVersion := "atlas-doris " + Version
	if out, errOut, code := runCLI(ctx, "version"); code != 0 || strings.TrimSpace(out) != wantVersion {
		t.Fatalf("expected %q, got out=%q err=%q code=%d", wantVersion, out, errOut, code)
	}

	tmpDir := t.TempDir()
	dorisA := filepath.Join(tmpDir, "a_doris.sql")
	dorisB := filepath.Join(tmpDir, "b_doris.sql")
	iceA := filepath.Join(tmpDir, "a_iceberg.sql")
	iceB := filepath.Join(tmpDir, "b_iceberg.sql")

	if err := os.WriteFile(dorisA, []byte("CREATE TABLE internal.tenant_duke.patients (patient_id VARCHAR(64) NOT NULL) UNIQUE KEY(patient_id) DISTRIBUTED BY HASH(patient_id) BUCKETS 4;\n"), 0o644); err != nil {
		t.Fatalf("write dorisA: %v", err)
	}
	if err := os.WriteFile(dorisB, []byte("CREATE TABLE internal.tenant_duke.encounters (encounter_id VARCHAR(64) NOT NULL) UNIQUE KEY(encounter_id) DISTRIBUTED BY HASH(encounter_id) BUCKETS 4;\n"), 0o644); err != nil {
		t.Fatalf("write dorisB: %v", err)
	}
	if err := os.WriteFile(iceA, []byte("CREATE TABLE azra_lake.tenant_duke.patients (patient_id STRING NOT NULL) ENGINE=iceberg;\n"), 0o644); err != nil {
		t.Fatalf("write iceA: %v", err)
	}
	if err := os.WriteFile(iceB, []byte("CREATE TABLE azra_lake.tenant_duke.encounters (encounter_id STRING NOT NULL) ENGINE=iceberg;\n"), 0o644); err != nil {
		t.Fatalf("write iceB: %v", err)
	}

	// 2. Repeatable --to on migrate diff merges multiple files cleanly
	migDir := filepath.Join(tmpDir, "migrations")
	if err := os.MkdirAll(migDir, 0o755); err != nil {
		t.Fatalf("mkdir migrations: %v", err)
	}
	out, errOut, code := runCLI(ctx,
		"migrate", "diff", "multi_source",
		"--dir", "file://"+migDir,
		"--to", "file://"+dorisA,
		"--to", "file://"+dorisB,
		"--version", "20261115000000",
	)
	if code != 0 || !strings.Contains(out, "Created migration 20261115000000_multi_source.sql") {
		t.Fatalf("migrate diff repeatable --to failed: code=%d out=%q err=%s", code, out, errOut)
	}

	// 3. Repeatable --to on migrate lint matches merged target
	out, errOut, code = runCLI(ctx,
		"migrate", "lint",
		"--dir", "file://"+migDir,
		"--to", "file://"+dorisA,
		"--to", "file://"+dorisB,
	)
	if code != 0 || !strings.Contains(out, "migrate lint passed") {
		t.Fatalf("migrate lint repeatable --to failed: code=%d out=%q err=%s", code, out, errOut)
	}

	// 4. Repeatable --from / --to on schema diff
	out, errOut, code = runCLI(ctx,
		"schema", "diff",
		"--from", "file://"+dorisA,
		"--from", "file://"+dorisB,
		"--to", "file://"+dorisA,
		"--to", "file://"+dorisB,
	)
	if code != 0 || !strings.Contains(out, "Schemas are identical") {
		t.Fatalf("schema diff repeatable --from/--to failed: code=%d out=%q err=%s", code, out, errOut)
	}

	// 5. Repeatable --doris / --iceberg on schema parity
	out, errOut, code = runCLI(ctx,
		"schema", "parity",
		"--doris", "file://"+dorisA,
		"--doris", "file://"+dorisB,
		"--iceberg", "file://"+iceA,
		"--iceberg", "file://"+iceB,
	)
	if code != 0 || !strings.Contains(out, "2 table(s) verified") {
		t.Fatalf("schema parity repeatable flags failed: code=%d out=%q err=%s", code, out, errOut)
	}

	// 6. --chain-scope and --non-blocking on migrate apply --dry-run
	out, errOut, code = runCLI(ctx,
		"migrate", "apply",
		"--dir", "file://"+migDir,
		"--chain-scope", "hl7-ingest",
		"--non-blocking",
		"--dry-run",
	)
	if code != 0 || !strings.Contains(out, "patients") || !strings.Contains(out, "encounters") {
		t.Fatalf("migrate apply --chain-scope --non-blocking --dry-run failed: code=%d out=%q err=%s", code, out, errOut)
	}

	// Invalid --chain-scope fails cleanly
	if _, errOut, code = runCLI(ctx,
		"migrate", "apply",
		"--dir", "file://"+migDir,
		"--chain-scope", "bad:scope",
		"--dry-run",
	); code == 0 || !strings.Contains(errOut, "invalid chain scope") {
		t.Fatalf("expected invalid chain scope error, got code=%d err=%s", code, errOut)
	}
}

func TestStage1B_CLIFixes(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	dorisSQL := filepath.Join(tmpDir, "patients_doris.sql")
	iceSQL := filepath.Join(tmpDir, "patients_iceberg.sql")
	if err := os.WriteFile(dorisSQL, []byte("CREATE TABLE internal.tenant_a.patients (id VARCHAR(64) NOT NULL, flag TINYINT) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;\n"), 0o644); err != nil {
		t.Fatalf("write doris sql: %v", err)
	}
	if err := os.WriteFile(iceSQL, []byte("CREATE TABLE azra_lake.tenant_a.patients (id STRING NOT NULL, flag INT) ENGINE=iceberg;\n"), 0o644); err != nil {
		t.Fatalf("write ice sql: %v", err)
	}

	// parityIcebergTypesCompatible explicitly accepts raw TINYINT(1) against INT or BOOLEAN
	if !parityIcebergTypesCompatible("TINYINT(1)", "INT") || !parityIcebergTypesCompatible("TINYINT(1)", "BOOLEAN") || parityIcebergTypesCompatible("BOOLEAN", "INT") {
		t.Errorf("unexpected raw TINYINT(1) parity results")
	}

	// schema parity passes for TINYINT <-> Iceberg INT
	out, errOut, code := runCLI(ctx, "schema", "parity", "--dir", tmpDir)
	if code != 0 || !strings.Contains(out, "1 table(s) verified") {
		t.Fatalf("expected parity with TINYINT<->INT to pass: code=%d out=%q err=%s", code, out, errOut)
	}

	// schema parity rejects combining --dir with --doris or --iceberg
	if _, errOut, code = runCLI(ctx, "schema", "parity", "--dir", tmpDir, "--doris", dorisSQL); code == 0 || !strings.Contains(errOut, "cannot be combined") {
		t.Errorf("expected --dir + --doris error, got code=%d err=%s", code, errOut)
	}

	// schema inspect honors ?target=doris when --target is omitted, and CLI --target=iceberg overrides ?target=doris
	outQ, errOut, code := runCLI(ctx, "schema", "inspect", "--url", "file://"+tmpDir+"?target=doris")
	if code != 0 || !strings.Contains(outQ, "internal.tenant_a.patients") || strings.Contains(outQ, "azra_lake") {
		t.Errorf("expected URL ?target=doris to work when --target omitted: code=%d out=%q err=%s", code, outQ, errOut)
	}
	outOverride, errOut, code := runCLI(ctx, "schema", "inspect", "--url", "file://"+tmpDir+"?target=doris", "--target", "iceberg")
	if code != 0 || !strings.Contains(outOverride, "azra_lake.tenant_a.patients") || strings.Contains(outOverride, "internal.tenant_a.patients") {
		t.Errorf("expected explicit --target=iceberg to override ?target=doris: code=%d out=%q err=%s", code, outOverride, errOut)
	}

	// Single-dash -non-blocking and -dry-run work cleanly with positional args
	migDir := filepath.Join(tmpDir, "mig")
	if err := os.MkdirAll(migDir, 0o755); err != nil {
		t.Fatalf("mkdir mig: %v", err)
	}
	if err := os.WriteFile(filepath.Join(migDir, "20261115000000_init.sql"), []byte("CREATE TABLE internal.tenant_a.patients (id VARCHAR(64) NOT NULL) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;\n"), 0o644); err != nil {
		t.Fatalf("write mig: %v", err)
	}
	if _, errOut, code := runCLI(ctx, "migrate", "hash", "--dir", migDir); code != 0 {
		t.Fatalf("migrate hash failed: code=%d err=%s", code, errOut)
	}
	outApply, errOut, code := runCLI(ctx, "migrate", "apply", "-non-blocking", "-dry-run", "--dir", migDir)
	if code != 0 || !strings.Contains(outApply, "patients") {
		t.Errorf("expected single-dash -non-blocking -dry-run to succeed: code=%d out=%q err=%s", code, outApply, errOut)
	}

	// migrate apply --dry-run with invalid --url fails rather than silently ignoring --url
	if _, errOut, code = runCLI(ctx, "migrate", "apply", "--dir", migDir, "--url", "postgres://invalid/db", "--dry-run"); code == 0 || !strings.Contains(errOut, "unsupported URL scheme") {
		t.Errorf("expected invalid --url in --dry-run mode to dial & report error, got code=%d err=%s", code, errOut)
	}
}

func TestCheckSchemaParity_AutoPartitionRangeVsList(t *testing.T) {
	dorisSQL := `CREATE TABLE internal.tenant_a.events (
    event_id VARCHAR(64) NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
DUPLICATE KEY(event_id, event_month)
AUTO PARTITION BY RANGE (date_trunc(event_month, 'month')) ()
DISTRIBUTED BY HASH(event_id) BUCKETS 4;`

	dorisSchema, err := doris.ParseSchema(dorisSQL)
	if err != nil {
		t.Fatalf("ParseSchema(doris): %v", err)
	}

	iceMatchSQL := `CREATE TABLE azra_lake.tenant_a.events (
    event_id STRING NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
ENGINE=iceberg
PARTITION BY LIST (event_month) ();`

	iceMatchSchema, err := doris.ParseSchema(iceMatchSQL)
	if err != nil {
		t.Fatalf("ParseSchema(iceMatch): %v", err)
	}
	if m := CheckSchemaParity(dorisSchema, iceMatchSchema); len(m) != 0 {
		t.Errorf("expected AUTO PARTITION BY RANGE (date_trunc(event_month, 'month')) to match Iceberg PARTITION BY LIST (event_month), got: %v", m)
	}

	iceMismatchSQL := `CREATE TABLE azra_lake.tenant_a.events (
    event_id STRING NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
ENGINE=iceberg
PARTITION BY LIST (occurred_at) ();`

	iceMismatchSchema, err := doris.ParseSchema(iceMismatchSQL)
	if err != nil {
		t.Fatalf("ParseSchema(iceMismatch): %v", err)
	}
	m := CheckSchemaParity(dorisSchema, iceMismatchSchema)
	joined := strings.Join(m, "\n")
	if !strings.Contains(joined, "Iceberg partition columns mismatch") ||
		!strings.Contains(joined, "doris=[event_month]") ||
		!strings.Contains(joined, "iceberg=[occurred_at]") {
		t.Errorf("expected mismatch mentioning doris=[event_month] and iceberg=[occurred_at], got: %v", m)
	}

	// Case-insensitive match (unquoted and backticked mixed-case identifiers).
	for _, tc := range []struct {
		name     string
		dorisExp string
		iceExp   string
	}{
		{"unquoted_upper", "date_trunc(EVENT_MONTH, 'month')", "months(event_month)"},
		{"backticked_mixed", "date_trunc(`Event_Month`, 'month')", "months(`EVENT_MONTH`)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds, err := doris.ParseSchema(`CREATE TABLE internal.tenant_a.events (
    event_id VARCHAR(64) NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
DUPLICATE KEY(event_id, event_month)
AUTO PARTITION BY RANGE (` + tc.dorisExp + `) ()
DISTRIBUTED BY HASH(event_id) BUCKETS 4;`)
			if err != nil {
				t.Fatalf("ParseSchema(doris): %v", err)
			}
			is, err := doris.ParseSchema(`CREATE TABLE azra_lake.tenant_a.events (
    event_id STRING NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
ENGINE=iceberg
PARTITION BY LIST (` + tc.iceExp + `) ();`)
			if err != nil {
				t.Fatalf("ParseSchema(ice): %v", err)
			}
			if got := CheckSchemaParity(ds, is); len(got) != 0 {
				t.Errorf("expected case-insensitive parity match, got: %v", got)
			}
		})
	}

	// Case-insensitive different columns must mismatch (no empty-slice false pass).
	dsDiff, err := doris.ParseSchema(`CREATE TABLE internal.tenant_a.events (
    event_id VARCHAR(64) NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
DUPLICATE KEY(event_id, event_month)
AUTO PARTITION BY RANGE (date_trunc(Event_Month, 'month')) ()
DISTRIBUTED BY HASH(event_id) BUCKETS 4;`)
	if err != nil {
		t.Fatalf("ParseSchema(dsDiff): %v", err)
	}
	isDiff, err := doris.ParseSchema(`CREATE TABLE azra_lake.tenant_a.events (
    event_id STRING NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
ENGINE=iceberg
PARTITION BY LIST (months(Occurred_At)) ();`)
	if err != nil {
		t.Fatalf("ParseSchema(isDiff): %v", err)
	}
	diffM := CheckSchemaParity(dsDiff, isDiff)
	diffJoined := strings.Join(diffM, "\n")
	if !strings.Contains(diffJoined, "doris=[event_month]") || !strings.Contains(diffJoined, "iceberg=[occurred_at]") {
		t.Errorf("expected case-insensitive mismatch for Event_Month vs Occurred_At, got: %v", diffM)
	}

	// Unresolved/undeclared column in partition expression must fail parity (no partial-set false pass).
	isUnresolved, err := doris.ParseSchema(`CREATE TABLE azra_lake.tenant_a.events (
    event_id STRING NOT NULL,
    event_month DATE NOT NULL,
    occurred_at DATETIME NOT NULL
)
ENGINE=iceberg
PARTITION BY LIST (months(event_month), day(bogus_col)) ();`)
	if err != nil {
		t.Fatalf("ParseSchema(isUnresolved): %v", err)
	}
	unresM := CheckSchemaParity(dorisSchema, isUnresolved)
	unresJoined := strings.Join(unresM, "\n")
	if !strings.Contains(unresJoined, "unresolved") || !strings.Contains(unresJoined, "bogus_col") {
		t.Errorf("expected unresolved partition column error mentioning bogus_col, got: %v", unresM)
	}
}

func TestCLI_SchemaDrift(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	expFile := filepath.Join(tmpDir, "expected_doris.sql")
	actSame := filepath.Join(tmpDir, "actual_same_doris.sql")
	actDrift := filepath.Join(tmpDir, "actual_drift_doris.sql")

	expSQL := `CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL,
    INDEX idx_a (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "bloom_filter_columns" = "mrn, patient_id",
    "group_commit_interval_ms" = "2000"
);`
	sameSQL := `CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL,
    INDEX idx_b (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "bloom_filter_columns" = "patient_id,mrn",
    "group_commit_interval_ms" = "2000"
);
CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.sql_only (id VARCHAR(64) NOT NULL) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1;`
	driftSQL := `CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL,
    INDEX idx_b (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_SMALL_BUCKETS}
PROPERTIES (
    "group_commit_interval_ms" = "5000"
);`
	for path, body := range map[string]string{expFile: expSQL, actSame: sameSQL, actDrift: driftSQL} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	// Synced => exit 0
	out, errOut, code := runCLI(ctx, "schema", "drift",
		"--expected", "file://"+expFile,
		"--actual", "file://"+actSame,
		"--target", "doris",
		"--ignore-extra-tables",
		"--ignore-columns",
		"--ignore-comments",
		"--ignore-index-names",
		"--normalize-doris-defaults",
	)
	if code != 0 || !strings.Contains(out, "schemas in sync") {
		t.Fatalf("expected exit 0 synced, got code=%d out=%q err=%q", code, out, errOut)
	}

	// Drift => exit 2 (JSON)
	out, errOut, code = runCLI(ctx, "schema", "drift",
		"--expected", "file://"+expFile,
		"--actual", "file://"+actDrift,
		"--target", "doris",
		"--format", "json",
		"--ignore-columns",
		"--ignore-comments",
		"--ignore-index-names",
		"--normalize-doris-defaults",
	)
	if code != 2 || !strings.Contains(out, `"buckets_changed"`) || !strings.Contains(out, `"group_commit_interval_ms"`) {
		t.Fatalf("expected exit 2 with buckets and group_commit drift, got code=%d out=%q err=%q", code, out, errOut)
	}

	// Missing required flags => exit 1
	if _, _, code := runCLI(ctx, "schema", "drift", "--expected", "file://"+expFile); code != 1 {
		t.Fatalf("expected exit 1 for missing --actual, got %d", code)
	}
}
