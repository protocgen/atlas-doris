package doris_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/protocgen/atlas-doris/pkg/doris"
)

func TestParseRealPlatformDorisAndIcebergDDLs(t *testing.T) {
	schemasDir := "/Users/ab/code/azra/platform/schemas/iceberg"
	if _, err := os.Stat(schemasDir); os.IsNotExist(err) {
		t.Skipf("platform schemas directory %s not present", schemasDir)
	}

	t.Run("doris_tenant_profile_ddl.sql (54 Doris tables)", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(schemasDir, "doris_tenant_profile_ddl.sql"))
		if err != nil {
			if os.IsNotExist(err) {
				t.Skipf("legacy file removed in platform/schemas: %v", err)
			}
			t.Fatalf("read doris_tenant_profile_ddl.sql: %v", err)
		}
		schema, err := doris.ParseSchema(string(raw))
		if err != nil {
			t.Fatalf("ParseSchema(doris_tenant_profile_ddl.sql) failed: %v", err)
		}
		if len(schema.Databases) != 1 || schema.Databases[0].CanonicalName() != "internal.tenant_${TENANT_SLUG}" {
			t.Fatalf("expected 1 database internal.tenant_${TENANT_SLUG}, got %+v", schema.Databases)
		}
		if len(schema.Tables) != 54 {
			t.Fatalf("expected 54 tables in doris_tenant_profile_ddl.sql, got %d", len(schema.Tables))
		}

		// Verify static linter passes with zero violations
		if violations := doris.LintSchema(schema); len(violations) > 0 {
			t.Fatalf("unexpected lint violations on doris_tenant_profile_ddl.sql: %v", violations)
		}

		// Verify round-trip FormatSchema -> ParseSchema -> FormatSchema idempotence
		formatted1 := doris.FormatSchema(schema)
		reParsed, err := doris.ParseSchema(formatted1)
		if err != nil {
			t.Fatalf("re-parse formatted doris_tenant_profile_ddl.sql failed: %v", err)
		}
		formatted2 := doris.FormatSchema(reParsed)
		if formatted1 != formatted2 {
			t.Fatalf("FormatSchema is not idempotent on doris_tenant_profile_ddl.sql")
		}

		// Diff(schema, reParsed) must be empty
		diffStmts, err := doris.Diff(schema, reParsed)
		if err != nil {
			t.Fatalf("Diff(schema, reParsed) error: %v", err)
		}
		if len(diffStmts) != 0 {
			t.Fatalf("expected 0 diff statements between parsed and formatted schema, got %d: %v", len(diffStmts), doris.FormatStatements(diffStmts))
		}
	})

	t.Run("iceberg_tenant_profile_ddl.sql (54 Iceberg tables)", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(schemasDir, "iceberg_tenant_profile_ddl.sql"))
		if err != nil {
			if os.IsNotExist(err) {
				t.Skipf("legacy file removed in platform/schemas: %v", err)
			}
			t.Fatalf("read iceberg_tenant_profile_ddl.sql: %v", err)
		}
		schema, err := doris.ParseSchema(string(raw))
		if err != nil {
			t.Fatalf("ParseSchema(iceberg_tenant_profile_ddl.sql) failed: %v", err)
		}
		if len(schema.Databases) != 1 || schema.Databases[0].CanonicalName() != "azra_lake.tenant_${TENANT_SLUG}" {
			t.Fatalf("expected 1 database azra_lake.tenant_${TENANT_SLUG}, got %+v", schema.Databases)
		}
		if len(schema.Tables) != 54 {
			t.Fatalf("expected 54 tables in iceberg_tenant_profile_ddl.sql, got %d", len(schema.Tables))
		}

		partitionedCount := 0
		for _, tbl := range schema.Tables {
			if !tbl.IsIcebergTable() {
				t.Errorf("expected table %s to be recognized as Iceberg table", tbl.CanonicalName())
			}
			if tbl.Partition != nil {
				partitionedCount++
			}
		}
		if partitionedCount != 13 {
			t.Errorf("expected 13 Tier-B partitioned Iceberg tables, got %d", partitionedCount)
		}

		formatted1 := doris.FormatSchema(schema)
		reParsed, err := doris.ParseSchema(formatted1)
		if err != nil {
			t.Fatalf("re-parse formatted iceberg_tenant_profile_ddl.sql failed: %v", err)
		}
		formatted2 := doris.FormatSchema(reParsed)
		if formatted1 != formatted2 {
			t.Fatalf("FormatSchema is not idempotent on iceberg_tenant_profile_ddl.sql")
		}
	})

	t.Run("doris_setup.sql (vault, workload groups, catalogs, terminology, RAG)", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(schemasDir, "doris_setup.sql"))
		if err != nil {
			t.Fatalf("read doris_setup.sql: %v", err)
		}
		schema, err := doris.ParseSchema(string(raw))
		if err != nil {
			t.Fatalf("ParseSchema(doris_setup.sql) failed: %v", err)
		}
		if len(schema.PlatformObjects) < 9 {
			t.Errorf("expected at least 9 platform objects (vault, default vault, 5 workload groups, policy, 2 catalogs), got %d", len(schema.PlatformObjects))
		}
		if len(schema.Tables) < 42 {
			t.Errorf("expected at least 42 tables in doris_setup.sql, got %d", len(schema.Tables))
		}

		// Check loinc_codes has `system` column properly parsed and backtick-formatted
		loinc, ok := schema.TableByName("azra_lake.terminology.loinc_codes")
		if !ok {
			t.Fatalf("missing azra_lake.terminology.loinc_codes")
		}
		if _, ok := loinc.ColumnByName("system"); !ok {
			t.Errorf("expected column 'system' in loinc_codes")
		}
		if !strings.Contains(doris.FormatCreateTable(loinc), "`system` VARCHAR(256)") {
			t.Errorf("expected backtick-quoted `system` in formatted loinc_codes DDL")
		}

		// Check clinical_concept_search has DUPLICATE KEY and ANN index
		rag, ok := schema.TableByName("internal.terminology_rag.clinical_concept_search")
		if !ok {
			t.Fatalf("missing internal.terminology_rag.clinical_concept_search")
		}
		if rag.Key == nil || rag.Key.Kind != doris.KeyDuplicate {
			t.Errorf("expected DUPLICATE KEY on clinical_concept_search, got %+v", rag.Key)
		}
		annIdx, ok := rag.IndexByName("idx_embedding_hnsw")
		if !ok || annIdx.Using != "ANN" {
			t.Errorf("expected ANN index idx_embedding_hnsw on clinical_concept_search, got %+v", annIdx)
		}
	})

	t.Run("vw_patient_summaries.sql (CREATE OR REPLACE VIEW)", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(schemasDir, "vw_patient_summaries.sql"))
		if err != nil {
			if os.IsNotExist(err) {
				t.Skipf("legacy file removed in platform/schemas: %v", err)
			}
			t.Fatalf("read vw_patient_summaries.sql: %v", err)
		}
		schema, err := doris.ParseSchema(string(raw))
		if err != nil {
			t.Fatalf("ParseSchema(vw_patient_summaries.sql) failed: %v", err)
		}
		if len(schema.Views) != 1 {
			t.Fatalf("expected 1 view in vw_patient_summaries.sql, got %d", len(schema.Views))
		}
		if schema.Views[0].CanonicalName() != "internal.tenant_${TENANT_SLUG}.vw_patient_summaries" {
			t.Errorf("unexpected view canonical name: %q", schema.Views[0].CanonicalName())
		}
	})
}

func TestLintRules_AllSevenRules(t *testing.T) {
	baseSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_test.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(32) NOT NULL DEFAULT "",
    age TINYINT,
    score FLOAT,
    publication_generation BIGINT NOT NULL DEFAULT "0",
    INDEX idx_patients_mrn (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation",
    "colocate_with" = "azra_patient_group"
);`

	baseSchema, err := doris.ParseSchema(baseSQL)
	if err != nil {
		t.Fatalf("parse baseSQL: %v", err)
	}

	t.Run("DORIS001_IMMUTABLE_KEY", func(t *testing.T) {
		after := baseSchema.Clone()
		after.Tables[0].Key.Columns = []string{"patient_id", "mrn"}
		violations := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{})
		assertHasRule(t, violations, doris.DORIS001_IMMUTABLE_KEY)

		// Static LintTable rejects FLOAT / DOUBLE key columns
		floatKeyTbl := baseSchema.Tables[0].Clone()
		floatKeyTbl.Key.Columns = []string{"score"}
		assertHasRule(t, doris.LintTable(floatKeyTbl), doris.DORIS001_IMMUTABLE_KEY)
	})

	t.Run("DORIS002_IMMUTABLE_SEQUENCE", func(t *testing.T) {
		after := baseSchema.Clone()
		after.Tables[0].SetProperty("function_column.sequence_col", "age")
		violations := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{})
		assertHasRule(t, violations, doris.DORIS002_IMMUTABLE_SEQUENCE)

		afterMoW := baseSchema.Clone()
		afterMoW.Tables[0].SetProperty("enable_unique_key_merge_on_write", "false")
		assertHasRule(t, doris.LintSchemaEvolution(baseSchema, afterMoW, doris.LintOptions{}), doris.DORIS002_IMMUTABLE_SEQUENCE)
	})

	t.Run("DORIS003_IMMUTABLE_DISTRIBUTION", func(t *testing.T) {
		after := baseSchema.Clone()
		after.Tables[0].Distribution.Columns = []string{"mrn"}
		violations := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{})
		assertHasRule(t, violations, doris.DORIS003_IMMUTABLE_DISTRIBUTION)

		// Online colocate_with assignment, change, and detach are allowed when hash distribution is unchanged.
		withoutColocate := baseSchema.Clone()
		withoutColocate.Tables[0].SetProperty("colocate_with", "")
		assignColocate := withoutColocate.Clone()
		assignColocate.Tables[0].SetProperty("colocate_with", "azra_study_group")
		if v := doris.LintSchemaEvolution(withoutColocate, assignColocate, doris.LintOptions{}); len(v) != 0 {
			t.Fatalf("expected 0 violations assigning colocate_with, got %v", v)
		}

		afterColocate := baseSchema.Clone()
		afterColocate.Tables[0].SetProperty("colocate_with", "other_group")
		if v := doris.LintSchemaEvolution(baseSchema, afterColocate, doris.LintOptions{}); len(v) != 0 {
			t.Fatalf("expected 0 violations changing colocate_with, got %v", v)
		}

		clearColocate := baseSchema.Clone()
		clearColocate.Tables[0].SetProperty("colocate_with", "")
		if v := doris.LintSchemaEvolution(baseSchema, clearColocate, doris.LintOptions{}); len(v) != 0 {
			t.Fatalf("expected 0 violations clearing colocate_with, got %v", v)
		}

		diffStmts, err := doris.Diff(baseSchema, afterColocate)
		if err != nil {
			t.Fatalf("Diff changing colocate_with failed: %v", err)
		}
		if len(diffStmts) != 1 || diffStmts[0].Kind != doris.StmtAlterTableSetProperties {
			t.Fatalf("expected 1 ALTER TABLE SET statement, got %+v", diffStmts)
		}
		diffSQL := doris.FormatStatements(diffStmts)
		wantSQL := `ALTER TABLE internal.tenant_test.patients SET ("colocate_with" = "other_group");`
		if strings.TrimSpace(diffSQL) != wantSQL {
			t.Fatalf("unexpected diff SQL:\ngot:  %s\nwant: %s", strings.TrimSpace(diffSQL), wantSQL)
		}
		baseStmts, err := doris.ParseStatements(doris.FormatSchema(baseSchema))
		if err != nil {
			t.Fatalf("ParseStatements(baseSchema): %v", err)
		}
		parsedDiff, err := doris.ParseStatements(diffSQL)
		if err != nil {
			t.Fatalf("ParseStatements(diffSQL): %v", err)
		}
		replayed, err := doris.ReplayStatements(append(baseStmts, parsedDiff...))
		if err != nil {
			t.Fatalf("ReplayStatements failed: %v", err)
		}
		if got := replayed.Tables[0].ColocateGroup(); got != "other_group" {
			t.Fatalf("expected replayed colocate_with=%q, got %q", "other_group", got)
		}

		// Omitting colocate_with from desired schema when current has a group emits a detach statement.
		omittedColocate := baseSchema.Clone()
		filteredProps := make([]doris.Property, 0, len(omittedColocate.Tables[0].Properties))
		for _, p := range omittedColocate.Tables[0].Properties {
			if p.Key != "colocate_with" {
				filteredProps = append(filteredProps, p)
			}
		}
		omittedColocate.Tables[0].Properties = filteredProps
		detachStmts, err := doris.Diff(baseSchema, omittedColocate)
		if err != nil {
			t.Fatalf("Diff omitting colocate_with failed: %v", err)
		}
		detachSQL := strings.TrimSpace(doris.FormatStatements(detachStmts))
		wantDetachSQL := `ALTER TABLE internal.tenant_test.patients SET ("colocate_with" = "");`
		if detachSQL != wantDetachSQL {
			t.Fatalf("unexpected detach SQL:\ngot:  %s\nwant: %s", detachSQL, wantDetachSQL)
		}
		parsedDetach, err := doris.ParseStatements(detachSQL)
		if err != nil {
			t.Fatalf("ParseStatements(detachSQL): %v", err)
		}
		detachedSchema, err := doris.ReplayStatements(append(baseStmts, parsedDetach...))
		if err != nil {
			t.Fatalf("ReplayStatements detach failed: %v", err)
		}
		if again, err := doris.Diff(detachedSchema, omittedColocate); err != nil || len(again) != 0 {
			t.Fatalf("expected idempotent 0-stmt diff after detach, got stmts=%+v err=%v", again, err)
		}

		// Absent current colocate_with matches explicit empty desired colocate_with (no redundant detach).
		explicitEmpty := omittedColocate.Clone()
		explicitEmpty.Tables[0].SetProperty("colocate_with", "")
		if noop, err := doris.Diff(omittedColocate, explicitEmpty); err != nil || len(noop) != 0 {
			t.Fatalf("expected 0-stmt diff for absent vs empty colocate_with, got stmts=%+v err=%v", noop, err)
		}
	})

	t.Run("DORIS004_NO_COLUMN_DROP", func(t *testing.T) {
		after := baseSchema.Clone()
		// Drop "score" column
		after.Tables[0].Columns = append(after.Tables[0].Columns[:3], after.Tables[0].Columns[4:]...)
		violations := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{AllowDestructive: false})
		assertHasRule(t, violations, doris.DORIS004_NO_COLUMN_DROP)

		// Allowed when AllowDestructive is true
		allowed := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{AllowDestructive: true})
		if len(allowed) != 0 {
			t.Fatalf("expected 0 violations with AllowDestructive=true, got %v", allowed)
		}
	})

	t.Run("DORIS005_NON_NULL_SCALAR_DEFAULT", func(t *testing.T) {
		after := baseSchema.Clone()
		after.Tables[0].Columns = append(after.Tables[0].Columns, &doris.ColumnDef{
			Name:       "status",
			Type:       "VARCHAR(32)",
			Nullable:   false,
			HasDefault: false,
		})
		violations := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{})
		assertHasRule(t, violations, doris.DORIS005_NON_NULL_SCALAR_DEFAULT)

		// Adding NOT NULL ARRAY<VARCHAR(32)> without default or scalar with default is allowed
		afterValid := baseSchema.Clone()
		afterValid.Tables[0].Columns = append(afterValid.Tables[0].Columns, &doris.ColumnDef{
			Name:       "status",
			Type:       "VARCHAR(32)",
			Nullable:   false,
			HasDefault: true,
			Default:    "ACTIVE",
		})
		if v := doris.LintSchemaEvolution(baseSchema, afterValid, doris.LintOptions{}); len(v) != 0 {
			t.Fatalf("expected 0 violations when DEFAULT is provided, got %v", v)
		}

		// Explicit empty-string DEFAULT "" is valid on string scalar types.
		for _, tc := range []struct {
			name string
			typ  string
		}{
			{name: "varchar_empty_default", typ: "VARCHAR(128)"},
			{name: "char_empty_default", typ: "CHAR(8)"},
			{name: "string_empty_default", typ: "STRING"},
			{name: "text_empty_default", typ: "TEXT"},
		} {
			afterEmptyStr := baseSchema.Clone()
			afterEmptyStr.Tables[0].Columns = append(afterEmptyStr.Tables[0].Columns, &doris.ColumnDef{
				Name:       tc.name,
				Type:       tc.typ,
				Nullable:   false,
				HasDefault: true,
				Default:    "",
			})
			if v := doris.LintSchemaEvolution(baseSchema, afterEmptyStr, doris.LintOptions{}); len(v) != 0 {
				t.Fatalf("expected 0 violations for %s NOT NULL DEFAULT \"\", got %v", tc.typ, v)
			}
		}

		// Empty-string DEFAULT "" on non-string scalar type still triggers DORIS005.
		afterBadInt := baseSchema.Clone()
		afterBadInt.Tables[0].Columns = append(afterBadInt.Tables[0].Columns, &doris.ColumnDef{
			Name:       "bad_int",
			Type:       "INT",
			Nullable:   false,
			HasDefault: true,
			Default:    "",
		})
		assertHasRule(t, doris.LintSchemaEvolution(baseSchema, afterBadInt, doris.LintOptions{}), doris.DORIS005_NON_NULL_SCALAR_DEFAULT)

		// Missing DEFAULT on VARCHAR(128) NOT NULL still triggers DORIS005.
		afterMissingVarchar := baseSchema.Clone()
		afterMissingVarchar.Tables[0].Columns = append(afterMissingVarchar.Tables[0].Columns, &doris.ColumnDef{
			Name:       "missing_def",
			Type:       "VARCHAR(128)",
			Nullable:   false,
			HasDefault: false,
		})
		assertHasRule(t, doris.LintSchemaEvolution(baseSchema, afterMissingVarchar, doris.LintOptions{}), doris.DORIS005_NON_NULL_SCALAR_DEFAULT)
	})

	t.Run("DORIS006_SAFE_TYPE_EVOLUTION", func(t *testing.T) {
		// Narrowing VARCHAR(32) -> VARCHAR(16) is rejected
		afterNarrow := baseSchema.Clone()
		afterNarrow.Tables[0].Columns[1].Type = "VARCHAR(16)"
		violations := doris.LintSchemaEvolution(baseSchema, afterNarrow, doris.LintOptions{})
		assertHasRule(t, violations, doris.DORIS006_SAFE_TYPE_EVOLUTION)

		// Widening VARCHAR(32)->VARCHAR(64), TINYINT->LARGEINT, FLOAT->DOUBLE is allowed
		afterWide := baseSchema.Clone()
		afterWide.Tables[0].Columns[1].Type = "VARCHAR(64)"
		afterWide.Tables[0].Columns[2].Type = "LARGEINT"
		afterWide.Tables[0].Columns[3].Type = "DOUBLE"
		if v := doris.LintSchemaEvolution(baseSchema, afterWide, doris.LintOptions{}); len(v) != 0 {
			t.Fatalf("expected 0 violations on safe widening, got %v", v)
		}

		// DECIMAL / DECIMALV3 precision widening with identical scale is safe; scale change or precision narrowing is rejected
		if !doris.IsSafeTypeEvolution("DECIMAL(10, 2)", "DECIMAL(18, 2)") {
			t.Errorf("expected DECIMAL(10, 2) -> DECIMAL(18, 2) to be safe")
		}
		if !doris.IsSafeTypeEvolution("DECIMALV3(12, 4)", "DECIMALV3(18, 4)") {
			t.Errorf("expected DECIMALV3(12, 4) -> DECIMALV3(18, 4) to be safe")
		}
		if doris.IsSafeTypeEvolution("DECIMALV3(18, 4)", "DECIMALV3(12, 4)") {
			t.Errorf("expected DECIMALV3(18, 4) -> DECIMALV3(12, 4) narrowing to be rejected")
		}
		if doris.IsSafeTypeEvolution("DECIMALV3(12, 2)", "DECIMALV3(18, 4)") {
			t.Errorf("expected DECIMALV3(12, 2) -> DECIMALV3(18, 4) scale change to be rejected")
		}
		if !doris.IsSafeTypeEvolution("BIGINT", "LARGEINT") {
			t.Errorf("expected BIGINT -> LARGEINT to be safe")
		}

		// ANN index invariants on LintTable
		badANN := &doris.TableDef{
			Name: "bad_ann",
			Key:  &doris.KeyClause{Kind: doris.KeyUnique, Columns: []string{"id"}},
			Columns: []*doris.ColumnDef{
				{Name: "id", Type: "VARCHAR(64)", Nullable: false},
				{Name: "embedding", Type: "ARRAY<DOUBLE>", Nullable: true},
			},
			Indexes: []*doris.IndexDef{
				{
					Name:    "idx_emb",
					Columns: []string{"embedding"},
					Using:   "ANN",
					Properties: []doris.Property{
						{Key: "index_type", Value: "flat"},
						{Key: "dim", Value: "0"},
					},
				},
			},
		}
		assertHasRule(t, doris.LintTable(badANN), doris.DORIS006_SAFE_TYPE_EVOLUTION)

		// Valid ANN index on UNIQUE KEY table with merge-on-write enabled and IVF / HNSW
		goodUniqueMoWANN := &doris.TableDef{
			Name: "good_unique_mow_ann",
			Key:  &doris.KeyClause{Kind: doris.KeyUnique, Columns: []string{"id"}},
			Columns: []*doris.ColumnDef{
				{Name: "id", Type: "VARCHAR(64)", Nullable: false},
				{Name: "embedding", Type: "ARRAY<FLOAT>", Nullable: false},
			},
			Properties: []doris.Property{
				{Key: "enable_unique_key_merge_on_write", Value: "true"},
			},
			Indexes: []*doris.IndexDef{
				{
					Name:    "idx_emb_ivf",
					Columns: []string{"embedding"},
					Using:   "ANN",
					Properties: []doris.Property{
						{Key: "index_type", Value: "ivf"},
						{Key: "metric_type", Value: "inner_product"},
						{Key: "dim", Value: "768"},
					},
				},
			},
		}
		if v := doris.LintTable(goodUniqueMoWANN); len(v) != 0 {
			t.Fatalf("expected 0 violations on UNIQUE KEY MoW table with valid IVF ANN index, got %v", v)
		}

		// Missing metric_type is rejected
		missingMetricANN := goodUniqueMoWANN.Clone()
		missingMetricANN.Indexes[0].Properties = []doris.Property{
			{Key: "index_type", Value: "hnsw"},
			{Key: "dim", Value: "768"},
		}
		assertHasRule(t, doris.LintTable(missingMetricANN), doris.DORIS006_SAFE_TYPE_EVOLUTION)
	})

	t.Run("DORIS007_FORBIDDEN_TYPE", func(t *testing.T) {
		for _, forbidden := range []string{"JSON", "JSONB", "VARIANT", "ARRAY<JSON>", "ARRAY<JSONB>", "ARRAY<VARIANT>"} {
			after := baseSchema.Clone()
			after.Tables[0].Columns = append(after.Tables[0].Columns, &doris.ColumnDef{
				Name:     "raw_payload",
				Type:     forbidden,
				Nullable: true,
			})
			violations := doris.LintSchemaEvolution(baseSchema, after, doris.LintOptions{})
			assertHasRule(t, violations, doris.DORIS007_FORBIDDEN_TYPE)
		}
	})
}

func TestDiffAndReplay_EndToEnd(t *testing.T) {
	beforeSQL := `
CREATE DATABASE IF NOT EXISTS internal.tenant_duke;

CREATE TABLE IF NOT EXISTS internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(32) NOT NULL DEFAULT "",
    age SMALLINT,
    publication_generation BIGINT NOT NULL DEFAULT "0",
    INDEX idx_patients_mrn (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation",
    "group_commit_interval_ms" = "200"
);`

	afterSQL := `
CREATE DATABASE IF NOT EXISTS internal.tenant_duke;

CREATE TABLE IF NOT EXISTS internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    age INT,
    publication_generation BIGINT NOT NULL DEFAULT "0",
    status VARCHAR(32) NOT NULL DEFAULT "ACTIVE",
    INDEX idx_patients_status (status) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation",
    "group_commit_interval_ms" = "500",
    "file_cache_ttl_seconds" = "604800"
);`

	s1, err := doris.ParseSchema(beforeSQL)
	if err != nil {
		t.Fatalf("ParseSchema(beforeSQL): %v", err)
	}
	s2, err := doris.ParseSchema(afterSQL)
	if err != nil {
		t.Fatalf("ParseSchema(afterSQL): %v", err)
	}

	diffStmts, err := doris.Diff(s1, s2)
	if err != nil {
		t.Fatalf("Diff(s1, s2) failed: %v", err)
	}

	diffText := doris.FormatStatements(diffStmts)
	expectedSubstrings := []string{
		`ALTER TABLE internal.tenant_duke.patients ADD COLUMN status VARCHAR(32) NOT NULL DEFAULT "ACTIVE";`,
		`ALTER TABLE internal.tenant_duke.patients MODIFY COLUMN mrn VARCHAR(64) NOT NULL DEFAULT "";`,
		`ALTER TABLE internal.tenant_duke.patients MODIFY COLUMN age INT;`,
		`ALTER TABLE internal.tenant_duke.patients DROP INDEX idx_patients_mrn;`,
		`ALTER TABLE internal.tenant_duke.patients ADD INDEX idx_patients_status (status) USING INVERTED;`,
		`BUILD INDEX idx_patients_status ON internal.tenant_duke.patients;`,
		`ALTER TABLE internal.tenant_duke.patients SET ("group_commit_interval_ms" = "500");`,
		`ALTER TABLE internal.tenant_duke.patients SET ("file_cache_ttl_seconds" = "604800");`,
	}
	for _, want := range expectedSubstrings {
		if !strings.Contains(diffText, want) {
			t.Errorf("diff SQL missing expected statement %q\nGot:\n%s", want, diffText)
		}
	}

	// Replay initial + diff statements and verify it matches s2
	initialStmts, err := doris.ParseStatements(beforeSQL)
	if err != nil {
		t.Fatalf("ParseStatements(beforeSQL): %v", err)
	}
	replayed, err := doris.ReplayStatements(append(initialStmts, diffStmts...))
	if err != nil {
		t.Fatalf("ReplayStatements failed: %v", err)
	}
	if doris.FormatSchema(replayed) != doris.FormatSchema(s2) {
		t.Fatalf("replayed schema mismatch:\nwant:\n%s\ngot:\n%s", doris.FormatSchema(s2), doris.FormatSchema(replayed))
	}

	// Verify Iceberg ALTER TABLE ADD COLUMN strips NOT NULL and DEFAULT
	iceBefore, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("parse iceBefore: %v", err)
	}
	iceAfter, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT "ACTIVE"
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("parse iceAfter: %v", err)
	}
	iceStmts, err := doris.Diff(iceBefore, iceAfter)
	if err != nil {
		t.Fatalf("Diff(iceBefore, iceAfter) failed: %v", err)
	}
	iceDiffSQL := doris.FormatStatements(iceStmts)
	if !strings.Contains(iceDiffSQL, "ALTER TABLE azra_lake.tenant_duke.patients ADD COLUMN status VARCHAR(32);") {
		t.Errorf("expected Iceberg ADD COLUMN without NOT NULL or DEFAULT, got:\n%s", iceDiffSQL)
	}
	iceInitStmts, err := doris.ParseStatements(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("ParseStatements(iceBefore): %v", err)
	}
	iceReplayed, err := doris.ReplayStatements(append(iceInitStmts, iceStmts...))
	if err != nil {
		t.Fatalf("ReplayStatements(ice): %v", err)
	}
	iceFollowUp, err := doris.Diff(iceReplayed, iceAfter)
	if err != nil {
		t.Fatalf("Diff(iceReplayed, iceAfter): %v", err)
	}
	if len(iceFollowUp) != 0 {
		t.Fatalf("expected 0 follow-up statements after Iceberg ADD COLUMN, got:\n%s", doris.FormatStatements(iceFollowUp))
	}
}

func assertHasRule(t *testing.T, violations []doris.Violation, want doris.LintRule) {
	t.Helper()
	for _, v := range violations {
		if v.Rule == want {
			return
		}
	}
	t.Fatalf("expected lint violation rule %s, got %v", want, violations)
}

func TestCanonicalMatching_TwoPartSQL_HCL_LiveInspect(t *testing.T) {
	twoPartSQL := `
CREATE DATABASE IF NOT EXISTS terminology;

CREATE TABLE IF NOT EXISTS terminology.concepts (
    concept_id VARCHAR(64) NOT NULL,
    code VARCHAR(64) NOT NULL DEFAULT "",
    display VARCHAR(256)
)
UNIQUE KEY(concept_id)
DISTRIBUTED BY HASH(concept_id) BUCKETS 8
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "replication_num" = "1"
);

CREATE OR REPLACE VIEW terminology.vw_concepts AS
SELECT concept_id, code, display FROM terminology.concepts;
`

	hclText := `
schema "terminology" {
  catalog = "internal"
}

table "concepts" {
  schema = schema.terminology
  column "concept_id" {
    type = varchar(64)
    null = false
  }
  column "code" {
    type = varchar(64)
    null = false
    default = ""
  }
  column "display" {
    type = varchar(256)
    null = true
  }
  unique_key {
    columns = [column.concept_id]
    merge_on_write = true
  }
  distributed_by_hash {
    columns = [column.concept_id]
    buckets = 8
  }
  properties = {
    enable_unique_key_merge_on_write = "true"
    replication_num = "1"
  }
}

view "vw_concepts" {
  schema = schema.terminology
  or_replace = true
  as = "SELECT concept_id, code, display FROM terminology.concepts"
}
`

	sqlSchema, err := doris.ParseSchema(twoPartSQL)
	if err != nil {
		t.Fatalf("ParseSchema(twoPartSQL): %v", err)
	}
	hclSchema, err := doris.ParseHCL(hclText)
	if err != nil {
		t.Fatalf("ParseHCL(hclText): %v", err)
	}

	// Verify TableByName, DatabaseByName, ViewByName work with both 2-part and 3-part names on both schemas
	for _, s := range []*doris.Schema{sqlSchema, hclSchema} {
		if _, ok := s.DatabaseByName("terminology"); !ok {
			t.Errorf("DatabaseByName(terminology) failed")
		}
		if _, ok := s.DatabaseByName("internal.terminology"); !ok {
			t.Errorf("DatabaseByName(internal.terminology) failed")
		}
		if _, ok := s.TableByName("terminology.concepts"); !ok {
			t.Errorf("TableByName(terminology.concepts) failed")
		}
		if _, ok := s.TableByName("internal.terminology.concepts"); !ok {
			t.Errorf("TableByName(internal.terminology.concepts) failed")
		}
		if _, ok := s.ViewByName("terminology.vw_concepts"); !ok {
			t.Errorf("ViewByName(terminology.vw_concepts) failed")
		}
		if _, ok := s.ViewByName("internal.terminology.vw_concepts"); !ok {
			t.Errorf("ViewByName(internal.terminology.vw_concepts) failed")
		}
	}

	// Diff between 2-part SQL and 3-part internal HCL in both directions must be 0 statements
	stmts1, err := doris.Diff(sqlSchema, hclSchema)
	if err != nil || len(stmts1) != 0 {
		t.Fatalf("Diff(sqlSchema, hclSchema) = (%v, %v), want 0 stmts", doris.FormatStatements(stmts1), err)
	}
	stmts2, err := doris.Diff(hclSchema, sqlSchema)
	if err != nil || len(stmts2) != 0 {
		t.Fatalf("Diff(hclSchema, sqlSchema) = (%v, %v), want 0 stmts", doris.FormatStatements(stmts2), err)
	}

	// FormatDatabaseHCL and FormatTableHCL on 2-part SQL must match FormatDatabaseHCL and FormatTableHCL on 3-part HCL
	if doris.FormatDatabaseHCL(sqlSchema.Databases[0]) != doris.FormatDatabaseHCL(hclSchema.Databases[0]) {
		t.Fatalf("FormatDatabaseHCL mismatch:\n--- sqlSchema ---\n%s\n--- hclSchema ---\n%s",
			doris.FormatDatabaseHCL(sqlSchema.Databases[0]), doris.FormatDatabaseHCL(hclSchema.Databases[0]))
	}
	if doris.FormatTableHCL(sqlSchema.Tables[0]) != doris.FormatTableHCL(hclSchema.Tables[0]) {
		t.Fatalf("FormatTableHCL mismatch:\n--- sqlSchema ---\n%s\n--- hclSchema ---\n%s",
			doris.FormatTableHCL(sqlSchema.Tables[0]), doris.FormatTableHCL(hclSchema.Tables[0]))
	}

	// Schema.Merge deduplicates 2-part SQL and 3-part HCL
	merged := doris.NewSchema()
	merged.Merge(sqlSchema)
	merged.Merge(hclSchema)
	if len(merged.Databases) != 1 || len(merged.Tables) != 1 || len(merged.Views) != 1 {
		t.Fatalf("expected 1 db, 1 table, 1 view after Merge, got dbs=%d tables=%d views=%d", len(merged.Databases), len(merged.Tables), len(merged.Views))
	}
}

func TestDiffTable_AddColumnFirstAndAfterOrder(t *testing.T) {
	beforeSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    legacy_col VARCHAR(16),
    created_at DATETIMEV2(6) NOT NULL DEFAULT "1970-01-01 00:00:00"
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`

	afterSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_duke.patients (
    tenant_id VARCHAR(64) NOT NULL DEFAULT "default_tenant",
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "unassigned",
    status VARCHAR(32) NOT NULL DEFAULT "ACTIVE",
    created_at DATETIMEV2(6) NOT NULL DEFAULT "1970-01-01 00:00:00",
    updated_at DATETIMEV2(6) NOT NULL DEFAULT "1970-01-01 00:00:00"
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`

	sBefore, err := doris.ParseSchema(beforeSQL)
	if err != nil {
		t.Fatalf("ParseSchema(beforeSQL): %v", err)
	}
	sAfter, err := doris.ParseSchema(afterSQL)
	if err != nil {
		t.Fatalf("ParseSchema(afterSQL): %v", err)
	}

	diffStmts, err := doris.DiffWithOptions(sBefore, sAfter, doris.DiffOptions{
		LintOptions: doris.LintOptions{AllowDestructive: true},
	})
	if err != nil {
		t.Fatalf("DiffWithOptions: %v", err)
	}
	diffText := doris.FormatStatements(diffStmts)
	for _, want := range []string{
		`ALTER TABLE internal.tenant_duke.patients DROP COLUMN legacy_col;`,
		`ALTER TABLE internal.tenant_duke.patients ADD COLUMN tenant_id VARCHAR(64) NOT NULL DEFAULT "default_tenant" FIRST;`,
		`ALTER TABLE internal.tenant_duke.patients ADD COLUMN mrn VARCHAR(64) NOT NULL DEFAULT "unassigned" AFTER patient_id;`,
		`ALTER TABLE internal.tenant_duke.patients ADD COLUMN status VARCHAR(32) NOT NULL DEFAULT "ACTIVE" AFTER mrn;`,
		`ALTER TABLE internal.tenant_duke.patients ADD COLUMN updated_at DATETIMEV2(6) NOT NULL DEFAULT "1970-01-01 00:00:00";`,
	} {
		if !strings.Contains(diffText, want) {
			t.Errorf("diff SQL missing %q\nGot:\n%s", want, diffText)
		}
	}

	initStmts, err := doris.ParseStatements(beforeSQL)
	if err != nil {
		t.Fatalf("ParseStatements(beforeSQL): %v", err)
	}
	replayed, err := doris.ReplayStatements(append(initStmts, diffStmts...))
	if err != nil {
		t.Fatalf("ReplayStatements: %v", err)
	}
	if doris.FormatSchema(replayed) != doris.FormatSchema(sAfter) {
		t.Fatalf("replayed schema does not match desired column order:\nwant:\n%s\ngot:\n%s", doris.FormatSchema(sAfter), doris.FormatSchema(replayed))
	}
}

func TestLiveDorisShowCreateTable_NormalizationAndDiff(t *testing.T) {
	liveShowCreateTable := "CREATE TABLE `patients` (\n" +
		"  `patient_id` varchar(64) NOT NULL,\n" +
		"  `active` tinyint(1) NOT NULL DEFAULT \"1\",\n" +
		"  `age` tinyint(4) NULL,\n" +
		"  `visit_count` int(11) NOT NULL DEFAULT \"0\",\n" +
		"  `total_events` bigint(20) NOT NULL DEFAULT \"0\",\n" +
		"  `huge_id` largeint(40) NULL,\n" +
		"  `score` double precision NULL,\n" +
		"  `code` character varying(32) NOT NULL DEFAULT \"\"\n" +
		") ENGINE=OLAP\n" +
		"UNIQUE KEY(`patient_id`)\n" +
		"DISTRIBUTED BY HASH(`patient_id`) BUCKETS 8\n" +
		"PROPERTIES (\n" +
		"\"replication_allocation\" = \"tag.location.default: 1\",\n" +
		"\"enable_unique_key_merge_on_write\" = \"true\"\n" +
		");"

	liveSchema, err := doris.ParseSchema(liveShowCreateTable)
	if err != nil {
		t.Fatalf("ParseSchema(liveShowCreateTable): %v", err)
	}
	liveSchema.Tables[0].Catalog = "internal"
	liveSchema.Tables[0].Database = "tenant_duke"
	liveSchema.Tables[0].FullName = liveSchema.Tables[0].CanonicalName()

	canonicalSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT "1",
    age TINYINT,
    visit_count INT NOT NULL DEFAULT "0",
    total_events BIGINT NOT NULL DEFAULT "0",
    huge_id LARGEINT,
    score DOUBLE,
    code VARCHAR(32) NOT NULL DEFAULT ""
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 8
PROPERTIES (
    "replication_num" = "1",
    "enable_unique_key_merge_on_write" = "true"
);`
	desiredSchema, err := doris.ParseSchema(canonicalSQL)
	if err != nil {
		t.Fatalf("ParseSchema(canonicalSQL): %v", err)
	}

	stmts, err := doris.Diff(liveSchema, desiredSchema)
	if err != nil {
		t.Fatalf("Diff(liveSchema, desiredSchema): %v", err)
	}
	if len(stmts) != 0 {
		t.Fatalf("expected 0 diff statements between live SHOW CREATE TABLE and canonical schema, got:\n%s", doris.FormatStatements(stmts))
	}

	// Changing replication_num from 1 to 3 must still produce an ALTER TABLE SET statement
	desiredRep3 := desiredSchema.Clone()
	desiredRep3.Tables[0].SetProperty("replication_num", "3")
	stmtsRep3, err := doris.Diff(liveSchema, desiredRep3)
	if err != nil || len(stmtsRep3) != 1 {
		t.Fatalf("expected 1 ALTER TABLE SET statement when changing replication_num to 3, got %d (err=%v)", len(stmtsRep3), err)
	}
}

func TestNormalizeType_StructFieldCaseAndMultiWordTypes(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{
			raw:  "struct<patientId:varchar(64), visitCount:int(11), isActive:tinyint(1)>",
			want: "STRUCT<patientId:VARCHAR(64), visitCount:INT, isActive:BOOLEAN>",
		},
		{
			raw:  "STRUCT<`streetName` varchar(128), `zipCode` integer, nested:struct<innerField:decimalv3(12,4)>>",
			want: "STRUCT<streetName:VARCHAR(128), zipCode:INT, nested:STRUCT<innerField:DECIMALV3(12, 4)>>",
		},
		{
			raw:  "array<struct<conceptCode:varchar(64), weight:double precision>>",
			want: "ARRAY<STRUCT<conceptCode:VARCHAR(64), weight:DOUBLE>>",
		},
		{
			raw:  "map<varchar(64), struct<itemCount:bigint(20), smallVal:smallint(6)>>",
			want: "MAP<VARCHAR(64), STRUCT<itemCount:BIGINT, smallVal:SMALLINT>>",
		},
		{
			raw:  "bool",
			want: "BOOLEAN",
		},
	}
	for _, tc := range cases {
		if got := doris.NormalizeType(tc.raw); got != tc.want {
			t.Errorf("NormalizeType(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	// Verify HCL round-trip preserves camelCase struct field names
	structSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_duke.complex_events (
    event_id VARCHAR(64) NOT NULL,
    patient_meta STRUCT<patientId:VARCHAR(64), visitCount:INT, isActive:BOOLEAN>,
    items ARRAY<STRUCT<itemCode:VARCHAR(32), score:DOUBLE>>,
    lookup MAP<VARCHAR(32), STRUCT<tagLabel:VARCHAR(64)>>
)
UNIQUE KEY(event_id)
DISTRIBUTED BY HASH(event_id) BUCKETS 4;`

	s1, err := doris.ParseSchema(structSQL)
	if err != nil {
		t.Fatalf("ParseSchema(structSQL): %v", err)
	}
	hcl1 := doris.FormatHCL(s1)
	if !strings.Contains(hcl1, "struct<patientId:varchar(64), visitCount:int, isActive:boolean>") {
		t.Fatalf("FormatHCL did not preserve struct field casing:\n%s", hcl1)
	}
	s2, err := doris.ParseHCL(hcl1)
	if err != nil {
		t.Fatalf("ParseHCL(hcl1): %v", err)
	}
	if doris.FormatSchema(s1) != doris.FormatSchema(s2) {
		t.Fatalf("FormatSchema mismatch after struct HCL round-trip:\nwant:\n%s\ngot:\n%s", doris.FormatSchema(s1), doris.FormatSchema(s2))
	}
}

func FuzzParseAndRoundTripSchema(f *testing.F) {
	seeds := []string{
		`CREATE DATABASE IF NOT EXISTS internal.tenant_fuzz;
CREATE TABLE IF NOT EXISTS internal.tenant_fuzz.patients (
    patient_id VARCHAR(64) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT "true",
    tags ARRAY<VARCHAR(32)> NOT NULL DEFAULT [],
    meta STRUCT<firstName:VARCHAR(64), visitCount:INT>,
    INDEX idx_patients_id (patient_id) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true"
);`,
		`schema "tenant_fuzz" {
  catalog = "internal"
}
table "events" {
  schema = schema.tenant_fuzz
  column "id" {
    type = varchar(64)
    null = false
  }
  column "payload" {
    type = text
    null = true
  }
  duplicate_key {
    columns = [column.id]
  }
  distributed_by_hash {
    columns = [column.id]
    buckets = 8
  }
}`,
	}
	for _, seed := range seeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		s, err := doris.ParseSchema(input)
		if err != nil || s == nil {
			return
		}
		sql1 := doris.FormatSchema(s)
		if sql1 == "" {
			return
		}
		s2, err := doris.ParseSchema(sql1)
		if err != nil {
			t.Fatalf("re-parse formatted SQL failed:\n%s\nerr: %v", sql1, err)
		}
		sql2 := doris.FormatSchema(s2)
		if sql1 != sql2 {
			t.Fatalf("FormatSchema not idempotent:\n--- 1 ---\n%s\n--- 2 ---\n%s", sql1, sql2)
		}
	})
}

func TestParserAndAST_ErrorAndEdgeBranches(t *testing.T) {
	// Exercise parser error branches
	badSQLs := []string{
		"SELECT 1;",
		"CREATE TABLE;",
		"CREATE TABLE t ();",
		"CREATE TABLE t (id );",
		"CREATE TABLE t (id VARCHAR(64) UNKNOWN_MODIFIER);",
		"CREATE TABLE t (id VARCHAR(64), INDEX () USING INVERTED);",
		"CREATE TABLE t (id VARCHAR(64), INDEX idx1 () USING INVERTED);",
		"CREATE TABLE t (id VARCHAR(64)) UNIQUE KEY();",
		"CREATE TABLE t (id VARCHAR(64)) DISTRIBUTED BY INVALID;",
		"CREATE TABLE t (id VARCHAR(64)) UNEXPECTED_TAIL;",
		"CREATE VIEW v SELECT 1;",
		"ALTER TABLE t UNKNOWN_ACTION;",
		"ALTER TABLE t DROP COLUMN;",
		"ALTER TABLE t DROP INDEX;",
		"ALTER TABLE t SET bad;",
		"BUILD INDEX idx1 t;",
		"DROP TABLE;",
		"CREATE TABLE t (id VARCHAR(64) COMMENT 'unterminated);",
		"CREATE TABLE t (id VARCHAR(64) /* unclosed comment );",
		"CREATE TABLE t (id VARCHAR(64)); )",
	}
	for _, bad := range badSQLs {
		if _, err := doris.ParseSchema(bad); err == nil {
			t.Errorf("expected error for ParseSchema(%q)", bad)
		}
	}

	// Exercise ApplyStatement error branches
	s := doris.NewSchema()
	for _, badStmt := range []doris.Statement{
		{Kind: doris.StmtCreateDatabase},
		{Kind: doris.StmtCreateTable},
		{Kind: doris.StmtDropTable, TargetTable: "missing_tbl"},
		{Kind: doris.StmtAlterTableAddColumn, TargetTable: "missing_tbl"},
		{Kind: doris.StmtAlterTableDropColumn, TargetTable: "missing_tbl"},
		{Kind: doris.StmtAlterTableModifyColumn, TargetTable: "missing_tbl"},
		{Kind: doris.StmtAlterTableAddIndex, TargetTable: "missing_tbl"},
		{Kind: doris.StmtAlterTableDropIndex, TargetTable: "missing_tbl"},
		{Kind: doris.StmtBuildIndex, TargetTable: "missing_tbl"},
		{Kind: doris.StmtAlterTableSetProperties, TargetTable: "missing_tbl"},
		{Kind: doris.StmtCreateOrReplaceView},
		{Kind: doris.StmtPlatformObject},
		{Kind: doris.StatementKind("UNKNOWN")},
	} {
		if err := doris.ApplyStatement(s, badStmt); err == nil {
			t.Errorf("expected error from ApplyStatement(%+v)", badStmt)
		}
	}
	if err := doris.ApplyStatement(nil, doris.Statement{}); err == nil {
		t.Errorf("expected error from ApplyStatement(nil, ...)")
	}

	// Exercise nil AST receivers
	var (
		nilTbl  *doris.TableDef
		nilDB   *doris.DatabaseDef
		nilView *doris.ViewDef
		nilPlat *doris.PlatformObject
		nilCol  *doris.ColumnDef
		nilIdx  *doris.IndexDef
		nilKey  *doris.KeyClause
		nilPart *doris.PartitionClause
		nilDist *doris.DistributionClause
	)
	if nilTbl.CanonicalName() != "" || nilTbl.LookupKey() != "" || nilTbl.IsIcebergTable() || nilTbl.Clone() != nil {
		t.Errorf("unexpected non-zero values on nil TableDef")
	}
	if _, ok := nilTbl.ColumnByName("x"); ok {
		t.Errorf("expected false on nilTbl.ColumnByName")
	}
	if _, ok := nilTbl.IndexByName("x"); ok {
		t.Errorf("expected false on nilTbl.IndexByName")
	}
	if _, ok := nilTbl.GetProperty("x"); ok {
		t.Errorf("expected false on nilTbl.GetProperty")
	}
	if nilDB.CanonicalName() != "" || nilDB.LookupKey() != "" || nilDB.Clone() != nil {
		t.Errorf("unexpected non-zero values on nil DatabaseDef")
	}
	if nilView.CanonicalName() != "" || nilView.LookupKey() != "" || nilView.Clone() != nil {
		t.Errorf("unexpected non-zero values on nil ViewDef")
	}
	if nilPlat.Clone() != nil || nilCol.Clone() != nil || nilIdx.Clone() != nil || nilKey.Clone() != nil || nilPart.Clone() != nil || nilDist.Clone() != nil {
		t.Errorf("expected nil from Clone() on nil AST pointers")
	}
	if doris.FormatColumnDef(nil) != "" || doris.FormatIndexDefInline(nil) != "" || doris.FormatCreateDatabase(nil) != "" ||
		doris.FormatCreateTable(nil) != "" || doris.FormatView(nil) != "" || doris.FormatPlatformObject(nil) != "" ||
		doris.FormatStatements(nil) != "" {
		t.Errorf("expected empty string from Format* on nil/empty inputs")
	}
}

func TestCriticalReviews_IcebergV2_TypeAliases_ComplexEvolution_Rollups_TwoPartDiff(t *testing.T) {
	// [CRITICAL-1]: Iceberg v2 ADD COLUMN where desired has NOT NULL without DEFAULT must pass LintSchemaEvolution
	iceBefore, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_duke.encounters (
    encounter_id VARCHAR(64) NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("ParseSchema(iceBefore): %v", err)
	}
	iceAfter, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS azra_lake.tenant_duke.encounters (
    encounter_id VARCHAR(64) NOT NULL,
    visit_type VARCHAR(32) NOT NULL
)
PROPERTIES (
    "compression_codec" = "zstd"
);`)
	if err != nil {
		t.Fatalf("ParseSchema(iceAfter): %v", err)
	}
	iceStmts, err := doris.Diff(iceBefore, iceAfter)
	if err != nil {
		t.Fatalf("Diff(iceBefore, iceAfter) with NOT NULL no-default column failed: %v", err)
	}
	if len(iceStmts) != 1 || iceStmts[0].SQL() != "ALTER TABLE azra_lake.tenant_duke.encounters ADD COLUMN visit_type VARCHAR(32);" {
		t.Fatalf("unexpected Iceberg v2 ADD COLUMN diff: %v", doris.FormatStatements(iceStmts))
	}
	iceInit, _ := doris.ParseStatements(doris.FormatSchema(iceBefore))
	iceReplayed, err := doris.ReplayStatements(append(iceInit, iceStmts...))
	if err != nil {
		t.Fatalf("ReplayStatements(ice): %v", err)
	}
	iceFollowUp, err := doris.Diff(iceReplayed, iceAfter)
	if err != nil || len(iceFollowUp) != 0 {
		t.Fatalf("expected 0 follow-up statements on Iceberg v2, got %v (err=%v)", doris.FormatStatements(iceFollowUp), err)
	}

	// [CRITICAL-2]: Doris 4.x SHOW CREATE TABLE type aliases (DATE vs DATEV2, DATETIME(6) vs DATETIMEV2(6), DECIMAL vs DECIMALV3)
	// and complex type evolution (ARRAY, MAP, STRUCT)
	liveAliasSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_duke.claims (
    claim_id VARCHAR(64) NOT NULL,
    service_date DATE NOT NULL,
    admitted_at DATETIME NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    billed_amount DECIMAL(18, 4) NOT NULL DEFAULT "0.0000"
)
UNIQUE KEY(claim_id)
DISTRIBUTED BY HASH(claim_id) BUCKETS 4;`

	canonicalAliasSQL := `
CREATE TABLE IF NOT EXISTS internal.tenant_duke.claims (
    claim_id VARCHAR(64) NOT NULL,
    service_date DATEV2 NOT NULL,
    admitted_at DATETIMEV2(0) NOT NULL,
    updated_at DATETIMEV2(6) NOT NULL,
    billed_amount DECIMALV3(18, 4) NOT NULL DEFAULT "0.0000"
)
UNIQUE KEY(claim_id)
DISTRIBUTED BY HASH(claim_id) BUCKETS 4;`

	sAlias1, err := doris.ParseSchema(liveAliasSQL)
	if err != nil {
		t.Fatalf("ParseSchema(liveAliasSQL): %v", err)
	}
	sAlias2, err := doris.ParseSchema(canonicalAliasSQL)
	if err != nil {
		t.Fatalf("ParseSchema(canonicalAliasSQL): %v", err)
	}
	aliasDiff, err := doris.Diff(sAlias1, sAlias2)
	if err != nil || len(aliasDiff) != 0 {
		t.Fatalf("expected 0 diff statements between Doris 4.x alias types and V2/V3 canonical types, got %v (err=%v)", doris.FormatStatements(aliasDiff), err)
	}

	// Complex type evolution: ARRAY, MAP, STRUCT widening & struct field appending
	if !doris.IsSafeTypeEvolution("ARRAY<VARCHAR(32)>", "ARRAY<VARCHAR(64)>") {
		t.Errorf("expected ARRAY<VARCHAR(32)> -> ARRAY<VARCHAR(64)> to be safe")
	}
	if doris.IsSafeTypeEvolution("ARRAY<VARCHAR(64)>", "ARRAY<VARCHAR(32)>") {
		t.Errorf("expected ARRAY<VARCHAR(64)> -> ARRAY<VARCHAR(32)> narrowing to be rejected")
	}
	if !doris.IsSafeTypeEvolution("MAP<VARCHAR(32), INT>", "MAP<VARCHAR(32), BIGINT>") {
		t.Errorf("expected MAP<VARCHAR(32), INT> -> MAP<VARCHAR(32), BIGINT> to be safe")
	}
	if doris.IsSafeTypeEvolution("MAP<VARCHAR(32), INT>", "MAP<VARCHAR(64), INT>") {
		t.Errorf("expected MAP key type mutation to be rejected")
	}
	if !doris.IsSafeTypeEvolution("STRUCT<a:INT, b:VARCHAR(32)>", "STRUCT<a:BIGINT, b:VARCHAR(64), c:BOOLEAN>") {
		t.Errorf("expected STRUCT field widening + field append to be safe")
	}
	if doris.IsSafeTypeEvolution("STRUCT<a:INT, b:VARCHAR(32)>", "STRUCT<a:INT>") {
		t.Errorf("expected STRUCT field drop to be rejected")
	}
	if doris.IsSafeTypeEvolution("STRUCT<a:INT, b:VARCHAR(32)>", "STRUCT<a:INT, b:VARCHAR(32), bad:JSONB>") {
		t.Errorf("expected STRUCT with forbidden JSONB field to be rejected")
	}
	if !doris.IsForbiddenColumnType("MAP<VARCHAR(32), VARIANT>") || !doris.IsForbiddenColumnType("STRUCT<a:JSONB>") {
		t.Errorf("expected MAP/STRUCT containing VARIANT/JSONB to be flagged by IsForbiddenColumnType")
	}

	// [CRITICAL-3]: Rollup blocks preserved across HCL and SQL round-trips
	rollupHCL := `
schema "analytics" {
  catalog = "internal"
}

table "events_rollup" {
  schema = schema.analytics
  column "event_date" {
    type = datev2
    null = false
  }
  column "tenant_id" {
    type = varchar(64)
    null = false
  }
  column "total_count" {
    type = bigint
    null = false
    agg_type = "SUM"
    default = "0"
  }
  aggregate_key {
    columns = [column.event_date, column.tenant_id]
  }
  distributed_by_hash {
    columns = [column.tenant_id]
    buckets = 8
  }
  rollup "r_by_date" {
    columns = [column.event_date, column.total_count]
  }
}
`
	sRollup, err := doris.ParseHCL(rollupHCL)
	if err != nil {
		t.Fatalf("ParseHCL(rollupHCL): %v", err)
	}
	if len(sRollup.Tables[0].Rollups) != 1 || sRollup.Tables[0].Rollups[0].Name != "r_by_date" {
		t.Fatalf("expected 1 rollup r_by_date on parsed HCL table, got %+v", sRollup.Tables[0].Rollups)
	}
	formattedRollupHCL := doris.FormatHCL(sRollup)
	if !strings.Contains(formattedRollupHCL, `rollup "r_by_date"`) {
		t.Fatalf("FormatHCL missing rollup block:\n%s", formattedRollupHCL)
	}
	formattedRollupSQL := doris.FormatSchema(sRollup)
	if !strings.Contains(formattedRollupSQL, "ROLLUP (r_by_date (event_date, total_count))") {
		t.Fatalf("FormatSchema missing ROLLUP clause:\n%s", formattedRollupSQL)
	}
	sRollupFromSQL, err := doris.ParseSchema(formattedRollupSQL)
	if err != nil {
		t.Fatalf("ParseSchema(formattedRollupSQL): %v", err)
	}
	if len(sRollupFromSQL.Tables[0].Rollups) != 1 || !sRollupFromSQL.Tables[0].Rollups[0].Equal(sRollup.Tables[0].Rollups[0]) {
		t.Fatalf("Rollup lost after SQL round-trip: %+v", sRollupFromSQL.Tables[0].Rollups)
	}
	var nilRollup *doris.RollupDef
	if nilRollup.Clone() != nil || !nilRollup.Equal(nil) || nilRollup.Equal(sRollup.Tables[0].Rollups[0]) {
		t.Errorf("unexpected nil RollupDef behavior")
	}

	// [CRITICAL-4]: Diffing 2-part SQL migration without explicit CREATE DATABASE against HCL
	// must NOT emit spurious CREATE DATABASE internal.<db> and must preserve 2-part table name on ALTER TABLE
	twoPartCurrent, err := doris.ParseSchema(`
CREATE TABLE IF NOT EXISTS terminology.concepts (
    concept_id VARCHAR(64) NOT NULL,
    code VARCHAR(32) NOT NULL DEFAULT ""
)
UNIQUE KEY(concept_id)
DISTRIBUTED BY HASH(concept_id) BUCKETS 8;`)
	if err != nil {
		t.Fatalf("ParseSchema(twoPartCurrent): %v", err)
	}
	hclDesired, err := doris.ParseHCL(`
schema "terminology" {
  catalog = "internal"
}

table "concepts" {
  schema = schema.terminology
  column "concept_id" {
    type = varchar(64)
    null = false
  }
  column "code" {
    type = varchar(64)
    null = false
    default = ""
  }
  unique_key {
    columns = [column.concept_id]
  }
  distributed_by_hash {
    columns = [column.concept_id]
    buckets = 8
  }
}`)
	if err != nil {
		t.Fatalf("ParseHCL(hclDesired): %v", err)
	}
	twoPartDiff, err := doris.Diff(twoPartCurrent, hclDesired)
	if err != nil {
		t.Fatalf("Diff(twoPartCurrent, hclDesired): %v", err)
	}
	if len(twoPartDiff) != 1 {
		t.Fatalf("expected exactly 1 ALTER TABLE statement (no spurious CREATE DATABASE), got %d:\n%s", len(twoPartDiff), doris.FormatStatements(twoPartDiff))
	}
	wantAlter := `ALTER TABLE terminology.concepts MODIFY COLUMN code VARCHAR(64) NOT NULL DEFAULT "";`
	if twoPartDiff[0].SQL() != wantAlter {
		t.Fatalf("expected 2-part ALTER TABLE %q, got %q", wantAlter, twoPartDiff[0].SQL())
	}

	// Verify schemaHasDatabaseObjects also detects existing views in a database
	viewOnlyCurrent, err := doris.ParseSchema(`CREATE OR REPLACE VIEW terminology.v_concepts AS SELECT 1;`)
	if err != nil {
		t.Fatalf("ParseSchema(viewOnlyCurrent): %v", err)
	}
	viewOnlyDesired, err := doris.ParseHCL(`
schema "terminology" {
  catalog = "internal"
}
view "v_concepts" {
  schema = schema.terminology
  as     = "SELECT 1"
}`)
	if err != nil {
		t.Fatalf("ParseHCL(viewOnlyDesired): %v", err)
	}
	viewDiff, err := doris.Diff(viewOnlyCurrent, viewOnlyDesired)
	if err != nil {
		t.Fatalf("Diff(viewOnlyCurrent, viewOnlyDesired): %v", err)
	}
	if len(viewDiff) != 0 {
		t.Fatalf("expected 0 statements when view already exists in database, got %d", len(viewDiff))
	}
}

func TestASTFormattingAndEqualityHelpers(t *testing.T) {
	// PartitionClause, DistributionClause, ColumnDef, IndexDef equality edge cases
	var nilPart *doris.PartitionClause
	p1 := &doris.PartitionClause{Kind: "RANGE", Columns: []string{"dt"}}
	if !nilPart.Equal(nil) || nilPart.Equal(p1) || p1.Equal(nil) || !p1.Equal(p1.Clone()) {
		t.Errorf("unexpected PartitionClause.Equal behavior")
	}
	var nilDist *doris.DistributionClause
	d1 := &doris.DistributionClause{Kind: "HASH", Columns: []string{"id"}, Buckets: "8"}
	if !nilDist.Equal(nil) || nilDist.Equal(d1) || d1.Equal(nil) || !d1.Equal(d1.Clone()) {
		t.Errorf("unexpected DistributionClause.Equal behavior")
	}
	var nilCol *doris.ColumnDef
	c1 := &doris.ColumnDef{Name: "id", Type: "BIGINT", Nullable: false}
	if !nilCol.Equal(nil) || nilCol.Equal(c1) || c1.Equal(nil) || !c1.Equal(c1.Clone()) {
		t.Errorf("unexpected ColumnDef.Equal behavior")
	}
	var nilIdx *doris.IndexDef
	idx1 := &doris.IndexDef{
		Name:       "idx_a",
		Columns:    []string{"a"},
		Using:      "INVERTED",
		Properties: []doris.Property{{Key: "parser", Value: "english"}},
	}
	idx2 := &doris.IndexDef{
		Name:       "idx_a",
		Columns:    []string{"a"},
		Using:      "INVERTED",
		Properties: []doris.Property{{Key: "parser", Value: "unicode"}},
	}
	if !nilIdx.Equal(nil) || nilIdx.Equal(idx1) || idx1.Equal(nil) || idx1.Equal(idx2) || !idx1.Equal(idx1.Clone()) {
		t.Errorf("unexpected IndexDef.Equal behavior")
	}

	// TableDef.IsIcebergTable & ViewDef.CanonicalName branches
	var nilTable *doris.TableDef
	if nilTable.IsIcebergTable() {
		t.Errorf("nil table should not be iceberg")
	}
	icebergByCodec := &doris.TableDef{
		Name:       "t_codec",
		Key:        &doris.KeyClause{Kind: "DUPLICATE", Columns: []string{"id"}},
		Properties: []doris.Property{{Key: "compression_codec", Value: "zstd"}},
	}
	icebergByParquet := &doris.TableDef{
		Name:       "t_parquet",
		Key:        &doris.KeyClause{Kind: "DUPLICATE", Columns: []string{"id"}},
		Properties: []doris.Property{{Key: "write.parquet.compression-codec", Value: "zstd"}},
	}
	icebergByPropEngine := &doris.TableDef{
		Name:       "t_eng",
		Key:        &doris.KeyClause{Kind: "DUPLICATE", Columns: []string{"id"}},
		Properties: []doris.Property{{Key: "engine", Value: "iceberg"}},
	}
	if !icebergByCodec.IsIcebergTable() || !icebergByParquet.IsIcebergTable() || !icebergByPropEngine.IsIcebergTable() {
		t.Errorf("expected iceberg table detection for codec/parquet/engine properties")
	}

	var nilView *doris.ViewDef
	if nilView.CanonicalName() != "" || nilView.LookupKey() != "" || nilView.Clone() != nil {
		t.Errorf("unexpected nil ViewDef behavior")
	}
	v3 := &doris.ViewDef{Catalog: "internal", Database: "db", Name: "v", OrReplace: false, AsSQL: "SELECT 1;"}
	vFull := &doris.ViewDef{FullName: "db.v", Name: "v", OrReplace: true, AsSQL: "SELECT 1"}
	vShort := &doris.ViewDef{Name: "v", AsSQL: "SELECT 1"}
	if v3.CanonicalName() != "internal.db.v" || vFull.CanonicalName() != "db.v" || vShort.CanonicalName() != "v" {
		t.Errorf("unexpected ViewDef.CanonicalName values")
	}
	if !strings.HasPrefix(doris.FormatView(v3), "CREATE VIEW internal.db.v AS") {
		t.Errorf("unexpected FormatView(v3): %s", doris.FormatView(v3))
	}
	if !strings.HasPrefix(doris.FormatView(vFull), "CREATE OR REPLACE VIEW db.v AS") {
		t.Errorf("unexpected FormatView(vFull): %s", doris.FormatView(vFull))
	}

	// FormatPlatformObject when RawSQL is empty
	if doris.FormatPlatformObject(nil) != "" || doris.FormatPlatformObject(&doris.PlatformObject{Kind: "UNKNOWN"}) != "" {
		t.Errorf("expected empty FormatPlatformObject for nil/unknown")
	}
	pSet := &doris.PlatformObject{Kind: "SET_DEFAULT_STORAGE_VAULT", Name: "v1"}
	pVault := &doris.PlatformObject{
		Kind:        "STORAGE_VAULT",
		Name:        "v1",
		IfNotExists: true,
		Properties:  []doris.Property{{Key: "type", Value: "S3"}},
	}
	pAlterWG := &doris.PlatformObject{
		Kind:       "ALTER_WORKLOAD_GROUP",
		Name:       "wg1",
		Properties: []doris.Property{{Key: "cpu_share", Value: "1024"}},
	}
	if doris.FormatPlatformObject(pSet) != "SET v1 AS DEFAULT STORAGE VAULT;" {
		t.Errorf("unexpected FormatPlatformObject(pSet): %s", doris.FormatPlatformObject(pSet))
	}
	if !strings.Contains(doris.FormatPlatformObject(pVault), "CREATE STORAGE VAULT IF NOT EXISTS v1") {
		t.Errorf("unexpected FormatPlatformObject(pVault): %s", doris.FormatPlatformObject(pVault))
	}
	if !strings.Contains(doris.FormatPlatformObject(pAlterWG), "ALTER WORKLOAD GROUP wg1") {
		t.Errorf("unexpected FormatPlatformObject(pAlterWG): %s", doris.FormatPlatformObject(pAlterWG))
	}

	// Statement.SQL() across all StatementKind variants
	stmts := []doris.Statement{
		{Kind: doris.StmtCreateDatabase, Database: &doris.DatabaseDef{Name: "db1", IfNotExists: true}},
		{Kind: doris.StmtCreateTable, Table: &doris.TableDef{Database: "db1", Name: "t1", Columns: []*doris.ColumnDef{c1}}},
		{Kind: doris.StmtDropTable, TargetTable: "db1.t1", IfExists: false},
		{Kind: doris.StmtDropTable, TargetTable: "db1.t1", IfExists: true},
		{Kind: doris.StmtAlterTableAddColumn, TargetTable: "db1.t1", Column: c1, First: true},
		{Kind: doris.StmtAlterTableModifyColumn, TargetTable: "db1.t1", Column: c1, First: true},
		{Kind: doris.StmtAlterTableModifyColumn, TargetTable: "db1.t1", Column: c1, AfterColumn: "other_col"},
		{Kind: doris.StmtCreateOrReplaceView, View: vFull},
		{Kind: doris.StmtPlatformObject, Platform: pSet},
		{RawSQL: "SELECT 1"},
	}
	rendered := doris.FormatStatements(stmts)
	for _, wantSub := range []string{
		"CREATE DATABASE IF NOT EXISTS db1;",
		"DROP TABLE db1.t1;",
		"DROP TABLE IF EXISTS db1.t1;",
		"ADD COLUMN id BIGINT NOT NULL FIRST;",
		"MODIFY COLUMN id BIGINT NOT NULL FIRST;",
		"MODIFY COLUMN id BIGINT NOT NULL AFTER other_col;",
		"SET v1 AS DEFAULT STORAGE VAULT;",
		"SELECT 1;",
	} {
		if !strings.Contains(rendered, wantSub) {
			t.Errorf("FormatStatements missing %q in:\n%s", wantSub, rendered)
		}
	}

	// Schema.Merge replacement branches & LintRuleViolation formatting
	sBase := &doris.Schema{
		Databases:       []*doris.DatabaseDef{{Name: "db1"}},
		Tables:          []*doris.TableDef{{Database: "db1", Name: "t1", Columns: []*doris.ColumnDef{c1}}},
		Views:           []*doris.ViewDef{vFull},
		PlatformObjects: []*doris.PlatformObject{pVault},
	}
	sOverride := &doris.Schema{
		Databases:       []*doris.DatabaseDef{{Catalog: "internal", Name: "db1"}, {Name: "db2"}},
		Tables:          []*doris.TableDef{{Catalog: "internal", Database: "db1", Name: "t1", Columns: []*doris.ColumnDef{c1}}},
		Views:           []*doris.ViewDef{v3},
		PlatformObjects: []*doris.PlatformObject{pVault, pSet},
	}
	sBase.Merge(sOverride)
	if len(sBase.Databases) != 2 || len(sBase.Tables) != 1 || len(sBase.Views) != 1 || len(sBase.PlatformObjects) != 2 {
		t.Errorf("unexpected Schema.Merge counts: dbs=%d tables=%d views=%d platform=%d",
			len(sBase.Databases), len(sBase.Tables), len(sBase.Views), len(sBase.PlatformObjects))
	}

	vNoCol := doris.Violation{Rule: "R1", TableName: "t1", Message: "msg"}
	vWithCol := doris.Violation{Rule: "R2", TableName: "t1", ColumnName: "c1", Message: "msg"}
	if vNoCol.Error() != "[R1] table t1: msg" || vWithCol.String() != "[R2] table t1 column c1: msg" {
		t.Errorf("unexpected Violation formatting: %q / %q", vNoCol.Error(), vWithCol.String())
	}

	// Regression cases for FuzzParseAndRoundTripSchema invalid identifiers and escaped strings
	for _, invalidInput := range []string{
		`schema "'0.0" {}`,
		`schema "0" { catalog = "'0" }`,
		`schema "a.b.c" {}`,
		"CREATE DATABASE IF NOT EXISTS `'0`.0;",
		"DROP TABLE `'0`.0;",
		"CREATE TABLE `'0`.0 (id INT);",
		"CREATE TABLE A (A 0);",
		"CREATE VIEW `'0`.0 AS SELECT 1;",
	} {
		if _, err := doris.ParseSchema(invalidInput); err == nil {
			t.Errorf("expected error for invalid identifier input %q, got nil", invalidInput)
		}
	}

	escSQL := "CREATE TABLE A (\n    A INT\n)\nPROPERTIES (\n    \"\\xd7\" = \"\\n\"\n);\n"
	sEsc1, err := doris.ParseSchema(escSQL)
	if err != nil {
		t.Fatalf("ParseSchema(escSQL): %v", err)
	}
	fEsc1 := doris.FormatSchema(sEsc1)
	sEsc2, err := doris.ParseSchema(fEsc1)
	if err != nil {
		t.Fatalf("re-parse fEsc1: %v", err)
	}
	if doris.FormatSchema(sEsc2) != fEsc1 {
		t.Fatalf("escaped string round-trip not idempotent:\n%s\nvs\n%s", fEsc1, doris.FormatSchema(sEsc2))
	}
}

func TestDoris4x_HardeningAndEvolutionInvariants(t *testing.T) {
	dorisV1SQL := `
CREATE DATABASE IF NOT EXISTS internal.tenant_${TENANT_SLUG};

CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patient_notes (
    tenant_id VARCHAR(64) NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    note_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT "DRAFT",
    event_date DATE NOT NULL,
    note_text TEXT,
    tags ARRAY<VARCHAR(255)> NOT NULL DEFAULT [],
    embedding ARRAY<FLOAT> NOT NULL,
    publication_generation BIGINT NOT NULL DEFAULT "0",
    INDEX idx_status_bitmap (status) USING BITMAP,
    INDEX idx_note_text_inv (note_text) USING INVERTED PROPERTIES("parser" = "english"),
    INDEX idx_embedding_ann (embedding) USING ANN PROPERTIES("index_type" = "ivfpq", "metric_type" = "cosine_distance", "dim" = "768")
)
UNIQUE KEY(tenant_id, patient_id, note_id)
PARTITION BY LIST (tenant_id) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "publication_generation",
    "colocate_with" = "azra_patient_group",
    "replication_num" = "1"
);`

	s1, err := doris.ParseSchema(dorisV1SQL)
	if err != nil {
		t.Fatalf("ParseSchema(dorisV1SQL) failed: %v", err)
	}
	if violations := doris.LintSchema(s1); len(violations) != 0 {
		t.Fatalf("expected 0 lint violations on s1, got %v", violations)
	}

	formatted1 := doris.FormatSchema(s1)
	if !strings.Contains(formatted1, "tags ARRAY<VARCHAR(255)> NOT NULL DEFAULT []") {
		t.Errorf("expected unquoted DEFAULT [] on ARRAY column, got:\n%s", formatted1)
	}

	// DORIS001: nonexistent key column or complex/ineligible key column (ARRAY, STRING, TEXT, QUANTILE_STATE, AGG_STATE)
	missingKeyTbl := s1.Tables[0].Clone()
	missingKeyTbl.Key.Columns = []string{"nonexistent_key"}
	assertHasRule(t, doris.LintTable(missingKeyTbl), doris.DORIS001_IMMUTABLE_KEY)

	for _, ineligibleKeyType := range []string{"ARRAY<FLOAT>", "STRING", "TEXT", "QUANTILE_STATE", "AGG_STATE<max_by(INT NOT NULL, INT)>"} {
		badKeyTbl := s1.Tables[0].Clone()
		badKeyTbl.Columns = append(badKeyTbl.Columns, &doris.ColumnDef{
			Name:     "bad_key_col",
			Type:     ineligibleKeyType,
			Nullable: false,
		})
		badKeyTbl.Key.Columns = []string{"bad_key_col"}
		badKeyTbl.Distribution.Columns = []string{"bad_key_col"}
		assertHasRule(t, doris.LintTable(badKeyTbl), doris.DORIS001_IMMUTABLE_KEY)
		assertHasRule(t, doris.LintTable(badKeyTbl), doris.DORIS003_IMMUTABLE_DISTRIBUTION)
	}

	// DORIS003: nonexistent distribution column, complex distribution column, or non-key distribution column on UNIQUE/AGGREGATE KEY table
	missingDistTbl := s1.Tables[0].Clone()
	missingDistTbl.Distribution.Columns = []string{"nonexistent_dist_col"}
	assertHasRule(t, doris.LintTable(missingDistTbl), doris.DORIS003_IMMUTABLE_DISTRIBUTION)

	complexDistTbl := s1.Tables[0].Clone()
	complexDistTbl.Distribution.Columns = []string{"embedding"}
	assertHasRule(t, doris.LintTable(complexDistTbl), doris.DORIS003_IMMUTABLE_DISTRIBUTION)

	nonKeyDistUniqueTbl := s1.Tables[0].Clone()
	nonKeyDistUniqueTbl.Distribution.Columns = []string{"status"}
	assertHasRule(t, doris.LintTable(nonKeyDistUniqueTbl), doris.DORIS003_IMMUTABLE_DISTRIBUTION)

	nonKeyDistAggTbl := s1.Tables[0].Clone()
	nonKeyDistAggTbl.Key.Kind = doris.KeyAggregate
	nonKeyDistAggTbl.SetProperty("function_column.sequence_col", "")
	nonKeyDistAggTbl.Distribution.Columns = []string{"status"}
	assertHasRule(t, doris.LintTable(nonKeyDistAggTbl), doris.DORIS003_IMMUTABLE_DISTRIBUTION)

	// DUPLICATE KEY table allows hash distribution on non-key scalar column
	nonKeyDistDupTbl := s1.Tables[0].Clone()
	nonKeyDistDupTbl.Key.Kind = doris.KeyDuplicate
	nonKeyDistDupTbl.Properties = nil
	nonKeyDistDupTbl.Distribution.Columns = []string{"status"}
	if v := doris.LintTable(nonKeyDistDupTbl); len(v) != 0 {
		t.Errorf("expected DUPLICATE KEY table to allow non-key scalar distribution column, got %v", v)
	}

	// UNIQUE KEY table with ANN index: omitted enable_unique_key_merge_on_write defaults to true (valid), explicit "false" is rejected
	omittedMoWTbl := s1.Tables[0].Clone()
	omittedMoWTbl.Properties = nil
	if v := doris.LintTable(omittedMoWTbl); len(v) != 0 {
		t.Errorf("expected UNIQUE KEY table with omitted enable_unique_key_merge_on_write (default true) to allow ANN index, got %v", v)
	}
	disabledMoWTbl := s1.Tables[0].Clone()
	disabledMoWTbl.SetProperty("enable_unique_key_merge_on_write", "false")
	assertHasRule(t, doris.LintTable(disabledMoWTbl), doris.DORIS006_SAFE_TYPE_EVOLUTION)

	// DORIS002: setting sequence_col on DUPLICATE KEY table
	dupWithSeq := s1.Tables[0].Clone()
	dupWithSeq.Key.Kind = doris.KeyDuplicate
	assertHasRule(t, doris.LintTable(dupWithSeq), doris.DORIS002_IMMUTABLE_SEQUENCE)

	// DORIS003: mutating, adding, or removing PARTITION BY on existing table
	sBadPart := s1.Clone()
	sBadPart.Tables[0].Partition.Columns = []string{"patient_id"}
	assertHasRule(t, doris.LintSchemaEvolution(s1, sBadPart, doris.LintOptions{}), doris.DORIS003_IMMUTABLE_DISTRIBUTION)

	sDroppedPart := s1.Clone()
	sDroppedPart.Tables[0].Partition = nil
	assertHasRule(t, doris.LintSchemaEvolution(s1, sDroppedPart, doris.LintOptions{}), doris.DORIS003_IMMUTABLE_DISTRIBUTION)
	assertHasRule(t, doris.LintSchemaEvolution(sDroppedPart, s1, doris.LintOptions{}), doris.DORIS003_IMMUTABLE_DISTRIBUTION)

	// Verify TEXT <-> STRING semantic equivalence and VARCHAR -> TEXT/STRING, DATE -> DATETIME safe evolution
	if !doris.TypesSemanticallyEqual("TEXT", "STRING") {
		t.Errorf("expected TEXT and STRING to be semantically equal")
	}
	if !doris.IsSafeTypeEvolution("VARCHAR(64)", "STRING") || !doris.IsSafeTypeEvolution("VARCHAR(64)", "TEXT") {
		t.Errorf("expected VARCHAR(64) -> STRING/TEXT to be safe")
	}
	if !doris.IsSafeTypeEvolution("DATE", "DATETIME") || !doris.IsSafeTypeEvolution("DATEV2", "DATETIMEV2(6)") {
		t.Errorf("expected DATE -> DATETIME to be safe")
	}
	if doris.IsSafeTypeEvolution("DATETIME", "DATE") || doris.IsSafeTypeEvolution("STRING", "VARCHAR(64)") {
		t.Errorf("expected DATETIME -> DATE and STRING -> VARCHAR(64) narrowing to be rejected")
	}

	// Verify DATETIME / DATETIMEV2 precision widening vs narrowing
	for _, okPair := range [][2]string{
		{"DATETIME", "DATETIMEV2(6)"},
		{"DATETIMEV2(3)", "DATETIMEV2(6)"},
		{"DATETIME(0)", "DATETIME(6)"},
		{"DATETIME", "DATETIME(0)"},
	} {
		if !doris.IsSafeTypeEvolution(okPair[0], okPair[1]) {
			t.Errorf("expected %s -> %s to be safe precision widening", okPair[0], okPair[1])
		}
	}
	for _, badPair := range [][2]string{
		{"DATETIMEV2(6)", "DATETIME"},
		{"DATETIMEV2(6)", "DATETIMEV2(0)"},
		{"DATETIMEV2(6)", "DATETIMEV2(3)"},
		{"DATETIME(3)", "DATETIME(1)"},
		{"DATETIME(6)", "VARCHAR(64)"},
	} {
		if doris.IsSafeTypeEvolution(badPair[0], badPair[1]) {
			t.Errorf("expected %s -> %s precision narrowing to be rejected", badPair[0], badPair[1])
		}
	}

	// Verify basename-only dialect detection in ParseSchemaAuto
	dupSQL := `CREATE TABLE t (id BIGINT NOT NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`
	sDorisInIceDir, err := doris.ParseSchemaAuto(dupSQL, "/work/iceberg-migrations/patients_doris.sql")
	if err != nil {
		t.Fatalf("ParseSchemaAuto(patients_doris.sql): %v", err)
	}
	if sDorisInIceDir.Tables[0].Dialect != "doris" {
		t.Errorf("expected /work/iceberg-migrations/patients_doris.sql to have Dialect=doris, got %q", sDorisInIceDir.Tables[0].Dialect)
	}
	iceSQL := `CREATE TABLE azra_lake.tenant_a.t (id BIGINT NOT NULL) PROPERTIES ("compression_codec" = "zstd");`
	sIceInDorisDir, err := doris.ParseSchemaAuto(iceSQL, "/work/doris-migrations/patients_iceberg.sql")
	if err != nil {
		t.Fatalf("ParseSchemaAuto(patients_iceberg.sql): %v", err)
	}
	if !sIceInDorisDir.Tables[0].IsIcebergTable() || sIceInDorisDir.Tables[0].Dialect != "iceberg" {
		t.Errorf("expected /work/doris-migrations/patients_iceberg.sql to have Dialect=iceberg, got %q", sIceInDorisDir.Tables[0].Dialect)
	}

	// Verify partitionStrategyEqual in LintTableEvolution does not false-positive when HCL PartitionsRaw is "()"
	liveShowCreate, err := doris.ParseSchema(`
CREATE TABLE events (
    dt DATE NOT NULL,
    id BIGINT NOT NULL
)
DUPLICATE KEY(dt, id)
PARTITION BY RANGE (dt) (PARTITION p2026 VALUES [("2026-01-01"), ("2027-01-01")))
DISTRIBUTED BY HASH(id) BUCKETS 4;`)
	if err != nil {
		t.Fatalf("ParseSchema(liveShowCreate): %v", err)
	}
	desiredFromHCL, err := doris.ParseHCL(`
table "events" {
  column "dt" {
    type = date
    null = false
  }
  column "id" {
    type = bigint
    null = false
  }
  duplicate_key {
    columns = [column.dt, column.id]
  }
  partition_by_range {
    columns = [column.dt]
  }
  distributed_by_hash {
    columns = [column.id]
    buckets = 4
  }
}`)
	if err != nil {
		t.Fatalf("ParseHCL(desiredFromHCL): %v", err)
	}
	if v := doris.LintSchemaEvolution(liveShowCreate, desiredFromHCL, doris.LintOptions{}); len(v) != 0 {
		t.Errorf("expected 0 violations when comparing live range partitions against HCL empty partitions, got %v", v)
	}
}

func TestDiff_SemanticSingleColumnIndexMatching(t *testing.T) {
	t.Run("matches_renamed_single_column_indexes_with_reordered_props", func(t *testing.T) {
		before, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    notes TEXT,
    INDEX idx_patients_mrn (mrn) USING INVERTED PROPERTIES ("parser" = "unicode", "support_phrase" = "true"),
    INDEX idx_notes_ngram (notes) USING NGRAM_BF PROPERTIES ("gram_size" = "3", "bf_size" = "256")
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 8;`)
		if err != nil {
			t.Fatalf("ParseSchema(before): %v", err)
		}

		after, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    notes TEXT,
    INDEX idx_mrn_inv (mrn) USING INVERTED PROPERTIES ("support_phrase" = "true", "parser" = "unicode"),
    INDEX idx_notes_ng (notes) USING NGRAM_BF PROPERTIES ("bf_size" = "256", "gram_size" = "3")
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 8;`)
		if err != nil {
			t.Fatalf("ParseSchema(after): %v", err)
		}

		stmts, err := doris.Diff(before, after)
		if err != nil {
			t.Fatalf("Diff: %v", err)
		}
		if len(stmts) != 0 {
			t.Fatalf("expected 0 index churn statements on semantically equal renamed single-column indexes, got %d:\n%s", len(stmts), doris.FormatStatements(stmts))
		}
	})

	t.Run("mismatched_properties_type_or_multicolumn_still_diffs", func(t *testing.T) {
		before, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    first_name VARCHAR(64) NOT NULL DEFAULT "",
    last_name VARCHAR(64) NOT NULL DEFAULT "",
    INDEX idx_mrn (mrn) USING INVERTED PROPERTIES ("parser" = "english"),
    INDEX idx_comp_a (first_name, last_name) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 8;`)
		if err != nil {
			t.Fatalf("ParseSchema(before): %v", err)
		}

		after, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    first_name VARCHAR(64) NOT NULL DEFAULT "",
    last_name VARCHAR(64) NOT NULL DEFAULT "",
    INDEX idx_mrn_unicode (mrn) USING INVERTED PROPERTIES ("parser" = "unicode"),
    INDEX idx_comp_b (first_name, last_name) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 8;`)
		if err != nil {
			t.Fatalf("ParseSchema(after): %v", err)
		}

		stmts, err := doris.Diff(before, after)
		if err != nil {
			t.Fatalf("Diff: %v", err)
		}
		sqlOut := doris.FormatStatements(stmts)
		if !strings.Contains(sqlOut, "DROP INDEX idx_mrn") || !strings.Contains(sqlOut, "ADD INDEX idx_mrn_unicode") || !strings.Contains(sqlOut, "BUILD INDEX idx_mrn_unicode") {
			t.Errorf("expected property change on renamed index to drop+add+build:\n%s", sqlOut)
		}
		if !strings.Contains(sqlOut, "DROP INDEX idx_comp_a") || !strings.Contains(sqlOut, "ADD INDEX idx_comp_b") {
			t.Errorf("expected multi-column renamed index NOT to match semantically:\n%s", sqlOut)
		}
	})
}

func TestIcebergArrayVarcharStringCompatibility_And_NullToNotNullLint(t *testing.T) {
	t.Run("iceberg_array_varchar_and_array_string_compatible", func(t *testing.T) {
		if !doris.IsIcebergArrayVarcharStringCompatible("ARRAY<VARCHAR(65533)>", "ARRAY<STRING>") ||
			!doris.IsIcebergArrayVarcharStringCompatible("ARRAY<STRING>", "ARRAY<VARCHAR(128)>") ||
			doris.IsIcebergArrayVarcharStringCompatible("ARRAY<INT>", "ARRAY<STRING>") ||
			doris.IsIcebergArrayVarcharStringCompatible("VARCHAR(64)", "STRING") {
			t.Fatalf("unexpected IsIcebergArrayVarcharStringCompatible results")
		}

		before, err := doris.ParseSchema(`
CREATE TABLE azra_lake.tenant_duke.obs (
    id STRING,
    tags ARRAY<VARCHAR(65533)>
) ENGINE=iceberg;`)
		if err != nil {
			t.Fatalf("ParseSchema(before): %v", err)
		}
		after, err := doris.ParseSchema(`
CREATE TABLE azra_lake.tenant_duke.obs (
    id STRING,
    tags ARRAY<STRING>
) ENGINE=iceberg;`)
		if err != nil {
			t.Fatalf("ParseSchema(after): %v", err)
		}

		if vs := doris.LintSchemaEvolution(before, after, doris.LintOptions{}); len(vs) != 0 {
			t.Fatalf("expected 0 lint violations for Iceberg ARRAY<VARCHAR> -> ARRAY<STRING>, got %v", vs)
		}
		stmts, err := doris.Diff(before, after)
		if err != nil {
			t.Fatalf("Diff: %v", err)
		}
		if len(stmts) != 0 {
			t.Fatalf("expected 0 diff statements for Iceberg ARRAY<VARCHAR> <-> ARRAY<STRING>, got %d:\n%s", len(stmts), doris.FormatStatements(stmts))
		}
	})

	t.Run("doris_internal_array_varchar_to_string_still_blocked_unless_compatible", func(t *testing.T) {
		before, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.obs (
    id VARCHAR(64) NOT NULL,
    tags ARRAY<VARCHAR(64)>
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(before): %v", err)
		}
		after, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.obs (
    id VARCHAR(64) NOT NULL,
    tags ARRAY<INT>
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(after): %v", err)
		}
		vs := doris.LintSchemaEvolution(before, after, doris.LintOptions{})
		if len(vs) == 0 || vs[0].Rule != doris.DORIS006_SAFE_TYPE_EVOLUTION {
			t.Fatalf("expected DORIS006 violation for incompatible Doris internal ARRAY type change, got %v", vs)
		}
	})

	t.Run("null_to_not_null_triggers_doris006_and_not_null_to_null_allowed", func(t *testing.T) {
		before, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NULL,
    code VARCHAR(64) NOT NULL DEFAULT ""
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(before): %v", err)
		}

		// Tightening mrn NULL -> NOT NULL must be flagged by DORIS006
		tightened, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    code VARCHAR(64) NOT NULL DEFAULT ""
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(tightened): %v", err)
		}
		vs := doris.LintSchemaEvolution(before, tightened, doris.LintOptions{})
		if len(vs) == 0 || vs[0].Rule != doris.DORIS006_SAFE_TYPE_EVOLUTION || vs[0].ColumnName != "mrn" {
			t.Fatalf("expected DORIS006 NULL -> NOT NULL violation on mrn, got %v", vs)
		}

		// Widening code NOT NULL -> NULL must remain permitted
		widened, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_duke.patients (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NULL,
    code VARCHAR(64) NULL
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(widened): %v", err)
		}
		vsWiden := doris.LintSchemaEvolution(before, widened, doris.LintOptions{})
		if len(vsWiden) != 0 {
			t.Fatalf("expected NOT NULL -> NULL widening to pass with 0 violations, got %v", vsWiden)
		}
	})
}

func TestStage1B_ParserAstFormatDiffLintFixes(t *testing.T) {
	t.Run("strip_comments_and_split_statements_hardening", func(t *testing.T) {
		if _, err := doris.StripCommentsAndSplitStatements("/*!40101 DROP TABLE x */;"); err == nil {
			t.Errorf("expected /*! conditional comment to be rejected")
		}
		if _, err := doris.StripCommentsAndSplitStatements("CREATE TABLE t (`col` INT) /* unterminated;"); err == nil {
			t.Errorf("expected unterminated /* comment to be rejected")
		}
		stmts, err := doris.StripCommentsAndSplitStatements("SELECT `a``b` FROM t # hash comment\n; CREATE TABLE t2 (id INT);")
		if err != nil || len(stmts) != 2 || !strings.Contains(stmts[0], "`a``b`") {
			t.Fatalf("expected # comment + doubled backticks to split cleanly into 2 statements, got (%v, %v)", stmts, err)
		}
	})

	t.Run("ast_lookup_key_case_and_decimal_semantic", func(t *testing.T) {
		if !doris.TypesSemanticallyEqual("DECIMAL(10)", "DECIMALV3(10, 0)") {
			t.Errorf("expected DECIMAL(10) and DECIMALV3(10, 0) to be semantically equal")
		}
		if doris.CanonicalSemanticType("DECIMAL(10)") != "DECIMALV3(10, 0)" {
			t.Errorf("expected CanonicalSemanticType(DECIMAL(10)) = DECIMALV3(10, 0), got %q", doris.CanonicalSemanticType("DECIMAL(10)"))
		}

		s1, err := doris.ParseSchema("CREATE DATABASE Internal.TENANT_${TENANT_SLUG};\nCREATE TABLE Internal.TENANT_${TENANT_SLUG}.Patients (id INT) DISTRIBUTED BY HASH(id) BUCKETS 1;")
		if err != nil {
			t.Fatalf("ParseSchema failed: %v", err)
		}
		if _, ok := s1.TableByName("internal.tenant_${TENANT_SLUG}.Patients"); !ok {
			t.Errorf("expected case-insensitive catalog/db lookup with exact table case while preserving ${TENANT_SLUG}")
		}
		if _, ok := s1.TableByName("internal.tenant_${TENANT_SLUG}.patients"); ok {
			t.Errorf("expected case-sensitive table-name lookup not to match Patients with patients")
		}
		if len(s1.Databases) != 1 || s1.Databases[0].LookupKey() != "tenant_${TENANT_SLUG}" {
			t.Errorf("expected DatabaseDef.LookupKey()='tenant_${TENANT_SLUG}', got %q", s1.Databases[0].LookupKey())
		}

		// Distinct case-sensitive table identities (lower_case_table_names = 0)
		sCase, err := doris.ParseSchema(`
CREATE TABLE internal.db.Patients (id INT) DISTRIBUTED BY HASH(id) BUCKETS 1;
CREATE TABLE internal.db.patients (id INT, note VARCHAR(32)) DISTRIBUTED BY HASH(id) BUCKETS 1;
DROP TABLE internal.db.patients;`)
		if err != nil {
			t.Fatalf("ParseSchema(case-sensitive DROP TABLE) failed: %v", err)
		}
		if len(sCase.Tables) != 1 || sCase.Tables[0].Name != "Patients" {
			t.Errorf("expected DROP TABLE internal.db.patients to leave Patients intact, got %+v", sCase.Tables)
		}
	})

	t.Run("pair_table_indexes_claimed_name_and_comment", func(t *testing.T) {
		before, err := doris.ParseSchema(`
CREATE TABLE internal.db.t (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    INDEX idx_a (mrn) USING INVERTED,
    INDEX idx_b (mrn) USING INVERTED COMMENT 'old'
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(before): %v", err)
		}
		after, err := doris.ParseSchema(`
CREATE TABLE internal.db.t (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL DEFAULT "",
    INDEX idx_renamed (mrn) USING INVERTED,
    INDEX idx_b (mrn) USING INVERTED COMMENT 'new'
) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(after): %v", err)
		}
		stmts, err := doris.Diff(before, after)
		if err != nil {
			t.Fatalf("Diff: %v", err)
		}
		sqlOut := doris.FormatStatements(stmts)
		// idx_b is claimed by desired idx_b (different comment), so idx_renamed pairs with idx_a,
		// while idx_b is dropped + re-added with the new comment instead of wrongly stealing idx_a!
		if !strings.Contains(sqlOut, "DROP INDEX idx_b") || !strings.Contains(sqlOut, "ADD INDEX idx_b") {
			t.Errorf("expected comment change on claimed idx_b to drop+add idx_b cleanly:\n%s", sqlOut)
		}
		if strings.Contains(sqlOut, "DROP INDEX idx_a") {
			t.Errorf("expected idx_renamed to pair with unclaimed idx_a:\n%s", sqlOut)
		}
	})

	t.Run("recursive_iceberg_varchar_string_compatible", func(t *testing.T) {
		if !doris.IsIcebergVarcharStringCompatible("VARCHAR(64)", "TEXT") ||
			!doris.IsIcebergVarcharStringCompatible("MAP<VARCHAR(32), ARRAY<VARCHAR(64)>>", "MAP<STRING, ARRAY<STRING>>") ||
			!doris.IsIcebergVarcharStringCompatible("STRUCT<a:VARCHAR(32), b:INT>", "STRUCT<a:STRING, b:INT>") ||
			doris.IsIcebergVarcharStringCompatible("STRUCT<a:VARCHAR(32), b:INT>", "STRUCT<c:STRING, b:INT>") ||
			doris.IsIcebergVarcharStringCompatible("INT", "STRING") {
			t.Errorf("unexpected IsIcebergVarcharStringCompatible results")
		}

		ice1, _ := doris.ParseSchema("CREATE TABLE azra_lake.db.t (s VARCHAR(64), m MAP<VARCHAR(32), ARRAY<VARCHAR(64)>>) ENGINE=iceberg;")
		ice2, _ := doris.ParseSchema("CREATE TABLE azra_lake.db.t (s STRING, m MAP<STRING, ARRAY<STRING>>) ENGINE=iceberg;")
		if vs := doris.LintSchemaEvolution(ice1, ice2, doris.LintOptions{}); len(vs) != 0 {
			t.Errorf("expected 0 lint violations for Iceberg nested VARCHAR<->STRING: %v", vs)
		}
		if stmts, err := doris.Diff(ice1, ice2); err != nil || len(stmts) != 0 {
			t.Errorf("expected 0 diff stmts for Iceberg nested VARCHAR<->STRING: stmts=%d err=%v", len(stmts), err)
		}
	})
}

func TestCommentDiffingAndReplay(t *testing.T) {
	t.Run("doris_table_comment_olap_sentinel_and_transitions", func(t *testing.T) {
		liveOLAP, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_a.encounters (
    id VARCHAR(64) NOT NULL,
    code VARCHAR(32)
)
UNIQUE KEY(id)
COMMENT "OLAP"
DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(liveOLAP): %v", err)
		}
		unsetDesired, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_a.encounters (
    id VARCHAR(64) NOT NULL,
    code VARCHAR(32)
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(unsetDesired): %v", err)
		}
		if stmts, err := doris.Diff(liveOLAP, unsetDesired); err != nil || len(stmts) != 0 {
			t.Fatalf("expected 0 diff statements for COMMENT \"OLAP\" vs unset, got stmts=%v err=%v", stmts, err)
		}

		// OLAP -> "Clinical encounters"
		withComment, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_a.encounters (
    id VARCHAR(64) NOT NULL,
    code VARCHAR(32)
)
UNIQUE KEY(id)
COMMENT "Clinical encounters"
DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(withComment): %v", err)
		}
		for name, cur := range map[string]*doris.Schema{"from_OLAP": liveOLAP, "from_empty": unsetDesired} {
			stmts, err := doris.Diff(cur, withComment)
			if err != nil {
				t.Fatalf("%s Diff: %v", name, err)
			}
			if len(stmts) != 1 || stmts[0].Kind != doris.StmtAlterTableModifyComment {
				t.Fatalf("%s: expected 1 StmtAlterTableModifyComment, got %+v", name, stmts)
			}
			wantSQL := `ALTER TABLE internal.tenant_a.encounters MODIFY COMMENT "Clinical encounters";`
			if got := stmts[0].SQL(); got != wantSQL {
				t.Fatalf("%s SQL mismatch:\n got: %s\nwant: %s", name, got, wantSQL)
			}
			parsed, err := doris.ParseStatements(gotSQL(stmts))
			if err != nil {
				t.Fatalf("%s ParseStatements: %v", name, err)
			}
			replayed, err := doris.ReplayStatements(append([]doris.Statement{{Kind: doris.StmtCreateTable, Table: cur.Tables[0].Clone()}}, parsed...))
			if err != nil {
				t.Fatalf("%s ReplayStatements: %v", name, err)
			}
			if replayed.Tables[0].Comment != "Clinical encounters" {
				t.Fatalf("%s expected replayed table comment 'Clinical encounters', got %q", name, replayed.Tables[0].Comment)
			}
		}

		// "Old" -> ""
		oldComment := withComment.Clone()
		oldComment.Tables[0].Comment = "Old"
		stmts, err := doris.Diff(oldComment, unsetDesired)
		if err != nil {
			t.Fatalf("Diff(Old -> empty): %v", err)
		}
		if len(stmts) != 1 || stmts[0].Kind != doris.StmtAlterTableModifyComment {
			t.Fatalf("expected 1 StmtAlterTableModifyComment for clear, got %+v", stmts)
		}
		if got, want := stmts[0].SQL(), `ALTER TABLE internal.tenant_a.encounters MODIFY COMMENT "";`; got != want {
			t.Fatalf("clear SQL mismatch:\n got: %s\nwant: %s", got, want)
		}
		parsedClear, err := doris.ParseStatements(gotSQL(stmts))
		if err != nil {
			t.Fatalf("ParseStatements(clear): %v", err)
		}
		replayedClear, err := doris.ReplayStatements(append([]doris.Statement{{Kind: doris.StmtCreateTable, Table: oldComment.Tables[0].Clone()}}, parsedClear...))
		if err != nil {
			t.Fatalf("ReplayStatements(clear): %v", err)
		}
		if replayedClear.Tables[0].Comment != "" {
			t.Fatalf("expected cleared table comment, got %q", replayedClear.Tables[0].Comment)
		}
	})

	t.Run("iceberg_table_comment_diff_ignored_and_normalizer_safe", func(t *testing.T) {
		iceCur, err := doris.ParseSchema(`CREATE TABLE azra_lake.tenant_a.encounters (id VARCHAR(64)) ENGINE=iceberg COMMENT "Old";`)
		if err != nil {
			t.Fatalf("ParseSchema(iceCur): %v", err)
		}
		iceDes, err := doris.ParseSchema(`CREATE TABLE azra_lake.tenant_a.encounters (id VARCHAR(64)) ENGINE=iceberg COMMENT "New";`)
		if err != nil {
			t.Fatalf("ParseSchema(iceDes): %v", err)
		}
		if stmts, err := doris.Diff(iceCur, iceDes); err != nil || len(stmts) != 0 {
			t.Fatalf("expected 0 diff statements for Iceberg table comment change, got stmts=%+v err=%v", stmts, err)
		}

		raw := `ALTER TABLE azra_lake.tenant_a.encounters MODIFY COMMENT "Tinyint should stay untouched";`
		if got := doris.NormalizeIcebergCatalogDDL(raw, "azra_lake"); got != raw {
			t.Fatalf("expected NormalizeIcebergCatalogDDL to preserve MODIFY COMMENT:\n got: %s\nwant: %s", got, raw)
		}
	})

	t.Run("doris_column_comment_only_and_combined_with_type_widening", func(t *testing.T) {
		base, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_a.patients (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL COMMENT "Old MRN",
    age INT,
    note VARCHAR(64) COMMENT "Old note"
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(base): %v", err)
		}
		desired, err := doris.ParseSchema(`
CREATE TABLE internal.tenant_a.patients (
    id VARCHAR(64) NOT NULL COMMENT "Primary key",
    mrn VARCHAR(64) NOT NULL,
    age INT COMMENT "Patient age",
    note VARCHAR(256)
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4;`)
		if err != nil {
			t.Fatalf("ParseSchema(desired): %v", err)
		}

		stmts, err := doris.Diff(base, desired)
		if err != nil {
			t.Fatalf("Diff: %v", err)
		}
		if len(stmts) != 4 {
			t.Fatalf("expected 4 diff statements, got %d:\n%s", len(stmts), doris.FormatStatements(stmts))
		}

		// id (key col add comment), mrn (key col clear comment), age (non-key add comment), note (widen + clear comment)
		want := []struct {
			kind doris.StatementKind
			sql  string
		}{
			{doris.StmtAlterTableModifyColumnComment, `ALTER TABLE internal.tenant_a.patients MODIFY COLUMN id COMMENT "Primary key";`},
			{doris.StmtAlterTableModifyColumnComment, `ALTER TABLE internal.tenant_a.patients MODIFY COLUMN mrn COMMENT "";`},
			{doris.StmtAlterTableModifyColumnComment, `ALTER TABLE internal.tenant_a.patients MODIFY COLUMN age COMMENT "Patient age";`},
			{doris.StmtAlterTableModifyColumn, `ALTER TABLE internal.tenant_a.patients MODIFY COLUMN note VARCHAR(256) COMMENT "";`},
		}
		for i, w := range want {
			if stmts[i].Kind != w.kind || stmts[i].SQL() != w.sql {
				t.Errorf("stmt[%d] mismatch:\n got: (%s) %s\nwant: (%s) %s", i, stmts[i].Kind, stmts[i].SQL(), w.kind, w.sql)
			}
		}

		// Round-trip ParseStatements + Replay matches desired schema (0 diff)
		diffSQL := doris.FormatStatements(stmts)
		parsed, err := doris.ParseStatements(diffSQL)
		if err != nil {
			t.Fatalf("ParseStatements(diffSQL): %v\nSQL:\n%s", err, diffSQL)
		}
		replayInput := append([]doris.Statement{{Kind: doris.StmtCreateTable, Table: base.Tables[0].Clone()}}, parsed...)
		replayed, err := doris.ReplayStatements(replayInput)
		if err != nil {
			t.Fatalf("ReplayStatements: %v", err)
		}
		if rem, err := doris.Diff(replayed, desired); err != nil || len(rem) != 0 {
			t.Fatalf("expected 0 diff after replay, got err=%v stmts:\n%s", err, doris.FormatStatements(rem))
		}
	})

	t.Run("iceberg_column_comment_emits_full_modify_column", func(t *testing.T) {
		iceBase, err := doris.ParseSchema(`
CREATE TABLE azra_lake.tenant_a.patients (
    id VARCHAR(64),
    mrn VARCHAR(64) COMMENT "Old MRN",
    note VARCHAR(64) COMMENT "Updated soon"
) ENGINE=iceberg;`)
		if err != nil {
			t.Fatalf("ParseSchema(iceBase): %v", err)
		}
		iceDes, err := doris.ParseSchema(`
CREATE TABLE azra_lake.tenant_a.patients (
    id VARCHAR(64) COMMENT "Added",
    mrn VARCHAR(64),
    note VARCHAR(64) COMMENT "Updated"
) ENGINE=iceberg;`)
		if err != nil {
			t.Fatalf("ParseSchema(iceDes): %v", err)
		}

		stmts, err := doris.Diff(iceBase, iceDes)
		if err != nil {
			t.Fatalf("Diff: %v", err)
		}
		wantSQLs := []string{
			`ALTER TABLE azra_lake.tenant_a.patients MODIFY COLUMN id VARCHAR(64) COMMENT "Added";`,
			`ALTER TABLE azra_lake.tenant_a.patients MODIFY COLUMN mrn VARCHAR(64) COMMENT "";`,
			`ALTER TABLE azra_lake.tenant_a.patients MODIFY COLUMN note VARCHAR(64) COMMENT "Updated";`,
		}
		if len(stmts) != len(wantSQLs) {
			t.Fatalf("expected %d statements, got %d:\n%s", len(wantSQLs), len(stmts), doris.FormatStatements(stmts))
		}
		for i, want := range wantSQLs {
			if stmts[i].Kind != doris.StmtAlterTableModifyColumn {
				t.Errorf("stmt[%d] expected StmtAlterTableModifyColumn for Iceberg, got %s", i, stmts[i].Kind)
			}
			if got := stmts[i].SQL(); got != want {
				t.Errorf("stmt[%d] SQL mismatch:\n got: %s\nwant: %s", i, got, want)
			}
		}
	})

	t.Run("modify_comment_parse_and_sql_errors", func(t *testing.T) {
		for _, badSQL := range []string{
			`ALTER TABLE internal.t.p MODIFY COMMENT "ok" EXTRA;`,
			`ALTER TABLE internal.t.p MODIFY COMMENT "unterminated;`,
			`ALTER TABLE internal.t.p MODIFY COLUMN c COMMENT "ok" EXTRA;`,
			`ALTER TABLE internal.t.p MODIFY COLUMN c COMMENT "unterminated;`,
		} {
			if _, err := doris.ParseStatements(badSQL); err == nil {
				t.Errorf("expected parse error for %q", badSQL)
			}
		}

		// Statement.SQL() fallback for DropColumnName on StmtAlterTableModifyColumnComment
		st := doris.Statement{
			Kind:           doris.StmtAlterTableModifyColumnComment,
			TargetTable:    "internal.t.p",
			DropColumnName: "status",
			Comment:        "Lifecycle state",
		}
		if got, want := st.SQL(), `ALTER TABLE internal.t.p MODIFY COLUMN status COMMENT "Lifecycle state";`; got != want {
			t.Errorf("SQL() mismatch:\n got: %s\nwant: %s", got, want)
		}
		stReserved := doris.Statement{
			Kind:           doris.StmtAlterTableModifyColumnComment,
			TargetTable:    "internal.t.p",
			DropColumnName: "system",
			Comment:        "Coding system",
		}
		if got, want := stReserved.SQL(), "ALTER TABLE internal.t.p MODIFY COLUMN `system` COMMENT \"Coding system\";"; got != want {
			t.Errorf("reserved SQL() mismatch:\n got: %s\nwant: %s", got, want)
		}

		// ParseStatements -> FormatStatements preserves explicit empty COMMENT "" on full MODIFY COLUMN.
		rawClear := `ALTER TABLE db.t MODIFY COLUMN note VARCHAR(256) NULL COMMENT "";`
		parsedClear, err := doris.ParseStatements(rawClear)
		if err != nil {
			t.Fatalf("ParseStatements(rawClear): %v", err)
		}
		if len(parsedClear) != 1 || parsedClear[0].Kind != doris.StmtAlterTableModifyColumn {
			t.Fatalf("expected 1 StmtAlterTableModifyColumn, got %+v", parsedClear)
		}
		if !parsedClear[0].ClearComment {
			t.Fatalf("expected ClearComment=true for explicit COMMENT \"\", got %+v", parsedClear[0])
		}
		formattedClear := doris.FormatStatements(parsedClear)
		if !strings.Contains(formattedClear, `COMMENT ""`) {
			t.Fatalf("expected formatted SQL to preserve COMMENT \"\", got:\n%s", formattedClear)
		}
		if got, want := strings.TrimSpace(formattedClear), `ALTER TABLE db.t MODIFY COLUMN note VARCHAR(256) COMMENT "";`; got != want {
			t.Fatalf("formatted clear SQL mismatch:\n got: %s\nwant: %s", got, want)
		}
	})
}

func gotSQL(stmts []doris.Statement) string {
	return doris.FormatStatements(stmts)
}
