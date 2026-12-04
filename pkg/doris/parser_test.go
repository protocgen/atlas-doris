package doris_test

import (
	"strings"
	"testing"
	"testing/fstest"

	"github.com/protocgen/atlas-doris/pkg/doris"
	"github.com/protocgen/atlas-doris/pkg/migrate"
)

func TestParseAndReplayMaterializedViews(t *testing.T) {
	sqlText := `
CREATE DATABASE IF NOT EXISTS internal.tenant_${TENANT_SLUG};

CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL,
    code VARCHAR(32) NOT NULL
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS};

CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_${TENANT_SLUG}.mv_patient_conditions
BUILD IMMEDIATE
REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "grace_period" = "30"
)
AS
SELECT
    p.patient_id,
    p.code,
    t.description
FROM internal.tenant_${TENANT_SLUG}.patients p
JOIN internal.terminology.icd10_codes t ON p.code = t.code;
`

	stmts, err := doris.ParseStatements(sqlText)
	if err != nil {
		t.Fatalf("ParseStatements failed: %v", err)
	}
	if len(stmts) != 3 {
		t.Fatalf("expected 3 statements, got %d", len(stmts))
	}
	mvStmt := stmts[2]
	if mvStmt.Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("expected StmtCreateMaterializedView, got %s", mvStmt.Kind)
	}
	if mvStmt.View == nil {
		t.Fatalf("expected non-nil ViewDef on StmtCreateMaterializedView")
	}
	if !mvStmt.View.Materialized || !mvStmt.View.IfNotExists || mvStmt.View.OrReplace {
		t.Fatalf("unexpected ViewDef flags: materialized=%v ifNotExists=%v orReplace=%v",
			mvStmt.View.Materialized, mvStmt.View.IfNotExists, mvStmt.View.OrReplace)
	}
	if got := mvStmt.View.CanonicalName(); got != "internal.tenant_${TENANT_SLUG}.mv_patient_conditions" {
		t.Fatalf("unexpected CanonicalName: %q", got)
	}
	if !strings.HasPrefix(mvStmt.View.AsSQL, "SELECT") {
		t.Fatalf("expected AsSQL to start with SELECT, got %q", mvStmt.View.AsSQL)
	}

	// ReplayStatements constructs schema containing the MTMV
	schema, err := doris.ReplayStatements(stmts)
	if err != nil {
		t.Fatalf("ReplayStatements failed: %v", err)
	}
	if len(schema.Views) != 1 {
		t.Fatalf("expected 1 view in replayed schema, got %d", len(schema.Views))
	}
	vw, ok := schema.ViewByName("internal.tenant_${TENANT_SLUG}.mv_patient_conditions")
	if !ok {
		t.Fatalf("ViewByName failed to find mv_patient_conditions")
	}
	if !vw.Materialized {
		t.Fatalf("expected replayed ViewDef to preserve Materialized=true")
	}

	// Round-trip formatted SQL back through ParseStatements + ReplayStatements
	formatted := doris.FormatStatements(stmts)
	roundTripStmts, err := doris.ParseStatements(formatted)
	if err != nil {
		t.Fatalf("ParseStatements(formatted) failed: %v\nSQL:\n%s", err, formatted)
	}
	roundTripSchema, err := doris.ReplayStatements(roundTripStmts)
	if err != nil {
		t.Fatalf("ReplayStatements(roundTripStmts) failed: %v", err)
	}
	if len(roundTripSchema.Views) != 1 || roundTripSchema.Views[0].CanonicalName() != vw.CanonicalName() {
		t.Fatalf("round-trip schema view mismatch: %+v", roundTripSchema.Views)
	}
}

func TestMaterializedViewCreateAndDropLifecycle(t *testing.T) {
	// Test CREATE MATERIALIZED VIEW IF NOT EXISTS idempotency, overwrite without IF NOT EXISTS,
	// and DROP MATERIALIZED VIEW [IF EXISTS] in ReplayStatements / ApplyStatement.
	createFirst := `CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_duke.mv_rollup (
    patient_id COMMENT 'has AS keyword inside quotes'
)
BUILD IMMEDIATE
REFRESH COMPLETE ON MANUAL
PARTITION BY (DATE_TRUNC(created_at, 'day'))
DISTRIBUTED BY RANDOM BUCKETS 4
PROPERTIES ("note" = "AS inside property")
AS
WITH base AS (SELECT patient_id, 1 AS cnt FROM internal.tenant_duke.patients)
SELECT patient_id, SUM(cnt) AS total FROM base GROUP BY patient_id;`

	createSecondNoop := `CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_duke.mv_rollup AS SELECT 2 AS replaced;`
	createOverwrite := `CREATE MATERIALIZED VIEW internal.tenant_duke.mv_rollup AS SELECT 3 AS overwritten;`
	dropStmtSQL := `DROP MATERIALIZED VIEW internal.tenant_duke.mv_rollup;`
	dropIfExistsSQL := `DROP MATERIALIZED VIEW IF EXISTS internal.tenant_duke.mv_rollup;`

	stmts, err := doris.ParseStatements(createFirst + "\n" + createSecondNoop)
	if err != nil {
		t.Fatalf("ParseStatements failed: %v", err)
	}
	schema, err := doris.ReplayStatements(stmts)
	if err != nil {
		t.Fatalf("ReplayStatements failed: %v", err)
	}
	if len(schema.Views) != 1 || !strings.Contains(schema.Views[0].AsSQL, "WITH base AS") {
		t.Fatalf("IF NOT EXISTS should preserve original MTMV definition, got: %+v", schema.Views)
	}

	// Overwrite without IF NOT EXISTS replaces the existing MTMV
	overwriteStmts, err := doris.ParseStatements(createOverwrite)
	if err != nil {
		t.Fatalf("ParseStatements(overwrite) failed: %v", err)
	}
	if err := doris.ApplyStatement(schema, overwriteStmts[0]); err != nil {
		t.Fatalf("ApplyStatement(overwrite) failed: %v", err)
	}
	if len(schema.Views) != 1 || !strings.Contains(schema.Views[0].AsSQL, "SELECT 3 AS overwritten") {
		t.Fatalf("CREATE MATERIALIZED VIEW without IF NOT EXISTS should replace existing, got: %+v", schema.Views)
	}

	// DROP MATERIALIZED VIEW removes the view from Schema
	dropStmts, err := doris.ParseStatements(dropStmtSQL)
	if err != nil {
		t.Fatalf("ParseStatements(drop) failed: %v", err)
	}
	if dropStmts[0].Kind != doris.StmtDropMaterializedView || dropStmts[0].IfExists {
		t.Fatalf("unexpected drop statement metadata: %+v", dropStmts[0])
	}
	if gotSQL := dropStmts[0].SQL(); gotSQL != "DROP MATERIALIZED VIEW internal.tenant_duke.mv_rollup;" {
		t.Fatalf("unexpected Statement.SQL() for DROP MATERIALIZED VIEW: %q", gotSQL)
	}
	if err := doris.ApplyStatement(schema, dropStmts[0]); err != nil {
		t.Fatalf("ApplyStatement(drop) failed: %v", err)
	}
	if len(schema.Views) != 0 {
		t.Fatalf("expected 0 views after DROP MATERIALIZED VIEW, got %d", len(schema.Views))
	}

	// Dropping again without IF EXISTS must error
	if err := doris.ApplyStatement(schema, dropStmts[0]); err == nil {
		t.Fatalf("expected error dropping missing MTMV without IF EXISTS")
	}

	// DROP MATERIALIZED VIEW IF EXISTS on missing target must succeed as a no-op
	dropIfExistsStmts, err := doris.ParseStatements(dropIfExistsSQL)
	if err != nil {
		t.Fatalf("ParseStatements(drop if exists) failed: %v", err)
	}
	if !dropIfExistsStmts[0].IfExists {
		t.Fatalf("expected IfExists=true on DROP MATERIALIZED VIEW IF EXISTS")
	}
	if gotSQL := dropIfExistsStmts[0].SQL(); gotSQL != "DROP MATERIALIZED VIEW IF EXISTS internal.tenant_duke.mv_rollup;" {
		t.Fatalf("unexpected Statement.SQL() for DROP MATERIALIZED VIEW IF EXISTS: %q", gotSQL)
	}
	if err := doris.ApplyStatement(schema, dropIfExistsStmts[0]); err != nil {
		t.Fatalf("ApplyStatement(drop if exists) failed: %v", err)
	}

	// Catalog-normalized lookup key match (internal.db.mv == db.mv)
	shortCreate, err := doris.ParseStatements("CREATE MATERIALIZED VIEW db1.mv_short AS SELECT 1;")
	if err != nil {
		t.Fatalf("ParseStatements(shortCreate) failed: %v", err)
	}
	qualifiedDrop, err := doris.ParseStatements("DROP MATERIALIZED VIEW internal.db1.mv_short;")
	if err != nil {
		t.Fatalf("ParseStatements(qualifiedDrop) failed: %v", err)
	}
	sCatalog, err := doris.ReplayStatements(append(shortCreate, qualifiedDrop...))
	if err != nil {
		t.Fatalf("ReplayStatements(catalog normalized drop) failed: %v", err)
	}
	if len(sCatalog.Views) != 0 {
		t.Fatalf("expected 0 views after catalog-normalized drop, got %d", len(sCatalog.Views))
	}
}

func TestMaterializedViewFormatDiffAndLintDir(t *testing.T) {
	// FormatView without RawSQL renders CREATE MATERIALIZED VIEW [IF NOT EXISTS]
	mvNoRaw := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_a",
		Materialized: true,
		IfNotExists:  true,
		AsSQL:        "SELECT 1",
	}
	wantFormatted := "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_a AS\nSELECT 1;"
	if got := doris.FormatView(mvNoRaw); got != wantFormatted {
		t.Errorf("FormatView(mvNoRaw):\ngot:  %s\nwant: %s", got, wantFormatted)
	}

	// Diff generates DROP MATERIALIZED VIEW IF EXISTS + CREATE MATERIALIZED VIEW when MTMV changes
	current := &doris.Schema{Views: []*doris.ViewDef{mvNoRaw.Clone()}}
	desiredMV := mvNoRaw.Clone()
	desiredMV.AsSQL = "SELECT 2"
	desired := &doris.Schema{Views: []*doris.ViewDef{desiredMV}}
	diffStmts, err := doris.Diff(current, desired)
	if err != nil {
		t.Fatalf("Diff failed: %v", err)
	}
	if len(diffStmts) != 2 || diffStmts[0].Kind != doris.StmtDropMaterializedView || diffStmts[1].Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("unexpected diff statements for updated MTMV: %+v", diffStmts)
	}

	// LintFS handles migrations containing CREATE MATERIALIZED VIEW and DROP MATERIALIZED VIEW cleanly
	fsys := fstest.MapFS{
		"20261204000001_init.sql": &fstest.MapFile{Data: []byte(`
CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;

CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_${TENANT_SLUG}.mv_patient_terms
BUILD IMMEDIATE
REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES ("grace_period" = "30")
AS
SELECT p.patient_id, t.description
FROM internal.tenant_${TENANT_SLUG}.patients p
JOIN internal.terminology.icd10_codes t ON p.patient_id = t.code;
`)},
		"20261204000002_drop_mv.sql": &fstest.MapFile{Data: []byte(`
DROP MATERIALIZED VIEW IF EXISTS internal.tenant_${TENANT_SLUG}.mv_patient_terms;
`)},
	}
	violations, err := migrate.LintFS(fsys, nil, doris.LintOptions{})
	if err != nil {
		t.Fatalf("LintFS failed: %v", err)
	}
	if len(violations) != 0 {
		t.Fatalf("expected 0 lint violations, got: %v", violations)
	}
}

func TestMaterializedViewParserErrors(t *testing.T) {
	badSQLs := []struct {
		name string
		sql  string
	}{
		{"create_mv_missing_name", "CREATE MATERIALIZED VIEW AS SELECT 1;"},
		{"create_mv_invalid_name", "CREATE MATERIALIZED VIEW bad-name AS SELECT 1;"},
		{"create_mv_missing_as", "CREATE MATERIALIZED VIEW internal.db.mv BUILD IMMEDIATE;"},
		{"create_mv_as_only_in_parens", "CREATE MATERIALIZED VIEW internal.db.mv PROPERTIES (\"k\" = \"AS\") BUILD IMMEDIATE;"},
		{"create_mv_empty_query", "CREATE MATERIALIZED VIEW internal.db.mv BUILD IMMEDIATE AS ;"},
		{"drop_mv_missing_name", "DROP MATERIALIZED VIEW;"},
		{"drop_mv_if_exists_missing_name", "DROP MATERIALIZED VIEW IF EXISTS;"},
		{"drop_mv_invalid_name", "DROP MATERIALIZED VIEW a.b.c.d;"},
	}
	for _, tc := range badSQLs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := doris.ParseStatements(tc.sql); err == nil {
				t.Errorf("expected ParseStatements to reject %q", tc.sql)
			}
		})
	}

	// Nil ViewDef in ApplyStatement
	if err := doris.ApplyStatement(doris.NewSchema(), doris.Statement{Kind: doris.StmtCreateMaterializedView}); err == nil {
		t.Errorf("expected ApplyStatement with nil ViewDef on StmtCreateMaterializedView to fail")
	}
}
