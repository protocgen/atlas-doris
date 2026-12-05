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
	if _, err := doris.ParseStatements("DROP VIEW;"); err == nil {
		t.Errorf("expected ParseStatements to reject DROP VIEW without name")
	}
}

func TestDropViewAndMaterializedViewDiffConversions(t *testing.T) {
	// 1. DROP VIEW [IF EXISTS] parse, SQL(), and ApplyStatement / ReplayStatements
	dropViewSQL := "DROP VIEW internal.tenant_a.v_demo;"
	dropViewIfExistsSQL := "DROP VIEW IF EXISTS internal.tenant_a.v_demo;"
	createViewSQL := "CREATE OR REPLACE VIEW internal.tenant_a.v_demo AS SELECT 1;"

	createStmts, err := doris.ParseStatements(createViewSQL)
	if err != nil {
		t.Fatalf("ParseStatements(createViewSQL): %v", err)
	}
	dropStmts, err := doris.ParseStatements(dropViewSQL)
	if err != nil {
		t.Fatalf("ParseStatements(dropViewSQL): %v", err)
	}
	if dropStmts[0].Kind != doris.StmtDropView || dropStmts[0].IfExists {
		t.Fatalf("unexpected DROP VIEW statement metadata: %+v", dropStmts[0])
	}
	if got := dropStmts[0].SQL(); got != dropViewSQL {
		t.Fatalf("Statement.SQL() = %q, want %q", got, dropViewSQL)
	}
	dropIfExistsStmts, err := doris.ParseStatements(dropViewIfExistsSQL)
	if err != nil {
		t.Fatalf("ParseStatements(dropViewIfExistsSQL): %v", err)
	}
	if !dropIfExistsStmts[0].IfExists || dropIfExistsStmts[0].SQL() != dropViewIfExistsSQL {
		t.Fatalf("unexpected DROP VIEW IF EXISTS statement: %+v", dropIfExistsStmts[0])
	}

	s, err := doris.ReplayStatements(append(createStmts, dropStmts...))
	if err != nil {
		t.Fatalf("ReplayStatements(create + drop view): %v", err)
	}
	if len(s.Views) != 0 {
		t.Fatalf("expected 0 views after DROP VIEW, got %d", len(s.Views))
	}
	if err := doris.ApplyStatement(s, dropStmts[0]); err == nil {
		t.Fatalf("expected DROP VIEW without IF EXISTS on missing view to fail")
	}
	if err := doris.ApplyStatement(s, dropIfExistsStmts[0]); err != nil {
		t.Fatalf("expected DROP VIEW IF EXISTS on missing view to succeed, got: %v", err)
	}

	// 2. VIEW -> MTMV conversion with identical AsSQL emits DROP VIEW IF EXISTS + CREATE MATERIALIZED VIEW
	ordinaryView := &doris.ViewDef{
		Catalog:  "internal",
		Database: "tenant_a",
		Name:     "v_conv",
		AsSQL:    "SELECT id FROM internal.tenant_a.patients",
	}
	mtmvSameSelect := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "v_conv",
		Materialized: true,
		IfNotExists:  true,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients",
		RawSQL:       "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.v_conv BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE AS SELECT id FROM internal.tenant_a.patients;",
	}
	convToMTMV, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{ordinaryView}}, &doris.Schema{Views: []*doris.ViewDef{mtmvSameSelect}})
	if err != nil {
		t.Fatalf("Diff(VIEW -> MTMV): %v", err)
	}
	if len(convToMTMV) != 2 || convToMTMV[0].Kind != doris.StmtDropView || !convToMTMV[0].IfExists || convToMTMV[1].Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("expected DROP VIEW IF EXISTS + CREATE MATERIALIZED VIEW, got: %+v", convToMTMV)
	}
	// Replay the diff SQL onto current schema and confirm it parses and converts cleanly
	convSchema := &doris.Schema{Views: []*doris.ViewDef{ordinaryView.Clone()}}
	convParsed, err := doris.ParseStatements(doris.FormatStatements(convToMTMV))
	if err != nil {
		t.Fatalf("ParseStatements(VIEW -> MTMV diff): %v", err)
	}
	for _, st := range convParsed {
		if err := doris.ApplyStatement(convSchema, st); err != nil {
			t.Fatalf("ApplyStatement(VIEW -> MTMV diff): %v", err)
		}
	}
	if len(convSchema.Views) != 1 || !convSchema.Views[0].Materialized {
		t.Fatalf("expected converted view to be materialized, got: %+v", convSchema.Views)
	}

	// 3. MTMV -> VIEW conversion with identical AsSQL emits DROP MATERIALIZED VIEW IF EXISTS + CREATE OR REPLACE VIEW
	convToView, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{mtmvSameSelect}}, &doris.Schema{Views: []*doris.ViewDef{ordinaryView}})
	if err != nil {
		t.Fatalf("Diff(MTMV -> VIEW): %v", err)
	}
	if len(convToView) != 2 || convToView[0].Kind != doris.StmtDropMaterializedView || !convToView[0].IfExists || convToView[1].Kind != doris.StmtCreateOrReplaceView {
		t.Fatalf("expected DROP MATERIALIZED VIEW IF EXISTS + CREATE OR REPLACE VIEW, got: %+v", convToView)
	}

	// 4. MTMV REFRESH schedule change with identical SELECT emits DROP MATERIALIZED VIEW IF EXISTS + CREATE MATERIALIZED VIEW;
	// identical MTMV emits 0 statements.
	mtmvEvery10 := mtmvSameSelect.Clone()
	mtmvEvery10.RawSQL = "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.v_conv BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 10 MINUTE AS SELECT id FROM internal.tenant_a.patients;"
	schedChange, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{mtmvSameSelect}}, &doris.Schema{Views: []*doris.ViewDef{mtmvEvery10}})
	if err != nil {
		t.Fatalf("Diff(MTMV schedule change): %v", err)
	}
	if len(schedChange) != 2 || schedChange[0].Kind != doris.StmtDropMaterializedView || schedChange[1].Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("expected DROP MATERIALIZED VIEW IF EXISTS + CREATE MATERIALIZED VIEW on schedule change, got: %+v", schedChange)
	}

	mtmvWhitespaceDiff := mtmvSameSelect.Clone()
	mtmvWhitespaceDiff.RawSQL = "  CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.v_conv\n  BUILD IMMEDIATE\n  REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE\n  AS\n  SELECT id FROM internal.tenant_a.patients  "
	noChange, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{mtmvSameSelect}}, &doris.Schema{Views: []*doris.ViewDef{mtmvWhitespaceDiff}})
	if err != nil {
		t.Fatalf("Diff(identical MTMV): %v", err)
	}
	if len(noChange) != 0 {
		t.Fatalf("expected 0 statements for identical MTMV, got: %+v", noChange)
	}
}

func TestHCLRawSQLOnlyMTMVReplayIdempotency(t *testing.T) {
	hclDoc := `
schema "tenant_a" {}

view "mv_patient_terms" {
  schema = schema.tenant_a
  materialized = true
  raw_sql = "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_patient_terms BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE DISTRIBUTED BY HASH(patient_id) BUCKETS 4 AS SELECT p.patient_id, t.code FROM internal.tenant_a.patients p JOIN internal.terminology.icd10_codes t ON p.code = t.code;"
}
`
	desired, err := doris.ParseHCL(hclDoc)
	if err != nil {
		t.Fatalf("ParseHCL failed: %v", err)
	}
	if len(desired.Views) != 1 {
		t.Fatalf("expected 1 view from HCL, got %d", len(desired.Views))
	}
	if desired.Views[0].AsSQL == "" {
		t.Fatalf("expected AsSQL to be populated from raw_sql")
	}
	if !desired.Views[0].Materialized || desired.Views[0].Database != "tenant_a" || desired.Views[0].Name != "mv_patient_terms" {
		t.Fatalf("unexpected HCL view metadata: %+v", desired.Views[0])
	}

	// First diff from empty schema emits CREATE MATERIALIZED VIEW
	firstDiff, err := doris.Diff(doris.NewSchema(), desired)
	if err != nil {
		t.Fatalf("first Diff failed: %v", err)
	}
	if len(firstDiff) != 2 || firstDiff[1].Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("expected CREATE DATABASE + CREATE MATERIALIZED VIEW, got: %+v", firstDiff)
	}

	// Parse & apply generated SQL back into current schema
	generatedSQL := doris.FormatStatements(firstDiff)
	parsedStmts, err := doris.ParseStatements(generatedSQL)
	if err != nil {
		t.Fatalf("ParseStatements(generatedSQL) failed: %v\nSQL:\n%s", err, generatedSQL)
	}
	current, err := doris.ReplayStatements(parsedStmts)
	if err != nil {
		t.Fatalf("ReplayStatements(parsedStmts) failed: %v", err)
	}

	// Second diff must produce 0 statements (idempotent!)
	secondDiff, err := doris.Diff(current, desired)
	if err != nil {
		t.Fatalf("second Diff failed: %v", err)
	}
	if len(secondDiff) != 0 {
		t.Fatalf("expected 0 diff statements on replay idempotency, got: %+v", secondDiff)
	}
}

func TestMTMVEqualityAndHCLAsAuthoritative(t *testing.T) {
	// 1. MTMVs differing only by IF NOT EXISTS diff to 0 statements
	mtmvWithINE := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_ine",
		Materialized: true,
		IfNotExists:  true,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients",
		RawSQL:       "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_ine BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE AS SELECT id FROM internal.tenant_a.patients;",
	}
	mtmvWithoutINE := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_ine",
		Materialized: true,
		IfNotExists:  false,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients",
		RawSQL:       "CREATE MATERIALIZED VIEW internal.tenant_a.mv_ine BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE AS SELECT id FROM internal.tenant_a.patients;",
	}
	ineDiff, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{mtmvWithINE}}, &doris.Schema{Views: []*doris.ViewDef{mtmvWithoutINE}})
	if err != nil {
		t.Fatalf("Diff(IF NOT EXISTS): %v", err)
	}
	if len(ineDiff) != 0 {
		t.Fatalf("expected 0 statements when MTMVs differ only by IF NOT EXISTS, got: %+v", ineDiff)
	}

	// 2. MTMVs differing only by string literal internal whitespace emit a migration
	mtmvLitTwoSpaces := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_lit",
		Materialized: true,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients WHERE code = 'A  B'",
		RawSQL:       "CREATE MATERIALIZED VIEW internal.tenant_a.mv_lit BUILD IMMEDIATE REFRESH AUTO ON MANUAL AS SELECT id FROM internal.tenant_a.patients WHERE code = 'A  B';",
	}
	mtmvLitOneSpace := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_lit",
		Materialized: true,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients WHERE code = 'A B'",
		RawSQL:       "CREATE MATERIALIZED VIEW internal.tenant_a.mv_lit BUILD IMMEDIATE REFRESH AUTO ON MANUAL AS SELECT id FROM internal.tenant_a.patients WHERE code = 'A B';",
	}
	litDiff, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{mtmvLitTwoSpaces}}, &doris.Schema{Views: []*doris.ViewDef{mtmvLitOneSpace}})
	if err != nil {
		t.Fatalf("Diff(literal whitespace): %v", err)
	}
	if len(litDiff) != 2 || litDiff[0].Kind != doris.StmtDropMaterializedView || litDiff[1].Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("expected DROP + CREATE MATERIALIZED VIEW when literal whitespace differs, got: %+v", litDiff)
	}

	// 3. HCL view with both `as` and `raw_sql` where `as` is edited produces a diff and preserves MTMV header
	currentHCL := `
schema "tenant_a" {}

view "mv_edited" {
  schema = schema.tenant_a
  materialized = true
  as = "SELECT id FROM internal.tenant_a.patients WHERE active = 1"
  raw_sql = "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_edited BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE DISTRIBUTED BY HASH(id) BUCKETS 4 AS SELECT id FROM internal.tenant_a.patients WHERE active = 1;"
}
`
	desiredEditedHCL := `
schema "tenant_a" {}

view "mv_edited" {
  schema = schema.tenant_a
  materialized = true
  as = "SELECT id, code FROM internal.tenant_a.patients WHERE active = 1"
  raw_sql = "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_edited BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE DISTRIBUTED BY HASH(id) BUCKETS 4 AS SELECT id FROM internal.tenant_a.patients WHERE active = 1;"
}
`
	curSchema, err := doris.ParseHCL(currentHCL)
	if err != nil {
		t.Fatalf("ParseHCL(currentHCL): %v", err)
	}
	desSchema, err := doris.ParseHCL(desiredEditedHCL)
	if err != nil {
		t.Fatalf("ParseHCL(desiredEditedHCL): %v", err)
	}
	rendered := doris.FormatView(desSchema.Views[0])
	if !strings.Contains(rendered, "BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE DISTRIBUTED BY HASH(id) BUCKETS 4") {
		t.Fatalf("expected FormatView to preserve MTMV header clauses:\n%s", rendered)
	}
	if !strings.Contains(rendered, "SELECT id, code FROM internal.tenant_a.patients WHERE active = 1") {
		t.Fatalf("expected FormatView to render edited `as` query:\n%s", rendered)
	}
	editedDiff, err := doris.Diff(curSchema, desSchema)
	if err != nil {
		t.Fatalf("Diff(edited `as`): %v", err)
	}
	if len(editedDiff) != 2 || editedDiff[0].Kind != doris.StmtDropMaterializedView || editedDiff[1].Kind != doris.StmtCreateMaterializedView {
		t.Fatalf("expected DROP + CREATE MATERIALIZED VIEW when HCL `as` is edited, got: %+v", editedDiff)
	}
}

func TestDropKindCheckAndAlterMaterializedView(t *testing.T) {
	setupSQL := `
CREATE OR REPLACE VIEW internal.tenant_a.vw_only AS SELECT 1;
CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_only BUILD IMMEDIATE REFRESH AUTO ON MANUAL AS SELECT 1;
`
	stmts, err := doris.ParseStatements(setupSQL)
	if err != nil {
		t.Fatalf("ParseStatements(setupSQL): %v", err)
	}
	s, err := doris.ReplayStatements(stmts)
	if err != nil {
		t.Fatalf("ReplayStatements(setupSQL): %v", err)
	}

	// Kind mismatches must error even when IF EXISTS is set
	mismatchDrops := []string{
		"DROP MATERIALIZED VIEW internal.tenant_a.vw_only;",
		"DROP MATERIALIZED VIEW IF EXISTS internal.tenant_a.vw_only;",
		"DROP VIEW internal.tenant_a.mv_only;",
		"DROP VIEW IF EXISTS internal.tenant_a.mv_only;",
	}
	for _, sql := range mismatchDrops {
		parsed, err := doris.ParseStatements(sql)
		if err != nil {
			t.Fatalf("ParseStatements(%q): %v", sql, err)
		}
		if err := doris.ApplyStatement(s.Clone(), parsed[0]); err == nil {
			t.Errorf("expected ApplyStatement(%q) to fail on view kind mismatch", sql)
		}
	}

	// IF EXISTS on missing view/MTMV remains a no-op
	for _, missingNoop := range []string{
		"DROP VIEW IF EXISTS internal.tenant_a.no_such_view;",
		"DROP MATERIALIZED VIEW IF EXISTS internal.tenant_a.no_such_mv;",
	} {
		parsed, err := doris.ParseStatements(missingNoop)
		if err != nil {
			t.Fatalf("ParseStatements(%q): %v", missingNoop, err)
		}
		if err := doris.ApplyStatement(s.Clone(), parsed[0]); err != nil {
			t.Errorf("expected %q to succeed as no-op, got: %v", missingNoop, err)
		}
	}

	// ALTER MATERIALIZED VIEW ... REFRESH AUTO and SET (...) succeed on existing MTMV
	for _, validAlter := range []string{
		"ALTER MATERIALIZED VIEW internal.tenant_a.mv_only REFRESH AUTO;",
		`ALTER MATERIALIZED VIEW internal.tenant_a.mv_only SET ("grace_period" = "10");`,
	} {
		parsed, err := doris.ParseStatements(validAlter)
		if err != nil {
			t.Fatalf("ParseStatements(%q): %v", validAlter, err)
		}
		if len(parsed) != 1 || parsed[0].Kind != doris.StmtAlterMaterializedView {
			t.Fatalf("expected StmtAlterMaterializedView for %q, got: %+v", validAlter, parsed)
		}
		if gotSQL := parsed[0].SQL(); gotSQL != validAlter {
			t.Fatalf("Statement.SQL() = %q, want %q", gotSQL, validAlter)
		}
		if err := doris.ApplyStatement(s, parsed[0]); err != nil {
			t.Errorf("expected ApplyStatement(%q) on existing MTMV to succeed, got: %v", validAlter, err)
		}
	}

	// ALTER MATERIALIZED VIEW fails on missing target or ordinary view
	for _, badAlter := range []string{
		"ALTER MATERIALIZED VIEW internal.tenant_a.no_such_mv REFRESH AUTO;",
		"ALTER MATERIALIZED VIEW internal.tenant_a.vw_only REFRESH AUTO;",
	} {
		parsed, err := doris.ParseStatements(badAlter)
		if err != nil {
			t.Fatalf("ParseStatements(%q): %v", badAlter, err)
		}
		if err := doris.ApplyStatement(s, parsed[0]); err == nil {
			t.Errorf("expected ApplyStatement(%q) to fail", badAlter)
		}
	}
	if _, err := doris.ParseStatements("ALTER MATERIALIZED VIEW internal.tenant_a.mv_only;"); err == nil {
		t.Errorf("expected ALTER MATERIALIZED VIEW missing action to fail parsing")
	}
}

func TestMTMVCoverageEdgeCases(t *testing.T) {
	// Quote-aware whitespace normalization across double quotes, backticks, escapes, and empty SQL
	for _, tc := range []struct {
		name string
		sqlA string
		sqlB string
	}{
		{
			name: "double_quoted_literal_and_escapes",
			sqlA: `SELECT "A  B", "x\"y", "p""q" FROM internal.tenant_a.t`,
			sqlB: `SELECT "A B", "x\"y", "p""q" FROM internal.tenant_a.t`,
		},
		{
			name: "backtick_quoted_ident_and_escape",
			sqlA: "SELECT `col  one`, `a``b` FROM internal.tenant_a.t",
			sqlB: "SELECT `col one`, `a``b` FROM internal.tenant_a.t",
		},
		{
			name: "single_quoted_escapes",
			sqlA: `SELECT 'A  B', 'x\'y', 'p''q' FROM internal.tenant_a.t`,
			sqlB: `SELECT 'A B', 'x\'y', 'p''q' FROM internal.tenant_a.t`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &doris.ViewDef{Catalog: "internal", Database: "tenant_a", Name: "mv_q", Materialized: true, AsSQL: tc.sqlA, RawSQL: "CREATE MATERIALIZED VIEW internal.tenant_a.mv_q AS " + tc.sqlA + ";"}
			b := &doris.ViewDef{Catalog: "internal", Database: "tenant_a", Name: "mv_q", Materialized: true, AsSQL: tc.sqlB, RawSQL: "CREATE MATERIALIZED VIEW internal.tenant_a.mv_q AS " + tc.sqlB + ";"}
			diff, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{a}}, &doris.Schema{Views: []*doris.ViewDef{b}})
			if err != nil {
				t.Fatalf("Diff failed: %v", err)
			}
			if len(diff) != 2 {
				t.Fatalf("expected 2 diff statements when quoted whitespace differs, got %d", len(diff))
			}
		})
	}

	// Empty AsSQL & RawSQL-only FormatView branch
	emptyAsView := &doris.ViewDef{Catalog: "internal", Database: "tenant_a", Name: "mv_raw", Materialized: true, RawSQL: "CREATE MATERIALIZED VIEW internal.tenant_a.mv_raw AS SELECT 1"}
	if got := doris.FormatView(emptyAsView); got != "CREATE MATERIALIZED VIEW internal.tenant_a.mv_raw AS SELECT 1;" {
		t.Errorf("unexpected FormatView for RawSQL-only ViewDef: %q", got)
	}
	diffSameRaw, err := doris.Diff(
		&doris.Schema{Views: []*doris.ViewDef{emptyAsView}},
		&doris.Schema{Views: []*doris.ViewDef{{Catalog: "internal", Database: "tenant_a", Name: "mv_raw", Materialized: true, RawSQL: "CREATE MATERIALIZED VIEW internal.tenant_a.mv_raw AS SELECT 1;"}}},
	)
	if err != nil || len(diffSameRaw) != 0 {
		t.Fatalf("expected 0 diff statements for identical RawSQL-only MTMVs, got len=%d err=%v", len(diffSameRaw), err)
	}

	// FormatView fallback when RawSQL lacks top-level AS (or has unterminated block comment) + View IF NOT EXISTS
	for _, tc := range []struct {
		name string
		view *doris.ViewDef
		want string
	}{
		{
			name: "raw_without_top_level_as_ordinary_if_not_exists",
			view: &doris.ViewDef{Catalog: "internal", Database: "tenant_a", Name: "v_fb", IfNotExists: true, AsSQL: "SELECT 1", RawSQL: "CREATE VIEW internal.tenant_a.v_fb"},
			want: "CREATE VIEW IF NOT EXISTS internal.tenant_a.v_fb AS\nSELECT 1;",
		},
		{
			name: "raw_with_unterminated_block_comment_fallback",
			view: &doris.ViewDef{Catalog: "internal", Database: "tenant_a", Name: "mv_fb", Materialized: true, IfNotExists: true, AsSQL: "SELECT 1", RawSQL: "CREATE MATERIALIZED VIEW internal.tenant_a.mv_fb /* unclosed"},
			want: "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_fb AS\nSELECT 1;",
		},
		{
			name: "raw_with_comments_quotes_backticks_and_vars_before_as",
			view: &doris.ViewDef{
				Catalog:      "internal",
				Database:     "tenant_a",
				Name:         "mv_hdr",
				Materialized: true,
				AsSQL:        "SELECT 2",
				RawSQL: "CREATE MATERIALIZED VIEW internal.tenant_a.mv_hdr\n" +
					"-- line AS comment\n" +
					"# hash AS comment\n" +
					"/* block AS comment */ COMMENT 'a\\'b''c AS'\n" +
					"PROPERTIES (\"k\\\"1\" = \"v\"\"2 AS\", \"`col``AS`\" = \"x\")\n" +
					"DISTRIBUTED BY HASH(`col``1`) BUCKETS ${TENANT_BUCKETS} REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE\n" +
					"AS SELECT 1;",
			},
			want: "SELECT 2;",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := doris.FormatView(tc.view)
			if !strings.Contains(got, tc.want) {
				t.Errorf("FormatView mismatch:\ngot:  %q\nwant substring: %q", got, tc.want)
			}
		})
	}

	// StmtAlterMaterializedView.SQL() without trailing semicolon, and parseAlterMaterializedView error cases
	alterNoSemi := doris.Statement{
		Kind:        doris.StmtAlterMaterializedView,
		TargetTable: "internal.tenant_a.mv_hdr",
		RawSQL:      "ALTER MATERIALIZED VIEW internal.tenant_a.mv_hdr REFRESH AUTO",
	}
	if got := alterNoSemi.SQL(); got != "ALTER MATERIALIZED VIEW internal.tenant_a.mv_hdr REFRESH AUTO;" {
		t.Errorf("StmtAlterMaterializedView.SQL() = %q", got)
	}
	for _, bad := range []string{
		"ALTER MATERIALIZED VIEW bad-name REFRESH AUTO;",
		"ALTER MATERIALIZED VIEW a.b.c.d REFRESH AUTO;",
	} {
		if _, err := doris.ParseStatements(bad); err == nil {
			t.Errorf("expected ParseStatements(%q) to fail", bad)
		}
	}

	// FormatViewHCL and parseHCLViewBlock with materialized = true and invalid boolean
	mvHCL := doris.FormatViewHCL(&doris.ViewDef{
		Catalog:      "azra_lake",
		Database:     "tenant_${TENANT_SLUG}",
		Name:         "mv_hcl",
		Materialized: true,
		AsSQL:        "SELECT 1",
		RawSQL:       "CREATE MATERIALIZED VIEW azra_lake.tenant_${TENANT_SLUG}.mv_hcl AS SELECT 1;",
	})
	if !strings.Contains(mvHCL, "materialized = true") {
		t.Errorf("expected FormatViewHCL to emit materialized = true:\n%s", mvHCL)
	}
	if _, err := doris.ParseHCL("view \"v_bad\" {\n  materialized = not_a_bool\n  as = \"SELECT 1\"\n}\n"); err == nil {
		t.Errorf("expected ParseHCL with non-boolean materialized to fail")
	}

	// dropViewByTarget missing target without IF EXISTS for both DROP VIEW and DROP MATERIALIZED VIEW
	for _, dropMissing := range []string{
		"DROP VIEW internal.tenant_a.missing_v;",
		"DROP MATERIALIZED VIEW internal.tenant_a.missing_mv;",
	} {
		parsed, err := doris.ParseStatements(dropMissing)
		if err != nil {
			t.Fatalf("ParseStatements(%q): %v", dropMissing, err)
		}
		if err := doris.ApplyStatement(doris.NewSchema(), parsed[0]); err == nil {
			t.Errorf("expected ApplyStatement(%q) on empty schema to fail", dropMissing)
		}
	}
}

func TestMTMVFollowUpFixes(t *testing.T) {
	// 1. Diff with internal.tenant_a.mv vs tenant_a.mv (same options + query) produces 0 statements
	mvQualified := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_norm",
		Materialized: true,
		IfNotExists:  true,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients",
		RawSQL:       "CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_norm BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE AS SELECT id FROM internal.tenant_a.patients;",
	}
	mvUnqualified := &doris.ViewDef{
		Database:     "tenant_a",
		Name:         "mv_norm",
		Materialized: true,
		AsSQL:        "SELECT id FROM internal.tenant_a.patients",
		RawSQL:       "CREATE MATERIALIZED VIEW tenant_a.mv_norm BUILD IMMEDIATE REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE AS SELECT id FROM internal.tenant_a.patients;",
	}
	diffNorm, err := doris.Diff(&doris.Schema{Views: []*doris.ViewDef{mvQualified}}, &doris.Schema{Views: []*doris.ViewDef{mvUnqualified}})
	if err != nil {
		t.Fatalf("Diff(qualified vs unqualified MTMV): %v", err)
	}
	if len(diffNorm) != 0 {
		t.Fatalf("expected 0 diff statements for internal.tenant_a.mv vs tenant_a.mv, got: %+v", diffNorm)
	}

	// 2. FormatView with `-- header comment\n` right before AS + edited AsSQL emits `\nAS\n` and round-trips
	mvHeaderComment := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_cmt",
		Materialized: true,
		AsSQL:        "SELECT id, status FROM internal.tenant_a.patients",
		RawSQL:       "CREATE MATERIALIZED VIEW internal.tenant_a.mv_cmt\nBUILD IMMEDIATE -- header comment\nAS SELECT id FROM internal.tenant_a.patients;",
	}
	formattedCmt := doris.FormatView(mvHeaderComment)
	if !strings.Contains(formattedCmt, "-- header comment\nAS\nSELECT id, status FROM internal.tenant_a.patients;") {
		t.Fatalf("expected newline before AS after line comment:\n%s", formattedCmt)
	}
	reparsedCmt, err := doris.ParseStatements(formattedCmt)
	if err != nil {
		t.Fatalf("ParseStatements(formattedCmt) failed: %v\nSQL:\n%s", err, formattedCmt)
	}
	if len(reparsedCmt) != 1 || reparsedCmt[0].View == nil || !strings.Contains(reparsedCmt[0].View.AsSQL, "status") {
		t.Fatalf("unexpected reparsed comment MTMV: %+v", reparsedCmt)
	}

	// 3. parseHCLViewBlock rejects conflicting `materialized` vs `raw_sql` header;
	// FormatView honors Materialized when RawSQL conflicts programmatically.
	for _, conflictHCL := range []string{
		"schema \"tenant_a\" {}\nview \"mv_bad\" {\n  schema = schema.tenant_a\n  materialized = false\n  raw_sql = \"CREATE MATERIALIZED VIEW internal.tenant_a.mv_bad AS SELECT 1;\"\n}\n",
		"schema \"tenant_a\" {}\nview \"vw_bad\" {\n  schema = schema.tenant_a\n  materialized = true\n  raw_sql = \"CREATE VIEW internal.tenant_a.vw_bad AS SELECT 1;\"\n}\n",
	} {
		if _, err := doris.ParseHCL(conflictHCL); err == nil {
			t.Errorf("expected ParseHCL to reject conflicting materialized vs raw_sql:\n%s", conflictHCL)
		}
	}
	progMatFromViewRaw := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "mv_prog",
		Materialized: true,
		RawSQL:       "CREATE VIEW internal.tenant_a.mv_prog AS SELECT 1;",
	}
	if got := doris.FormatView(progMatFromViewRaw); got != "CREATE MATERIALIZED VIEW internal.tenant_a.mv_prog AS\nSELECT 1;" {
		t.Errorf("FormatView(progMatFromViewRaw) = %q", got)
	}
	progViewFromMatRaw := &doris.ViewDef{
		Catalog:      "internal",
		Database:     "tenant_a",
		Name:         "vw_prog",
		Materialized: false,
		AsSQL:        "SELECT 2",
		RawSQL:       "CREATE MATERIALIZED VIEW internal.tenant_a.vw_prog AS SELECT 1;",
	}
	if got := doris.FormatView(progViewFromMatRaw); got != "CREATE VIEW internal.tenant_a.vw_prog AS\nSELECT 2;" {
		t.Errorf("FormatView(progViewFromMatRaw) = %q", got)
	}

	// 4. ApplyStatement for ALTER MATERIALIZED VIEW SET (...) and REFRESH ... + unsupported PAUSE
	initSQL := `CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_mut
BUILD IMMEDIATE
REFRESH AUTO ON SCHEDULE EVERY 5 MINUTE
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "grace_period" = "30",
    "replication_num" = "1"
)
AS
SELECT id FROM internal.tenant_a.patients;`
	initStmts, err := doris.ParseStatements(initSQL)
	if err != nil {
		t.Fatalf("ParseStatements(initSQL): %v", err)
	}
	s, err := doris.ReplayStatements(initStmts)
	if err != nil {
		t.Fatalf("ReplayStatements(initSQL): %v", err)
	}

	// SET updates grace_period in-place while preserving replication_num
	setStmt, err := doris.ParseStatements(`ALTER MATERIALIZED VIEW internal.tenant_a.mv_mut SET ("grace_period" = "10");`)
	if err != nil {
		t.Fatalf("ParseStatements(SET): %v", err)
	}
	if err := doris.ApplyStatement(s, setStmt[0]); err != nil {
		t.Fatalf("ApplyStatement(SET): %v", err)
	}
	formattedAfterSet := doris.FormatSchema(s)
	if !strings.Contains(formattedAfterSet, `"grace_period" = "10"`) || !strings.Contains(formattedAfterSet, `"replication_num" = "1"`) {
		t.Fatalf("expected updated grace_period and preserved replication_num in FormatSchema:\n%s", formattedAfterSet)
	}

	// REFRESH updates schedule in FormatSchema and matches desired schema with 0 diff statements
	refreshStmt, err := doris.ParseStatements(`ALTER MATERIALIZED VIEW internal.tenant_a.mv_mut REFRESH COMPLETE ON SCHEDULE EVERY 10 MINUTE;`)
	if err != nil {
		t.Fatalf("ParseStatements(REFRESH): %v", err)
	}
	if err := doris.ApplyStatement(s, refreshStmt[0]); err != nil {
		t.Fatalf("ApplyStatement(REFRESH): %v", err)
	}
	formattedAfterRefresh := doris.FormatSchema(s)
	if !strings.Contains(formattedAfterRefresh, "REFRESH COMPLETE ON SCHEDULE EVERY 10 MINUTE") || strings.Contains(formattedAfterRefresh, "EVERY 5 MINUTE") {
		t.Fatalf("expected updated REFRESH clause in FormatSchema:\n%s", formattedAfterRefresh)
	}

	desiredSchema, err := doris.ParseSchema(`CREATE MATERIALIZED VIEW IF NOT EXISTS internal.tenant_a.mv_mut
BUILD IMMEDIATE
REFRESH COMPLETE ON SCHEDULE EVERY 10 MINUTE
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "grace_period" = "10",
    "replication_num" = "1"
)
AS
SELECT id FROM internal.tenant_a.patients;`)
	if err != nil {
		t.Fatalf("ParseSchema(desired): %v", err)
	}
	diffAfterAlters, err := doris.Diff(s, desiredSchema)
	if err != nil {
		t.Fatalf("Diff(after ALTERs): %v", err)
	}
	if len(diffAfterAlters) != 0 {
		t.Fatalf("expected 0 diff statements after SET + REFRESH replay, got: %+v", diffAfterAlters)
	}

	// SET and REFRESH also insert clauses when none existed initially (and RawSQL == "")
	minimalSchema := &doris.Schema{
		Views: []*doris.ViewDef{{
			Catalog:      "internal",
			Database:     "tenant_a",
			Name:         "mv_min",
			Materialized: true,
			AsSQL:        "SELECT 1",
		}},
	}
	minSet, err := doris.ParseStatements(`ALTER MATERIALIZED VIEW internal.tenant_a.mv_min SET ("grace_period" = "15", "extra" = "v");`)
	if err != nil {
		t.Fatalf("ParseStatements(minSet): %v", err)
	}
	if err := doris.ApplyStatement(minimalSchema, minSet[0]); err != nil {
		t.Fatalf("ApplyStatement(minSet): %v", err)
	}
	minRefresh, err := doris.ParseStatements(`ALTER MATERIALIZED VIEW internal.tenant_a.mv_min REFRESH AUTO ON MANUAL;`)
	if err != nil {
		t.Fatalf("ParseStatements(minRefresh): %v", err)
	}
	if err := doris.ApplyStatement(minimalSchema, minRefresh[0]); err != nil {
		t.Fatalf("ApplyStatement(minRefresh): %v", err)
	}
	minFormatted := doris.FormatSchema(minimalSchema)
	if !strings.Contains(minFormatted, "REFRESH AUTO ON MANUAL") || !strings.Contains(minFormatted, `"grace_period" = "15"`) {
		t.Fatalf("expected inserted REFRESH and PROPERTIES on minimal MTMV:\n%s", minFormatted)
	}

	// Unsupported ALTER MATERIALIZED VIEW PAUSE fails explicitly
	pauseStmt, err := doris.ParseStatements(`ALTER MATERIALIZED VIEW internal.tenant_a.mv_mut PAUSE;`)
	if err != nil {
		t.Fatalf("ParseStatements(PAUSE): %v", err)
	}
	if err := doris.ApplyStatement(s, pauseStmt[0]); err == nil || !strings.Contains(err.Error(), "unsupported action for schema replay") {
		t.Fatalf("expected unsupported action error for PAUSE, got: %v", err)
	}

	// Malformed ALTER MATERIALIZED VIEW SET fails parsing
	for _, badSet := range []string{
		`ALTER MATERIALIZED VIEW internal.tenant_a.mv_mut SET "k" = "v";`,
		`ALTER MATERIALIZED VIEW internal.tenant_a.mv_mut SET ("k" = "v") extra;`,
		`ALTER MATERIALIZED VIEW internal.tenant_a.mv_mut SET ("bad_entry");`,
	} {
		if _, err := doris.ParseStatements(badSet); err == nil {
			t.Errorf("expected ParseStatements(%q) to fail", badSet)
		}
	}
}
