package doris_test

import (
	"strings"
	"testing"

	"github.com/protocgen/atlas-doris/pkg/doris"
)

const multiIndexTable = "internal.tenant_example.t"

const multiIndexBase = `
CREATE TABLE IF NOT EXISTS internal.tenant_example.t (
    tenant_id VARCHAR(64) NOT NULL,
    id VARCHAR(64) NOT NULL,
    a VARCHAR(128),
    b VARCHAR(64)
)
UNIQUE KEY(tenant_id, id)
DISTRIBUTED BY HASH(tenant_id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1"
);
`

func indexNames(t *testing.T, s *doris.Schema, table string) []string {
	t.Helper()
	tbl, ok := s.TableByName(table)
	if !ok {
		t.Fatalf("table %s missing from replayed schema", table)
	}
	names := make([]string, 0, len(tbl.Indexes))
	for _, idx := range tbl.Indexes {
		names = append(names, idx.Name)
	}
	return names
}

// One ALTER TABLE may add several indexes; Doris runs a single schema-change job for them,
// which is why migrations combine them. Before this change the second clause failed
// migrate validate with "unexpected trailing clause".
func TestAlterTableAddsSeveralIndexesInOneStatement(t *testing.T) {
	const alter = "ALTER TABLE internal.tenant_example.t\n" +
		"  ADD INDEX idx_a (a) USING INVERTED,\n" +
		"  ADD INDEX idx_b (b) USING INVERTED;"

	stmts, err := doris.ParseStatements(multiIndexBase + alter)
	if err != nil {
		t.Fatalf("ParseStatements: %v", err)
	}
	st := stmts[len(stmts)-1]
	if st.Kind != doris.StmtAlterTableAddIndex {
		t.Fatalf("kind = %s, want %s", st.Kind, doris.StmtAlterTableAddIndex)
	}
	added := st.AddedIndexes()
	if len(added) != 2 || added[0].Name != "idx_a" || added[1].Name != "idx_b" {
		t.Fatalf("AddedIndexes = %v, want both indexes in order", added)
	}
	if st.Index == nil || st.Index.Name != added[0].Name {
		t.Fatalf("Index = %v, want the first added index", st.Index)
	}
	if got := added[1].Columns; len(got) != 1 || got[0] != "b" || added[1].Using != "INVERTED" {
		t.Fatalf("second index = %+v", added[1])
	}

	replayed, err := doris.ReplayStatements(stmts)
	if err != nil {
		t.Fatalf("ReplayStatements: %v", err)
	}
	if names := indexNames(t, replayed, multiIndexTable); strings.Join(names, ",") != "idx_a,idx_b" {
		t.Fatalf("replayed indexes = %v, want both", names)
	}

	// The canonical SQL keeps one statement and round-trips to the same schema.
	sql := st.SQL()
	want := "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, ADD INDEX idx_b (b) USING INVERTED;"
	if sql != want {
		t.Fatalf("SQL() =\n%s\nwant\n%s", sql, want)
	}
	again, err := doris.ParseStatements(multiIndexBase + sql)
	if err != nil {
		t.Fatalf("re-parse canonical SQL: %v", err)
	}
	reReplayed, err := doris.ReplayStatements(again)
	if err != nil {
		t.Fatalf("ReplayStatements(canonical): %v", err)
	}
	if doris.FormatSchema(reReplayed) != doris.FormatSchema(replayed) {
		t.Fatalf("canonical SQL replays to a different schema:\n%s\nvs\n%s", doris.FormatSchema(reReplayed), doris.FormatSchema(replayed))
	}
}

func TestAlterTableSingleAddIndexIsUnchanged(t *testing.T) {
	stmts, err := doris.ParseStatements(multiIndexBase +
		"ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED;")
	if err != nil {
		t.Fatalf("ParseStatements: %v", err)
	}
	st := stmts[len(stmts)-1]
	if st.Indexes != nil || st.Index == nil || st.Index.Name != "idx_a" {
		t.Fatalf("single ADD INDEX: Index=%v Indexes=%v, want Index only", st.Index, st.Indexes)
	}
	if got := st.SQL(); got != "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED;" {
		t.Fatalf("SQL() = %s", got)
	}
}

func TestAlterTableAddIndexClausesAreValidated(t *testing.T) {
	for name, alter := range map[string]string{
		"another action after ADD INDEX": "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, ADD COLUMN extra INT;",
		"the same index twice":           "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, ADD INDEX idx_a (b) USING INVERTED;",
		"a trailing clause inside one":   "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED BOGUS, ADD INDEX idx_b (b) USING INVERTED;",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := doris.ParseStatements(multiIndexBase + alter); err == nil {
				t.Fatalf("ParseStatements(%q) succeeded, want an error", alter)
			}
		})
	}
}

// Commas inside an index's own parentheses, PROPERTIES, or a quoted COMMENT are not clause
// separators.
func TestAlterTableAddIndexClausesKeepNestedCommas(t *testing.T) {
	const alter = "ALTER TABLE internal.tenant_example.t " +
		`ADD INDEX idx_ab (a, b) USING INVERTED PROPERTIES ("parser" = "english", "support_phrase" = "true"), ` +
		"ADD INDEX idx_b (b) USING INVERTED COMMENT 'foo, ADD INDEX bar';"
	stmts, err := doris.ParseStatements(multiIndexBase + alter)
	if err != nil {
		t.Fatalf("ParseStatements: %v", err)
	}
	added := stmts[len(stmts)-1].AddedIndexes()
	if len(added) != 2 {
		t.Fatalf("AddedIndexes = %v, want 2", added)
	}
	ab, b := added[0], added[1]
	if ab.Name != "idx_ab" || strings.Join(ab.Columns, ",") != "a,b" || len(ab.Properties) != 2 ||
		ab.Properties[0] != (doris.Property{Key: "parser", Value: "english"}) ||
		ab.Properties[1] != (doris.Property{Key: "support_phrase", Value: "true"}) {
		t.Fatalf("first index = %+v", ab)
	}
	if b.Name != "idx_b" || b.Comment != "foo, ADD INDEX bar" {
		t.Fatalf("second index = %+v", b)
	}
}

func TestAlterTableAddIndexRejectsWhatDorisRejects(t *testing.T) {
	// The statement is applied with its raw SQL, so these must fail validation rather than
	// at apply time on Doris.
	for name, alter := range map[string]string{
		"trailing comma":              "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED,;",
		"consecutive commas":          "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, , ADD INDEX idx_b (b) USING INVERTED;",
		"leading comma":               "ALTER TABLE internal.tenant_example.t ADD INDEX , idx_a (a) USING INVERTED;",
		"no index at all":             "ALTER TABLE internal.tenant_example.t ADD INDEX;",
		"duplicate differing in case": "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, ADD INDEX IDX_A (b) USING INVERTED;",
		"unbalanced parentheses":      "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a USING INVERTED, ADD INDEX idx_b (b) USING INVERTED;",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := doris.ParseStatements(multiIndexBase + alter); err == nil {
				t.Fatalf("ParseStatements(%q) succeeded, want an error", alter)
			}
		})
	}
}

func TestApplyAddIndexMatchesNamesCaseInsensitively(t *testing.T) {
	stmts, err := doris.ParseStatements(multiIndexBase +
		"ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED;\n" +
		"ALTER TABLE internal.tenant_example.t ADD INDEX IDX_A (b) USING INVERTED, ADD INDEX idx_b (b) USING INVERTED;")
	if err != nil {
		t.Fatalf("ParseStatements: %v", err)
	}
	replayed, err := doris.ReplayStatements(stmts)
	if err != nil {
		t.Fatalf("ReplayStatements: %v", err)
	}
	tbl, _ := replayed.TableByName(multiIndexTable)
	if len(tbl.Indexes) != 2 || tbl.Indexes[0].Name != "IDX_A" || strings.Join(tbl.Indexes[0].Columns, ",") != "b" || tbl.Indexes[1].Name != "idx_b" {
		t.Fatalf("indexes = %+v, want IDX_A replacing idx_a in place, then idx_b", tbl.Indexes)
	}
}

func TestApplyAddIndexIsAtomicAndSQLFallsBack(t *testing.T) {
	base, err := doris.ParseSchema(multiIndexBase)
	if err != nil {
		t.Fatalf("ParseSchema: %v", err)
	}
	const raw = "ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, ADD INDEX idx_b (b) USING INVERTED"
	st := doris.Statement{
		Kind:        doris.StmtAlterTableAddIndex,
		TargetTable: multiIndexTable,
		Index:       &doris.IndexDef{Name: "idx_a", Columns: []string{"a"}, Using: "INVERTED"},
		RawSQL:      raw,
	}
	st.Indexes = []*doris.IndexDef{st.Index, nil}

	if err := doris.ApplyStatement(base, st); err == nil {
		t.Fatal("ApplyStatement with a nil index succeeded, want an error")
	}
	if tbl, _ := base.TableByName(multiIndexTable); len(tbl.Indexes) != 0 {
		t.Fatalf("a failed ApplyStatement left the table half-updated: %+v", tbl.Indexes)
	}
	if got := st.SQL(); got != raw+";" {
		t.Fatalf("SQL() with a nil index = %q, want the RawSQL fallback", got)
	}
}

func TestAddedIndexesIsEmptyForOtherStatements(t *testing.T) {
	idx := &doris.IndexDef{Name: "idx_a", Columns: []string{"a"}}
	for _, kind := range []doris.StatementKind{doris.StmtAlterTableDropIndex, doris.StmtBuildIndex, doris.StmtAlterTableAddColumn} {
		st := doris.Statement{Kind: kind, Index: idx, Indexes: []*doris.IndexDef{idx}}
		if got := st.AddedIndexes(); got != nil {
			t.Errorf("%s: AddedIndexes = %v, want nil", kind, got)
		}
	}
}
