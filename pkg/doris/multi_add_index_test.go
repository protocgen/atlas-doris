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
