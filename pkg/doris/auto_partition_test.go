package doris_test

import (
	"strings"
	"testing"

	"github.com/protocgen/atlas-doris/pkg/doris"
)

func TestAutoPartitionSQLAndHCLRoundTrip(t *testing.T) {
	cases := []struct {
		name         string
		sql          string
		wantKind     string
		wantRawExpr  string
		wantColumns  []string
		wantHCLSnips []string
	}{
		{
			name: "range date_trunc month",
			sql: `CREATE TABLE IF NOT EXISTS internal.tenant_acme.clinical_events (
    event_date DATEV2 NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    event_id VARCHAR(64) NOT NULL
)
DUPLICATE KEY(event_date, patient_id, event_id)
AUTO PARTITION BY RANGE (date_trunc(event_date, 'month')) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`,
			wantKind:    "RANGE",
			wantRawExpr: "date_trunc(event_date, 'month')",
			wantHCLSnips: []string{
				"partition_by_range {",
				"auto = true",
				`spec = "date_trunc(event_date, 'month')"`,
			},
		},
		{
			name: "range date_trunc quarter",
			sql: `CREATE TABLE IF NOT EXISTS internal.tenant_acme.quarterly_observations (
    created_at DATETIME(6) NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    obs_id VARCHAR(64) NOT NULL
)
UNIQUE KEY(created_at, patient_id, obs_id)
AUTO PARTITION BY RANGE (date_trunc(created_at, 'quarter')) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`,
			wantKind:    "RANGE",
			wantRawExpr: "date_trunc(created_at, 'quarter')",
			wantHCLSnips: []string{
				"partition_by_range {",
				"auto = true",
				`spec = "date_trunc(created_at, 'quarter')"`,
			},
		},
		{
			name: "list column",
			sql: `CREATE TABLE IF NOT EXISTS internal.tenant_acme.regional_logs (
    region VARCHAR(32) NOT NULL,
    log_id VARCHAR(64) NOT NULL
)
DUPLICATE KEY(region, log_id)
AUTO PARTITION BY LIST (region) ()
DISTRIBUTED BY HASH(log_id) BUCKETS 2;`,
			wantKind:    "LIST",
			wantColumns: []string{"region"},
			wantHCLSnips: []string{
				"partition_by_list {",
				"auto = true",
				"columns = [column.region]",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s1, err := doris.ParseSchema(tc.sql)
			if err != nil {
				t.Fatalf("ParseSchema failed: %v", err)
			}
			if len(s1.Tables) != 1 {
				t.Fatalf("got %d tables, want 1", len(s1.Tables))
			}
			tbl := s1.Tables[0]
			if tbl.Partition == nil {
				t.Fatalf("expected non-nil PartitionClause")
			}
			if !tbl.Partition.Auto {
				t.Errorf("expected PartitionClause.Auto = true, got false")
			}
			if tbl.Partition.Kind != tc.wantKind {
				t.Errorf("PartitionClause.Kind = %q, want %q", tbl.Partition.Kind, tc.wantKind)
			}
			if tbl.Partition.RawExpr != tc.wantRawExpr {
				t.Errorf("PartitionClause.RawExpr = %q, want %q", tbl.Partition.RawExpr, tc.wantRawExpr)
			}
			if len(tc.wantColumns) > 0 {
				if len(tbl.Partition.Columns) != len(tc.wantColumns) || tbl.Partition.Columns[0] != tc.wantColumns[0] {
					t.Errorf("PartitionClause.Columns = %v, want %v", tbl.Partition.Columns, tc.wantColumns)
				}
			}

			// SQL -> AST -> FormatSQL -> AST roundtrip
			formattedSQL := doris.FormatSchema(s1)
			if !strings.Contains(formattedSQL, "AUTO PARTITION BY "+tc.wantKind) {
				t.Errorf("formatted SQL missing AUTO PARTITION BY %s:\n%s", tc.wantKind, formattedSQL)
			}
			sSQLRoundtrip, err := doris.ParseSchema(formattedSQL)
			if err != nil {
				t.Fatalf("re-parse formattedSQL failed: %v\n%s", err, formattedSQL)
			}
			if !tbl.Partition.Equal(sSQLRoundtrip.Tables[0].Partition) {
				t.Errorf("SQL roundtrip Partition mismatch: %+v vs %+v", tbl.Partition, sSQLRoundtrip.Tables[0].Partition)
			}

			// SQL -> AST -> HCL -> AST -> SQL roundtrip
			hclOut := doris.FormatHCL(s1)
			for _, snip := range tc.wantHCLSnips {
				if !strings.Contains(hclOut, snip) {
					t.Errorf("FormatHCL output missing %q:\n%s", snip, hclOut)
				}
			}
			sHCL, err := doris.ParseHCL(hclOut)
			if err != nil {
				t.Fatalf("ParseHCL failed: %v\n%s", err, hclOut)
			}
			if !tbl.Partition.Equal(sHCL.Tables[0].Partition) {
				t.Errorf("HCL roundtrip Partition mismatch: %+v vs %+v", tbl.Partition, sHCL.Tables[0].Partition)
			}
			formattedFromHCL := doris.FormatSchema(sHCL)
			if formattedFromHCL != formattedSQL {
				t.Errorf("SQL != HCL->SQL:\nwant:\n%s\ngot:\n%s", formattedSQL, formattedFromHCL)
			}
		})
	}
}

func TestAutoPartitionCloneEqualAndLintRules(t *testing.T) {
	pAuto := &doris.PartitionClause{
		Auto:          true,
		Kind:          "RANGE",
		RawExpr:       "date_trunc(event_date, 'month')",
		PartitionsRaw: "()",
	}
	pCloned := pAuto.Clone()
	if !pAuto.Equal(pCloned) {
		t.Fatalf("expected Clone() to equal original PartitionClause")
	}
	pManual := pAuto.Clone()
	pManual.Auto = false
	if pAuto.Equal(pManual) {
		t.Fatalf("expected PartitionClause.Equal to return false when Auto differs")
	}

	autoSQL := `CREATE TABLE internal.tenant_acme.events (
    event_date DATEV2 NOT NULL,
    patient_id VARCHAR(64) NOT NULL
)
DUPLICATE KEY(event_date, patient_id)
AUTO PARTITION BY RANGE (date_trunc(event_date, 'month')) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`

	manualSQL := `CREATE TABLE internal.tenant_acme.events (
    event_date DATEV2 NOT NULL,
    patient_id VARCHAR(64) NOT NULL
)
DUPLICATE KEY(event_date, patient_id)
PARTITION BY RANGE (date_trunc(event_date, 'month')) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`

	sAuto, err := doris.ParseSchema(autoSQL)
	if err != nil {
		t.Fatalf("ParseSchema(autoSQL): %v", err)
	}
	sManual, err := doris.ParseSchema(manualSQL)
	if err != nil {
		t.Fatalf("ParseSchema(manualSQL): %v", err)
	}
	if violations := doris.LintSchema(sAuto); len(violations) != 0 {
		t.Fatalf("expected 0 lint violations on clean AUTO PARTITION table, got %v", violations)
	}

	evoViolations := doris.LintSchemaEvolution(sManual, sAuto, doris.LintOptions{})
	hasImmutableDist := false
	for _, v := range evoViolations {
		if v.Rule == doris.DORIS003_IMMUTABLE_DISTRIBUTION {
			hasImmutableDist = true
		}
	}
	if !hasImmutableDist {
		t.Errorf("expected DORIS003_IMMUTABLE_DISTRIBUTION when mutating PARTITION BY -> AUTO PARTITION BY, got %v", evoViolations)
	}

	// Mixing AUTO PARTITION with dynamic_partition.enable = "true" must fail lint.
	sBadConflict := sAuto.Clone()
	sBadConflict.Tables[0].SetProperty("dynamic_partition.enable", "true")
	conflictViolations := doris.LintTable(sBadConflict.Tables[0])
	hasConflictRule := false
	for _, v := range conflictViolations {
		if v.Rule == doris.DORIS008_CONFLICTING_PARTITION_POLICY {
			hasConflictRule = true
		}
	}
	if !hasConflictRule {
		t.Errorf("expected DORIS008_CONFLICTING_PARTITION_POLICY when mixing AUTO PARTITION with dynamic_partition.enable=true, got %v", conflictViolations)
	}
}

func TestAutoPartitionTenantChainValidationAndMTMV(t *testing.T) {
	stmt := `CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.clinical_events (
    event_date DATEV2 NOT NULL,
    patient_id VARCHAR(64) NOT NULL,
    event_id VARCHAR(64) NOT NULL
)
DUPLICATE KEY(event_date, patient_id, event_id)
AUTO PARTITION BY RANGE (date_trunc(event_date, 'month')) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "replication_num" = "1"
);`

	seenTables := make(map[string]bool)
	seenViews := make(map[string]bool)
	var ownedTables []string
	if err := doris.ValidateTenantChainStatementWithOptions(stmt, seenTables, seenViews, &ownedTables, doris.TenantChainValidationOptions{}); err != nil {
		t.Fatalf("ValidateTenantChainStatementWithOptions failed on AUTO PARTITION table: %v", err)
	}
	if !seenTables["internal:clinical_events"] {
		t.Errorf("expected clinical_events to be registered in seenTables, got %v", seenTables)
	}
}
