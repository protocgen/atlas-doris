package doris_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/protocgen/atlas-doris/pkg/doris"
)

func mustParseSchema(t *testing.T, sql string) *doris.Schema {
	t.Helper()
	s, err := doris.ParseSchema(sql)
	if err != nil {
		t.Fatalf("ParseSchema failed: %v\nSQL:\n%s", err, sql)
	}
	return s
}

func findDriftKinds(report *doris.CompareReport) []doris.DriftKind {
	out := make([]doris.DriftKind, len(report.Findings))
	for i, f := range report.Findings {
		out[i] = f.Kind
	}
	return out
}

func TestCompareSchemas_SelfEqualAndExtraIgnored(t *testing.T) {
	sql := `
CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.patients (
    patient_id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64) NOT NULL,
    INDEX idx_mrn (mrn) USING INVERTED
)
UNIQUE KEY(patient_id)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS}
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "compression" = "zstd",
    "enable_unique_key_merge_on_write" = "true",
    "colocate_with" = "azra_patient_group",
    "group_commit_interval_ms" = "2000"
);`
	s := mustParseSchema(t, sql)
	rep := doris.CompareSchemas(s, s.Clone(), doris.CompareOptions{Target: "doris"})
	if rep.HasDrift() {
		t.Fatalf("expected 0 drift findings for identical schemas, got %+v", rep.Findings)
	}
	if rep.TablesCompared != 1 {
		t.Fatalf("expected 1 table compared, got %d", rep.TablesCompared)
	}

	// Extra table in actual ignored with IgnoreExtraTables, flagged otherwise.
	actualWithExtra := mustParseSchema(t, sql+`
CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.sql_only (
    id VARCHAR(64) NOT NULL
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS ${TENANT_CONFIG_BUCKETS};`)

	repIgnored := doris.CompareSchemas(s, actualWithExtra, doris.CompareOptions{
		Target:            "doris",
		IgnoreExtraTables: true,
	})
	if repIgnored.HasDrift() {
		t.Fatalf("expected extra table to be ignored, got %+v", repIgnored.Findings)
	}

	repStrict := doris.CompareSchemas(s, actualWithExtra, doris.CompareOptions{Target: "doris"})
	if !slices.Contains(findDriftKinds(repStrict), doris.DriftTableExtra) {
		t.Fatalf("expected DriftTableExtra, got %+v", repStrict.Findings)
	}

	// Missing table flagged.
	repMissing := doris.CompareSchemas(actualWithExtra, s, doris.CompareOptions{Target: "doris"})
	if !slices.Contains(findDriftKinds(repMissing), doris.DriftTableMissing) {
		t.Fatalf("expected DriftTableMissing, got %+v", repMissing.Findings)
	}
}

func TestCompareTable_StructuralClausesAndBucketPlaceholders(t *testing.T) {
	base := mustParseSchema(t, `
CREATE TABLE internal.tenant_${TENANT_SLUG}.events (
    patient_id VARCHAR(64) NOT NULL,
    event_id VARCHAR(64) NOT NULL,
    event_month DATEV2 NOT NULL
)
UNIQUE KEY(patient_id, event_id)
CLUSTER BY(event_month)
PARTITION BY RANGE(event_month) ()
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_SMALL_BUCKETS};`).Tables[0]

	// Key order change
	diffKeyOrder := base.Clone()
	diffKeyOrder.Key.Columns = []string{"event_id", "patient_id"}
	if f := doris.CompareTable(base, diffKeyOrder, doris.CompareOptions{}); len(f) != 1 || f[0].Kind != doris.DriftKeyChanged {
		t.Fatalf("expected single DriftKeyChanged, got %+v", f)
	}

	// Key model change
	diffKeyKind := base.Clone()
	diffKeyKind.Key.Kind = doris.KeyDuplicate
	if f := doris.CompareTable(base, diffKeyKind, doris.CompareOptions{}); len(f) != 1 || f[0].Kind != doris.DriftKeyChanged {
		t.Fatalf("expected single DriftKeyChanged for kind change, got %+v", f)
	}

	// CLUSTER BY change
	diffCluster := base.Clone()
	diffCluster.ClusterBy = []string{"event_id"}
	if f := doris.CompareTable(base, diffCluster, doris.CompareOptions{}); len(f) != 1 || f[0].Kind != doris.DriftClusterByChanged {
		t.Fatalf("expected single DriftClusterByChanged, got %+v", f)
	}

	// Bucket placeholder tier change (${TENANT_SMALL_BUCKETS} vs ${TENANT_BUCKETS} vs ${TENANT_CONFIG_BUCKETS})
	for _, b := range []string{"${TENANT_BUCKETS}", "${TENANT_CONFIG_BUCKETS}", "4", "AUTO"} {
		diffB := base.Clone()
		diffB.Distribution.Buckets = b
		f := doris.CompareTable(base, diffB, doris.CompareOptions{})
		if len(f) != 1 || f[0].Kind != doris.DriftBucketsChanged || f[0].Severity != doris.DriftBreaking {
			t.Fatalf("bucket %s: expected breaking DriftBucketsChanged, got %+v", b, f)
		}
		// IgnoreBuckets suppresses it.
		if fIgn := doris.CompareTable(base, diffB, doris.CompareOptions{IgnoreBuckets: true}); len(fIgn) != 0 {
			t.Fatalf("bucket %s with IgnoreBuckets: expected 0 findings, got %+v", b, fIgn)
		}
	}

	// AUTO PARTITION vs RANGE PARTITION
	autoPart := mustParseSchema(t, `
CREATE TABLE internal.tenant_${TENANT_SLUG}.ledger (
    event_id VARCHAR(64) NOT NULL,
    event_month DATEV2 NOT NULL
)
DUPLICATE KEY(event_id)
AUTO PARTITION BY RANGE (date_trunc(`+"`event_month`"+`, 'month')) ()
DISTRIBUTED BY HASH(event_id) BUCKETS ${TENANT_CONFIG_BUCKETS};`).Tables[0]

	autoPartNoTicks := mustParseSchema(t, `
CREATE TABLE internal.tenant_${TENANT_SLUG}.ledger (
    event_id VARCHAR(64) NOT NULL,
    event_month DATEV2 NOT NULL
)
DUPLICATE KEY(event_id)
AUTO PARTITION BY RANGE (DATE_TRUNC(event_month, "MONTH")) ()
DISTRIBUTED BY HASH(event_id) BUCKETS ${TENANT_CONFIG_BUCKETS};`).Tables[0]

	if f := doris.CompareTable(autoPart, autoPartNoTicks, doris.CompareOptions{}); len(f) != 0 {
		t.Fatalf("expected backtick/case-insensitive AUTO PARTITION expr match, got %+v", f)
	}

	nonAutoPart := autoPart.Clone()
	nonAutoPart.Partition.Auto = false
	nonAutoPart.Partition.RawExpr = ""
	nonAutoPart.Partition.Columns = []string{"event_month"}
	if f := doris.CompareTable(autoPart, nonAutoPart, doris.CompareOptions{}); len(f) != 1 || f[0].Kind != doris.DriftPartitionChanged {
		t.Fatalf("expected DriftPartitionChanged between AUTO and manual RANGE, got %+v", f)
	}
}

func TestCompareTable_PropertyNormalization(t *testing.T) {
	opts := doris.CompareOptions{
		IgnoreColumns:          true,
		IgnoreComments:         true,
		IgnoreIndexNames:       true,
		NormalizeDorisDefaults: true,
	}

	t.Run("bloom_filter_columns sorted set", func(t *testing.T) {
		a := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, content_sha256 VARCHAR(64) NOT NULL, patient_id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("bloom_filter_columns" = "content_sha256, patient_id");`).Tables[0]
		b := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, content_sha256 VARCHAR(64) NOT NULL, patient_id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("bloom_filter_columns" = "patient_id,content_sha256");`).Tables[0]
		if f := doris.CompareTable(a, b, opts); len(f) != 0 {
			t.Fatalf("expected reordered bloom_filter_columns to match, got %+v", f)
		}
	})

	t.Run("store_row_column and row_store_columns joint normalization", func(t *testing.T) {
		both := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, a VARCHAR(64), b VARCHAR(64))
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("store_row_column" = "true", "row_store_columns" = "b, a");`).Tables[0]
		implied := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, a VARCHAR(64), b VARCHAR(64))
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "a,b");`).Tables[0]
		full := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, a VARCHAR(64), b VARCHAR(64))
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("store_row_column" = "true");`).Tables[0]

		if f := doris.CompareTable(both, implied, opts); len(f) != 0 {
			t.Fatalf("expected row_store_columns to imply store_row_column=true, got %+v", f)
		}
		if f := doris.CompareTable(both, full, opts); len(f) != 1 || f[0].Severity != doris.DriftBreaking {
			t.Fatalf("expected subset row store != full row store, got %+v", f)
		}
	})

	t.Run("group_commit_interval_ms omitted equals 10000 only", func(t *testing.T) {
		omitted := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`).Tables[0]
		gc10000 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("group_commit_interval_ms" = "10000");`).Tables[0]
		gc2000 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("group_commit_interval_ms" = "2000");`).Tables[0]

		if f := doris.CompareTable(omitted, gc10000, opts); len(f) != 0 {
			t.Fatalf("expected omitted group_commit_interval_ms == 10000, got %+v", f)
		}
		if f := doris.CompareTable(omitted, gc2000, opts); len(f) != 1 || f[0].Object != "group_commit_interval_ms" {
			t.Fatalf("expected omitted group_commit_interval_ms != 2000, got %+v", f)
		}
	})

	t.Run("doris defaults for MoW, LSC, compaction_policy, file_cache_ttl_seconds", func(t *testing.T) {
		explicit := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "light_schema_change" = "true",
    "compaction_policy" = "size_based",
    "file_cache_ttl_seconds" = "0"
);`).Tables[0]
		omitted := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`).Tables[0]
		if f := doris.CompareTable(explicit, omitted, opts); len(f) != 0 {
			t.Fatalf("expected Doris 4.2 defaults to equal omitted, got %+v", f)
		}
	})

	t.Run("dynamic_partition start omitted equals INT32_MIN and disabled ignores dormant keys", func(t *testing.T) {
		dp1 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, dt DATETIMEV2(6) NOT NULL)
DUPLICATE KEY(id) PARTITION BY RANGE(dt) () DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "MONTH",
    "dynamic_partition.start" = "-2147483648",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.history_partition_num" = "1",
    "dynamic_partition.buckets" = "1"
);`).Tables[0]
		dp2 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL, dt DATETIMEV2(6) NOT NULL)
DUPLICATE KEY(id) PARTITION BY RANGE(dt) () DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "month",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.history_partition_num" = "1"
);`).Tables[0]
		if f := doris.CompareTable(dp1, dp2, opts); len(f) != 0 {
			t.Fatalf("expected normalized dynamic_partition match, got %+v", f)
		}

		dis1 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("dynamic_partition.enable" = "false", "dynamic_partition.time_unit" = "DAY", "dynamic_partition.start" = "-7");`).Tables[0]
		dis2 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1;`).Tables[0]
		if f := doris.CompareTable(dis1, dis2, opts); len(f) != 0 {
			t.Fatalf("expected disabled dynamic_partition to match omitted, got %+v", f)
		}
	})
}

func TestCompareTable_SecondaryIndexesAndIgnoreTypes(t *testing.T) {
	opts := doris.CompareOptions{
		IgnoreColumns:    true,
		IgnoreComments:   true,
		IgnoreIndexNames: true,
		IgnoreIndexTypes: []string{"NGRAM_BF"},
	}
	expected := mustParseSchema(t, `
CREATE TABLE internal.terminology_rag.c (
    id VARCHAR(64) NOT NULL,
    term TEXT NOT NULL,
    vec ARRAY<FLOAT> NOT NULL,
    INDEX idx_term_a (term) USING INVERTED PROPERTIES ("parser" = "english", "lower_case" = "true", "support_phrase" = "true"),
    INDEX idx_vec_a (vec) USING ANN PROPERTIES ("index_type" = "hnsw", "metric_type" = "l2_distance", "dim" = "768", "quantizer" = "sq8")
)
DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2;`).Tables[0]

	actualMatch := mustParseSchema(t, `
CREATE TABLE internal.terminology_rag.c (
    id VARCHAR(64) NOT NULL,
    term TEXT NOT NULL,
    vec ARRAY<FLOAT> NOT NULL,
    INDEX idx_term_b (term) USING INVERTED PROPERTIES ("parser" = "ENGLISH", "support_phrase" = "TRUE"),
    INDEX idx_vec_b (vec) USING ANN PROPERTIES ("index_type" = "HNSW", "metric_type" = "L2_DISTANCE", "dim" = "768", "quantizer" = "SQ8", "max_degree" = "32"),
    INDEX idx_ngram (term) USING NGRAM_BF PROPERTIES ("gram_size" = "3", "bf_size" = "256")
)
DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2;`).Tables[0]

	if f := doris.CompareTable(expected, actualMatch, opts); len(f) != 0 {
		t.Fatalf("expected semantic index match with NGRAM_BF ignored, got %+v", f)
	}

	// Quantizer drift (sq8 vs flat/omitted) must fail.
	actualFlat := mustParseSchema(t, `
CREATE TABLE internal.terminology_rag.c (
    id VARCHAR(64) NOT NULL,
    term TEXT NOT NULL,
    vec ARRAY<FLOAT> NOT NULL,
    INDEX idx_term_b (term) USING INVERTED PROPERTIES ("parser" = "english", "support_phrase" = "true"),
    INDEX idx_vec_b (vec) USING ANN PROPERTIES ("index_type" = "hnsw", "metric_type" = "l2_distance", "dim" = "768")
)
DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2;`).Tables[0]
	if f := doris.CompareTable(expected, actualFlat, opts); len(f) == 0 {
		t.Fatalf("expected ANN quantizer drift (sq8 vs omitted/flat), got 0 findings")
	}

	// support_phrase true vs omitted (false) must fail.
	actualNoPhrase := mustParseSchema(t, `
CREATE TABLE internal.terminology_rag.c (
    id VARCHAR(64) NOT NULL,
    term TEXT NOT NULL,
    vec ARRAY<FLOAT> NOT NULL,
    INDEX idx_term_b (term) USING INVERTED PROPERTIES ("parser" = "english"),
    INDEX idx_vec_b (vec) USING ANN PROPERTIES ("index_type" = "hnsw", "metric_type" = "l2_distance", "dim" = "768", "quantizer" = "sq8")
)
DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2;`).Tables[0]
	if f := doris.CompareTable(expected, actualNoPhrase, opts); len(f) == 0 {
		t.Fatalf("expected INVERTED support_phrase drift (true vs omitted/false), got 0 findings")
	}
}

func TestDiff_BatchesDynamicPartitionAndGuardsMutableProps(t *testing.T) {
	before := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.logs (
    id VARCHAR(64) NOT NULL,
    dt DATETIMEV2(6) NOT NULL
)
DUPLICATE KEY(id)
PARTITION BY RANGE(dt) ()
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES (
    "storage_vault_name" = "azra_lakehouse_vault",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "MONTH",
    "dynamic_partition.start" = "-6",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p"
);`)
	after := before.Clone()
	after.Tables[0].SetProperty("dynamic_partition.start", "-12")
	after.Tables[0].SetProperty("dynamic_partition.end", "3")
	after.Tables[0].SetProperty("compaction_policy", "time_series")

	stmts, err := doris.Diff(before, after)
	if err != nil {
		t.Fatalf("Diff failed: %v", err)
	}
	var setDynCount int
	var gotCompaction bool
	for _, st := range stmts {
		if st.Kind != doris.StmtAlterTableSetProperties {
			continue
		}
		sql := st.SQL()
		if strings.Contains(sql, "dynamic_partition.") {
			setDynCount++
			if !strings.Contains(sql, `"dynamic_partition.end" = "3"`) || !strings.Contains(sql, `"dynamic_partition.start" = "-12"`) {
				t.Fatalf("expected batched dynamic_partition SET statement, got: %s", sql)
			}
		}
		if strings.Contains(sql, "compaction_policy") {
			gotCompaction = true
		}
	}
	if setDynCount != 1 {
		t.Fatalf("expected exactly 1 batched dynamic_partition SET statement, got %d (%v)", setDynCount, doris.FormatStatements(stmts))
	}
	if !gotCompaction {
		t.Fatalf("expected compaction_policy SET on DUPLICATE KEY table, got: %s", doris.FormatStatements(stmts))
	}

	// Cloud table must NOT emit ALTER TABLE SET for replication_num.
	afterRep := before.Clone()
	afterRep.Tables[0].SetProperty("replication_num", "3")
	stmtsRep, err := doris.Diff(before, afterRep)
	if err != nil {
		t.Fatalf("Diff(replication_num on cloud): %v", err)
	}
	if len(stmtsRep) != 0 {
		t.Fatalf("expected 0 statements for replication_num on cloud table, got: %s", doris.FormatStatements(stmtsRep))
	}
}

func TestLint_NewDoris42Rules(t *testing.T) {
	// compaction_policy = "time_series" forbidden on UNIQUE KEY
	uniqTS := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.u (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("compaction_policy" = "time_series");`)
	if v := doris.LintSchema(uniqTS); len(v) == 0 {
		t.Fatal("expected lint violation for time_series on UNIQUE KEY")
	}

	// history_partition_num > 0 requires create_history_partition = "true"
	badHist := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.h (id VARCHAR(64) NOT NULL, dt DATETIMEV2(6) NOT NULL)
DUPLICATE KEY(id) PARTITION BY RANGE(dt) () DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "MONTH",
    "dynamic_partition.end" = "2",
    "dynamic_partition.history_partition_num" = "1"
);`)
	if v := doris.LintSchema(badHist); len(v) == 0 {
		t.Fatal("expected lint violation for history_partition_num without create_history_partition")
	}

	// Negative file_cache_ttl_seconds
	badTTL := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.ttl (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("file_cache_ttl_seconds" = "-1");`)
	if v := doris.LintSchema(badTTL); len(v) == 0 {
		t.Fatal("expected lint violation for negative file_cache_ttl_seconds")
	}

	// row_store_columns on DUPLICATE KEY
	badRS := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs (id VARCHAR(64) NOT NULL, x VARCHAR(16))
DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("row_store_columns" = "id");`)
	if v := doris.LintSchema(badRS); len(v) == 0 {
		t.Fatal("expected lint violation for row_store_columns on DUPLICATE KEY")
	}

	// MoW omitted (default true) -> false must trigger DORIS002
	mowOmitted := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.m (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1;`)
	mowFalse := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.m (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("enable_unique_key_merge_on_write" = "false");`)
	if v := doris.LintSchemaEvolution(mowOmitted, mowFalse, doris.LintOptions{}); len(v) == 0 {
		t.Fatal("expected DORIS002 violation for MoW omitted -> false")
	}

	// Bucket count change must trigger DORIS003
	b4 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.b (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;`)
	b2 := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.b (id VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 2;`)
	if v := doris.LintSchemaEvolution(b4, b2, doris.LintOptions{}); len(v) == 0 {
		t.Fatal("expected DORIS003 violation for BUCKETS 4 -> 2")
	}
}

func TestIsIcebergTable_InternalCatalogGuard(t *testing.T) {
	tbl := &doris.TableDef{
		Catalog:  "internal",
		Database: "tenant_a",
		Name:     "oops",
		Key:      &doris.KeyClause{Kind: doris.KeyUnique, Columns: []string{"id"}},
		Properties: []doris.Property{
			{Key: "compression_codec", Value: "zstd"},
		},
	}
	if tbl.IsIcebergTable() {
		t.Fatal("internal catalog table must never be classified as Iceberg")
	}
}

func TestParser_ClusterByAndModifyDistribution(t *testing.T) {
	sql := `
CREATE TABLE IF NOT EXISTS internal.tenant_${TENANT_SLUG}.clustered (
    patient_id VARCHAR(64) NOT NULL,
    updated_at DATETIMEV2(6) NOT NULL
)
UNIQUE KEY(patient_id)
CLUSTER BY(updated_at)
DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_BUCKETS};
ALTER TABLE internal.tenant_${TENANT_SLUG}.clustered MODIFY DISTRIBUTION DISTRIBUTED BY HASH(patient_id) BUCKETS ${TENANT_SMALL_BUCKETS};`
	s := mustParseSchema(t, sql)
	if len(s.Tables) != 1 {
		t.Fatalf("expected 1 table, got %d", len(s.Tables))
	}
	if !slices.Equal(s.Tables[0].ClusterBy, []string{"updated_at"}) {
		t.Fatalf("unexpected ClusterBy: %v", s.Tables[0].ClusterBy)
	}
	if s.Tables[0].Distribution.Buckets != "${TENANT_SMALL_BUCKETS}" {
		t.Fatalf("expected updated buckets ${TENANT_SMALL_BUCKETS}, got %q", s.Tables[0].Distribution.Buckets)
	}
	formatted := doris.FormatSchema(s)
	if !strings.Contains(formatted, "CLUSTER BY(updated_at)") {
		t.Fatalf("expected formatted SQL to contain CLUSTER BY(updated_at), got:\n%s", formatted)
	}
}

func TestCompareTable_ColumnsIndexesRollupsAndAliases(t *testing.T) {
	exp := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.full (
    id VARCHAR(64) NOT NULL,
    a INT NOT NULL DEFAULT "1" COMMENT 'col a',
    b VARCHAR(32),
    INDEX idx_a (a) USING INVERTED,
    INDEX idx_b (b) USING INVERTED
)
UNIQUE KEY(id)
COMMENT 'table exp'
DISTRIBUTED BY HASH(id) BUCKETS 4
ROLLUP (r1 (id, a))
PROPERTIES (
    "compression" = "zstd",
    "replication_num" = "1"
);`)
	act := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.full (
    id VARCHAR(64) NOT NULL,
    b VARCHAR(64) NOT NULL,
    a BIGINT NOT NULL DEFAULT "2" COMMENT 'col a2',
    c INT,
    INDEX idx_a (a) USING NGRAM_BF PROPERTIES ("gram_size" = "3", "bf_size" = "256"),
    INDEX idx_c (c) USING INVERTED
)
UNIQUE KEY(id)
COMMENT 'table act'
DISTRIBUTED BY RANDOM BUCKETS 4
ROLLUP (r1 (id, b))
PROPERTIES (
    "compression" = "lz4f",
    "replication_allocation" = "tag.location.default: 1",
    "custom_extra" = "val"
);`)

	rep := doris.CompareSchemas(exp, act, doris.CompareOptions{
		Target:                 "doris",
		IncludeTables:          []string{"full"},
		NormalizeDorisDefaults: true,
	})
	if !rep.HasDrift() || !rep.HasSeverity(doris.DriftBreaking) || !rep.HasSeverity(doris.DriftMutable) || !rep.HasSeverity(doris.DriftInfo) {
		t.Fatalf("expected findings at all severities, got %+v", rep.Findings)
	}
	kinds := findDriftKinds(rep)
	for _, want := range []doris.DriftKind{
		doris.DriftDistributionChanged,
		doris.DriftRollupChanged,
		doris.DriftTableCommentChanged,
		doris.DriftColumnType,
		doris.DriftColumnNullability,
		doris.DriftColumnDefault,
		doris.DriftColumnComment,
		doris.DriftColumnExtra,
		doris.DriftColumnOrder,
		doris.DriftIndexChanged,
		doris.DriftIndexMissing,
		doris.DriftIndexExtra,
		doris.DriftPropertyChanged,
		doris.DriftPropertyExtra,
	} {
		if !slices.Contains(kinds, want) {
			t.Errorf("expected finding kind %q in %v (findings=%+v)", want, kinds, rep.Findings)
		}
	}
	// Ensure String() renders cleanly.
	if s := rep.Findings[0].String(); !strings.Contains(s, "[DRIFT]") {
		t.Errorf("unexpected DriftFinding.String(): %q", s)
	}

	// Iceberg catalog normalization + codec alias symmetry.
	iceExp := mustParseSchema(t, `
CREATE TABLE azra_lake.tenant_a.items (id STRING NOT NULL)
PROPERTIES ("write.parquet.compression-codec" = "zstd");`)
	iceAct := mustParseSchema(t, `
CREATE TABLE iceberg.tenant_a.items (id STRING NOT NULL)
PROPERTIES ("compression_codec" = "ZSTD");`)
	iceRep := doris.CompareSchemas(iceExp, iceAct, doris.CompareOptions{
		Target:                  "iceberg",
		NormalizeIcebergCatalog: true,
		IgnoreComments:          true,
	})
	if iceRep.HasDrift() {
		t.Fatalf("expected Iceberg catalog + codec alias match, got %+v", iceRep.Findings)
	}

	// Reversed codec alias + replication alias.
	iceAct2 := mustParseSchema(t, `
CREATE TABLE azra_lake.tenant_a.items (id STRING NOT NULL)
PROPERTIES ("compression_codec" = "zstd");`)
	iceExp2 := mustParseSchema(t, `
CREATE TABLE azra_lake.tenant_a.items (id STRING NOT NULL)
PROPERTIES ("write.parquet.compression-codec" = "zstd");`)
	if r := doris.CompareSchemas(iceAct2, iceExp2, doris.CompareOptions{Target: "iceberg"}); r.HasDrift() {
		t.Fatalf("expected reversed Iceberg codec alias match, got %+v", r.Findings)
	}

	// Dynamic partition WEEK/MONTH defaults and FE-injected defaults.
	dpA := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.w (id VARCHAR(64) NOT NULL, dt DATEV2 NOT NULL)
DUPLICATE KEY(id) PARTITION BY RANGE(dt) () DISTRIBUTED BY HASH(id) BUCKETS 2
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "WEEK",
    "dynamic_partition.start" = "-4",
    "dynamic_partition.end" = "2",
    "dynamic_partition.start_day_of_week" = "1",
    "dynamic_partition.reserved_history_periods" = "NULL",
    "dynamic_partition.hot_partition_num" = "0",
    "dynamic_partition.storage_policy" = "",
    "dynamic_partition.replication_allocation" = "tag.location.default: 1",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.history_partition_num" = "-1"
);`)
	dpB := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.w (id VARCHAR(64) NOT NULL, dt DATEV2 NOT NULL)
DUPLICATE KEY(id) PARTITION BY RANGE(dt) () DISTRIBUTED BY HASH(id) BUCKETS 2
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "WEEK",
    "dynamic_partition.start" = "-4",
    "dynamic_partition.end" = "2",
    "dynamic_partition.create_history_partition" = "true"
);`)
	if r := doris.CompareSchemas(dpA, dpB, doris.CompareOptions{NormalizeDorisDefaults: true}); r.HasDrift() {
		t.Fatalf("expected FE dynamic_partition defaults match, got %+v", r.Findings)
	}

	// IgnorePropertyPrefixes and IgnoreProperties.
	if r := doris.CompareSchemas(dpA, dpB, doris.CompareOptions{
		IgnorePropertyPrefixes: []string{"dynamic_partition."},
	}); r.HasDrift() {
		t.Fatalf("expected IgnorePropertyPrefixes to suppress dynamic_partition diffs, got %+v", r.Findings)
	}
}

func TestLintTableEvolution_ImmutableStorageProperties(t *testing.T) {
	base := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.p (id VARCHAR(64) NOT NULL, x VARCHAR(16))
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "storage_vault_name" = "v1",
    "compression" = "zstd",
    "store_row_column" = "true",
    "light_schema_change" = "true"
);`)
	mut := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.p (id VARCHAR(64) NOT NULL, x VARCHAR(16))
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "storage_vault_name" = "v2",
    "compression" = "lz4f",
    "store_row_column" = "false",
    "light_schema_change" = "false"
);`)
	viols := doris.LintSchemaEvolution(base, mut, doris.LintOptions{})
	if len(viols) < 4 {
		t.Fatalf("expected at least 4 immutable property violations, got %d: %v", len(viols), viols)
	}
}

func TestLintTableAndEvolution_ClusterBy(t *testing.T) {
	t.Run("static validation", func(t *testing.T) {
		valid := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.tw (
    patient_id VARCHAR(64) NOT NULL,
    trial_id VARCHAR(64) NOT NULL,
    tab_bucket VARCHAR(32) NOT NULL
)
UNIQUE KEY(patient_id, trial_id)
CLUSTER BY(trial_id, tab_bucket)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		if viols := doris.LintSchema(valid); len(viols) != 0 {
			t.Fatalf("expected 0 violations for valid CLUSTER BY on UNIQUE KEY MoW, got %v", viols)
		}

		dupTbl := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.ev (
    patient_id VARCHAR(64) NOT NULL,
    event_time DATETIME NOT NULL
)
DUPLICATE KEY(patient_id)
CLUSTER BY(event_time)
DISTRIBUTED BY HASH(patient_id) BUCKETS 4;`)
		viols := doris.LintSchema(dupTbl)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for CLUSTER BY on DUPLICATE KEY, got %v", viols)
		}

		morTbl := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.mor (
    id VARCHAR(64) NOT NULL,
    sort_col VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(sort_col)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "false");`)
		viols = doris.LintSchema(morTbl)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for CLUSTER BY with MoW disabled, got %v", viols)
		}

		missingCol := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.mc (
    id VARCHAR(64) NOT NULL,
    sort_col VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(does_not_exist)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols = doris.LintSchema(missingCol)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY || viols[0].ColumnName != "does_not_exist" {
			t.Fatalf("expected DORIS001_IMMUTABLE_KEY for missing CLUSTER BY column, got %v", viols)
		}

		floatCol := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.fc (
    id VARCHAR(64) NOT NULL,
    score DOUBLE NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(score)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols = doris.LintSchema(floatCol)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY || viols[0].ColumnName != "score" {
			t.Fatalf("expected DORIS001_IMMUTABLE_KEY for FLOAT/DOUBLE CLUSTER BY column, got %v", viols)
		}
	})

	t.Run("evolution immutability", func(t *testing.T) {
		noCB := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (
    id VARCHAR(64) NOT NULL,
    a VARCHAR(32) NOT NULL,
    b VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		cbAB := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (
    id VARCHAR(64) NOT NULL,
    a VARCHAR(32) NOT NULL,
    b VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(a, b)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		cbBA := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (
    id VARCHAR(64) NOT NULL,
    a VARCHAR(32) NOT NULL,
    b VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(b, a)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		cbUpper := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.t (
    id VARCHAR(64) NOT NULL,
    a VARCHAR(32) NOT NULL,
    b VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(A, B)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)

		// Adding CLUSTER BY
		if viols := doris.LintSchemaEvolution(noCB, cbAB, doris.LintOptions{}); len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected DORIS001_IMMUTABLE_KEY when adding CLUSTER BY, got %v", viols)
		}
		// Removing CLUSTER BY
		if viols := doris.LintSchemaEvolution(cbAB, noCB, doris.LintOptions{}); len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected DORIS001_IMMUTABLE_KEY when removing CLUSTER BY, got %v", viols)
		}
		// Reordering CLUSTER BY
		if viols := doris.LintSchemaEvolution(cbAB, cbBA, doris.LintOptions{}); len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected DORIS001_IMMUTABLE_KEY when reordering CLUSTER BY, got %v", viols)
		}
		// Case-insensitive identical CLUSTER BY
		if viols := doris.LintSchemaEvolution(cbAB, cbUpper, doris.LintOptions{}); len(viols) != 0 {
			t.Fatalf("expected 0 violations for case-insensitive identical CLUSTER BY, got %v", viols)
		}
	})

	t.Run("static duplicate and prefix overlap", func(t *testing.T) {
		dupCol := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.dup (
    id VARCHAR(64) NOT NULL,
    a VARCHAR(32) NOT NULL,
    b VARCHAR(32) NOT NULL
)
UNIQUE KEY(id)
CLUSTER BY(a, b, A)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols := doris.LintSchema(dupCol)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY || viols[0].ColumnName != "A" {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for duplicate CLUSTER BY column, got %v", viols)
		}

		// Leading prefix equals UNIQUE KEY (shorter CLUSTER BY)
		prefixShort := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.ps (
    id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    ts DATETIME NOT NULL
)
UNIQUE KEY(id, tenant_id)
CLUSTER BY(ID)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols = doris.LintSchema(prefixShort)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for shorter prefix match, got %v", viols)
		}

		// Leading prefix equals UNIQUE KEY (longer CLUSTER BY)
		prefixLong := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.pl (
    id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    ts DATETIME NOT NULL
)
UNIQUE KEY(id, tenant_id)
CLUSTER BY(id, TENANT_ID, ts)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols = doris.LintSchema(prefixLong)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for longer prefix match, got %v", viols)
		}

		// Reordered UNIQUE KEY prefix is valid
		reordered := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.ro (
    id VARCHAR(64) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL
)
UNIQUE KEY(id, tenant_id)
CLUSTER BY(tenant_id, id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		if viols := doris.LintSchema(reordered); len(viols) != 0 {
			t.Fatalf("expected 0 violations for reordered CLUSTER BY prefix, got %v", viols)
		}
	})

	t.Run("evolution blocks drop and modify of cluster by columns", func(t *testing.T) {
		base := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.cb_evo (
    id VARCHAR(64) NOT NULL,
    sort_key VARCHAR(32) NOT NULL,
    payload VARCHAR(64)
)
UNIQUE KEY(id)
CLUSTER BY(sort_key)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)

		// DROP COLUMN on CLUSTER BY column blocked even with AllowDestructive=true
		dropped := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.cb_evo (
    id VARCHAR(64) NOT NULL,
    payload VARCHAR(64)
)
UNIQUE KEY(id)
CLUSTER BY(sort_key)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols := doris.LintSchemaEvolution(base, dropped, doris.LintOptions{AllowDestructive: true})
		var sawDropRule bool
		for _, v := range viols {
			if v.Rule == doris.DORIS001_IMMUTABLE_KEY && v.ColumnName == "sort_key" {
				sawDropRule = true
			}
		}
		if !sawDropRule {
			t.Fatalf("expected DORIS001_IMMUTABLE_KEY on dropped CLUSTER BY column sort_key, got %v", viols)
		}

		// MODIFY COLUMN (type/length widening) blocked even though DORIS006 permits widening
		widened := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.cb_evo (
    id VARCHAR(64) NOT NULL,
    sort_key VARCHAR(64) NOT NULL,
    payload VARCHAR(64)
)
UNIQUE KEY(id)
CLUSTER BY(sort_key)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols = doris.LintSchemaEvolution(base, widened, doris.LintOptions{})
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY || viols[0].ColumnName != "sort_key" {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for widening CLUSTER BY column, got %v", viols)
		}

		// MODIFY COLUMN (nullability change) blocked
		nullable := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.cb_evo (
    id VARCHAR(64) NOT NULL,
    sort_key VARCHAR(32) NULL,
    payload VARCHAR(64)
)
UNIQUE KEY(id)
CLUSTER BY(sort_key)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		viols = doris.LintSchemaEvolution(base, nullable, doris.LintOptions{})
		if len(viols) != 1 || viols[0].Rule != doris.DORIS001_IMMUTABLE_KEY || viols[0].ColumnName != "sort_key" {
			t.Fatalf("expected single DORIS001_IMMUTABLE_KEY for nullability change on CLUSTER BY column, got %v", viols)
		}

		// Comment-only change on CLUSTER BY column allowed
		commentOnly := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.cb_evo (
    id VARCHAR(64) NOT NULL,
    sort_key VARCHAR(32) NOT NULL COMMENT 'updated',
    payload VARCHAR(64)
)
UNIQUE KEY(id)
CLUSTER BY(sort_key)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");`)
		if viols := doris.LintSchemaEvolution(base, commentOnly, doris.LintOptions{}); len(viols) != 0 {
			t.Fatalf("expected 0 violations for comment-only change on CLUSTER BY column, got %v", viols)
		}
	})
}

func TestLintTableAndEvolution_RowStoreColumns(t *testing.T) {
	t.Run("static validation", func(t *testing.T) {
		valid := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_ok (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64),
    note STRING,
    body TEXT
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "row_store_columns" = " `+"`id`"+`, MRN , note, body "
);`)
		if viols := doris.LintSchema(valid); len(viols) != 0 {
			t.Fatalf("expected 0 violations for valid row_store_columns (including STRING/TEXT/backticks), got %v", viols)
		}

		missing := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_missing (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64)
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "id, `+"`no_such_col`"+`");`)
		viols := doris.LintSchema(missing)
		if len(viols) != 1 || viols[0].Rule != doris.DORIS006_SAFE_TYPE_EVOLUTION || viols[0].ColumnName != "no_such_col" {
			t.Fatalf("expected DORIS006_SAFE_TYPE_EVOLUTION for missing row_store_columns column, got %v", viols)
		}

		for _, tc := range []struct {
			name    string
			colType string
		}{
			{"array", "ARRAY<INT>"},
			{"map", "MAP<VARCHAR(16), INT>"},
			{"struct", "STRUCT<a:INT, b:VARCHAR(16)>"},
			{"bitmap", "BITMAP"},
			{"hll", "HLL"},
			{"quantile_state", "QUANTILE_STATE"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_bad (
    id VARCHAR(64) NOT NULL,
    c `+tc.colType+`
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "id, c");`)
				viols := doris.LintSchema(s)
				if len(viols) != 1 || viols[0].Rule != doris.DORIS006_SAFE_TYPE_EVOLUTION || viols[0].ColumnName != "c" {
					t.Fatalf("expected single DORIS006_SAFE_TYPE_EVOLUTION for %s in row_store_columns, got %v", tc.colType, viols)
				}
			})
		}

		// VARIANT triggers both DORIS007 (forbidden column type) and DORIS006 (ineligible row_store_columns type).
		variantSchema := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_variant (
    id VARCHAR(64) NOT NULL,
    v VARIANT
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "id, v");`)
		var sawRSVariant bool
		for _, v := range doris.LintSchema(variantSchema) {
			if v.Rule == doris.DORIS006_SAFE_TYPE_EVOLUTION && v.ColumnName == "v" {
				sawRSVariant = true
			}
		}
		if !sawRSVariant {
			t.Fatalf("expected DORIS006_SAFE_TYPE_EVOLUTION for VARIANT in row_store_columns, got %v", doris.LintSchema(variantSchema))
		}
	})

	t.Run("evolution blocks dropping row_store_columns column", func(t *testing.T) {
		before := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_evo (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64),
    extra VARCHAR(64)
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "id, mrn");`)
		after := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_evo (
    id VARCHAR(64) NOT NULL,
    extra VARCHAR(64)
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "id, mrn");`)

		viols := doris.LintSchemaEvolution(before, after, doris.LintOptions{AllowDestructive: true})
		var sawDropRS bool
		for _, v := range viols {
			if v.Rule == doris.DORIS003_IMMUTABLE_DISTRIBUTION && v.ColumnName == "mrn" {
				sawDropRS = true
			}
		}
		if !sawDropRS {
			t.Fatalf("expected DORIS003_IMMUTABLE_DISTRIBUTION when dropping row_store_columns column mrn, got %v", viols)
		}

		// Dropping a column NOT in row_store_columns is allowed when AllowDestructive=true.
		dropUnrelated := mustParseSchema(t, `
CREATE TABLE internal.tenant_a.rs_evo (
    id VARCHAR(64) NOT NULL,
    mrn VARCHAR(64)
)
UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES ("row_store_columns" = "id, mrn");`)
		if viols := doris.LintSchemaEvolution(before, dropUnrelated, doris.LintOptions{AllowDestructive: true}); len(viols) != 0 {
			t.Fatalf("expected 0 violations dropping non-row-store column with AllowDestructive=true, got %v", viols)
		}
	})
}
