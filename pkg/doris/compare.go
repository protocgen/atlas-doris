package doris

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// DriftSeverity classifies the operational impact of a declarative schema drift finding.
type DriftSeverity string

const (
	DriftBreaking DriftSeverity = "breaking" // Immutable/structural: missing table/column, key, cluster_by, partition, distribution, buckets, immutable props
	DriftMutable  DriftSeverity = "mutable"  // Online-alterable: mutable properties, indexes, comments, safe widenings
	DriftInfo     DriftSeverity = "info"     // Informational / cosmetic (e.g. column reorder)
)

// DriftKind identifies the exact category of schema difference.
type DriftKind string

const (
	DriftTableMissing        DriftKind = "table_missing"
	DriftTableExtra          DriftKind = "table_extra"
	DriftColumnMissing       DriftKind = "column_missing"
	DriftColumnExtra         DriftKind = "column_extra"
	DriftColumnType          DriftKind = "column_type"
	DriftColumnNullability   DriftKind = "column_nullability"
	DriftColumnDefault       DriftKind = "column_default"
	DriftColumnAggType       DriftKind = "column_agg_type"
	DriftColumnComment       DriftKind = "column_comment"
	DriftColumnOrder         DriftKind = "column_order"
	DriftKeyChanged          DriftKind = "key_changed"
	DriftClusterByChanged    DriftKind = "cluster_by_changed"
	DriftPartitionChanged    DriftKind = "partition_changed"
	DriftDistributionChanged DriftKind = "distribution_changed"
	DriftBucketsChanged      DriftKind = "buckets_changed"
	DriftOrderByChanged      DriftKind = "order_by_changed"
	DriftRollupChanged       DriftKind = "rollup_changed"
	DriftIndexMissing        DriftKind = "index_missing"
	DriftIndexExtra          DriftKind = "index_extra"
	DriftIndexChanged        DriftKind = "index_changed"
	DriftTableCommentChanged DriftKind = "table_comment_changed"
	DriftPropertyMissing     DriftKind = "property_missing"
	DriftPropertyExtra       DriftKind = "property_extra"
	DriftPropertyChanged     DriftKind = "property_changed"
)

// DriftFinding represents a single deterministic difference between expected and actual schemas.
type DriftFinding struct {
	Table    string        `json:"table"`
	Dialect  string        `json:"dialect"`
	Kind     DriftKind     `json:"kind"`
	Severity DriftSeverity `json:"severity"`
	Object   string        `json:"object,omitempty"`
	Expected string        `json:"expected,omitempty"`
	Actual   string        `json:"actual,omitempty"`
	Message  string        `json:"message"`
}

// String formats a DriftFinding as a deterministic single-line human message.
func (f DriftFinding) String() string {
	obj := ""
	if f.Object != "" {
		obj = " " + f.Object
	}
	return fmt.Sprintf("[DRIFT][%s] %s (%s)%s: %s", f.Severity, f.Table, f.Kind, obj, f.Message)
}

// CompareReport is the deterministic output of CompareSchemas.
type CompareReport struct {
	TablesCompared int            `json:"tables_compared"`
	Findings       []DriftFinding `json:"findings"`
}

// HasDrift reports whether the report contains any findings.
func (r *CompareReport) HasDrift() bool {
	return r != nil && len(r.Findings) > 0
}

// HasSeverity reports whether the report contains at least one finding at or above min severity.
// Severity order: breaking > mutable > info.
func (r *CompareReport) HasSeverity(min DriftSeverity) bool {
	if r == nil {
		return false
	}
	minRank := severityRank(min)
	for _, f := range r.Findings {
		if severityRank(f.Severity) >= minRank {
			return true
		}
	}
	return false
}

func severityRank(s DriftSeverity) int {
	switch strings.ToLower(strings.TrimSpace(string(s))) {
	case string(DriftBreaking):
		return 3
	case string(DriftMutable):
		return 2
	case string(DriftInfo):
		return 1
	default:
		return 0
	}
}

// CompareOptions controls semantic normalization and filtering during drift detection.
type CompareOptions struct {
	Target                  string
	IncludeTables           []string
	IgnoreExtraTables       bool
	IgnoreMissingTables     bool
	IgnoreColumns           bool
	IgnoreComments          bool
	IgnoreColumnOrder       bool
	IgnoreBuckets           bool
	IgnoreIndexNames        bool
	IgnoreIndexTypes        []string
	IgnoreProperties        []string
	IgnorePropertyPrefixes  []string
	NormalizeDorisDefaults  bool
	NormalizeIcebergCatalog bool
}

// CompareSchemas compares expected (e.g. proto-generated) against actual (e.g. replayed migrations
// or live DB) without aborting on lint violations. Tables and findings are deterministically sorted.
func CompareSchemas(expected, actual *Schema, opts CompareOptions) *CompareReport {
	if expected == nil {
		expected = NewSchema()
	}
	if actual == nil {
		actual = NewSchema()
	}

	target := strings.ToLower(strings.TrimSpace(opts.Target))
	includeSet := make(map[string]bool, len(opts.IncludeTables))
	for _, raw := range opts.IncludeTables {
		k := normalizeLookupFilter(raw)
		if k != "" {
			includeSet[k] = true
		}
	}

	expTables := filterTablesForCompare(expected.Tables, target, includeSet)
	actTables := filterTablesForCompare(actual.Tables, target, includeSet)

	expByKey := make(map[string]*TableDef, len(expTables))
	actByKey := make(map[string]*TableDef, len(actTables))
	allKeysSet := make(map[string]bool, len(expTables)+len(actTables))
	for _, t := range expTables {
		k := compareTablePairKey(t, opts.NormalizeIcebergCatalog)
		expByKey[k] = t
		allKeysSet[k] = true
	}
	for _, t := range actTables {
		k := compareTablePairKey(t, opts.NormalizeIcebergCatalog)
		actByKey[k] = t
		allKeysSet[k] = true
	}

	allKeys := make([]string, 0, len(allKeysSet))
	for k := range allKeysSet {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)

	report := &CompareReport{}
	for _, k := range allKeys {
		et, hasExp := expByKey[k]
		at, hasAct := actByKey[k]
		switch {
		case hasExp && !hasAct:
			if opts.IgnoreMissingTables {
				continue
			}
			dialect := tableDialectLabel(et)
			report.TablesCompared++
			report.Findings = append(report.Findings, DriftFinding{
				Table:    et.CanonicalName(),
				Dialect:  dialect,
				Kind:     DriftTableMissing,
				Severity: DriftBreaking,
				Expected: et.CanonicalName(),
				Message:  fmt.Sprintf("table %s present in expected schema but missing in actual schema", et.CanonicalName()),
			})
		case !hasExp && hasAct:
			if opts.IgnoreExtraTables {
				continue
			}
			dialect := tableDialectLabel(at)
			report.TablesCompared++
			report.Findings = append(report.Findings, DriftFinding{
				Table:    at.CanonicalName(),
				Dialect:  dialect,
				Kind:     DriftTableExtra,
				Severity: DriftBreaking,
				Actual:   at.CanonicalName(),
				Message:  fmt.Sprintf("table %s present in actual schema but absent from expected schema", at.CanonicalName()),
			})
		case hasExp && hasAct:
			report.TablesCompared++
			report.Findings = append(report.Findings, CompareTable(et, at, opts)...)
		}
	}

	return report
}

// CompareTable compares a single pair of expected and actual TableDef values deterministically.
func CompareTable(expected, actual *TableDef, opts CompareOptions) []DriftFinding {
	if expected == nil || actual == nil {
		return nil
	}
	tblName := expected.CanonicalName()
	if tblName == "" {
		tblName = actual.CanonicalName()
	}
	dialect := tableDialectLabel(expected)
	var findings []DriftFinding

	add := func(kind DriftKind, sev DriftSeverity, obj, expVal, actVal, msg string) {
		findings = append(findings, DriftFinding{
			Table:    tblName,
			Dialect:  dialect,
			Kind:     kind,
			Severity: sev,
			Object:   obj,
			Expected: expVal,
			Actual:   actVal,
			Message:  msg,
		})
	}

	// 1. Key model & key column order.
	if !keysEqualCI(expected.Key, actual.Key) {
		expKey := formatKeyDebug(expected.Key)
		actKey := formatKeyDebug(actual.Key)
		add(DriftKeyChanged, DriftBreaking, "key", expKey, actKey,
			fmt.Sprintf("expected %s, got %s", expKey, actKey))
	}

	// 2. CLUSTER BY.
	if !stringSlicesEqualCI(expected.ClusterBy, actual.ClusterBy) {
		expCB := strings.Join(expected.ClusterBy, ", ")
		actCB := strings.Join(actual.ClusterBy, ", ")
		add(DriftClusterByChanged, DriftBreaking, "cluster_by", expCB, actCB,
			fmt.Sprintf("expected (%s), got (%s)", expCB, actCB))
	}

	// 3. Partition clause.
	if !partitionStrategyEqual(expected.Partition, actual.Partition) {
		expPart := formatPartitionDebug(expected.Partition)
		actPart := formatPartitionDebug(actual.Partition)
		add(DriftPartitionChanged, DriftBreaking, "partition", expPart, actPart,
			fmt.Sprintf("expected %s, got %s", expPart, actPart))
	}

	// 4. Distribution (kind, ordered columns) and BUCKETS separately.
	expDistKind, expDistCols, expBuckets := distributionParts(expected.Distribution)
	actDistKind, actDistCols, actBuckets := distributionParts(actual.Distribution)
	if expDistKind != actDistKind || !stringSlicesEqualCI(expDistCols, actDistCols) {
		expD := formatDistributionColsDebug(expected.Distribution)
		actD := formatDistributionColsDebug(actual.Distribution)
		add(DriftDistributionChanged, DriftBreaking, "distribution", expD, actD,
			fmt.Sprintf("expected %s, got %s", expD, actD))
	}
	if !opts.IgnoreBuckets && normalizeBucketSpec(expBuckets) != normalizeBucketSpec(actBuckets) {
		expB := normalizeBucketSpec(expBuckets)
		actB := normalizeBucketSpec(actBuckets)
		add(DriftBucketsChanged, DriftBreaking, "buckets", expB, actB,
			fmt.Sprintf("expected BUCKETS %s, got BUCKETS %s", expB, actB))
	}

	// 5. ORDER BY.
	if !stringSlicesEqualCI(expected.OrderBy, actual.OrderBy) {
		expOB := strings.Join(expected.OrderBy, ", ")
		actOB := strings.Join(actual.OrderBy, ", ")
		add(DriftOrderByChanged, DriftBreaking, "order_by", expOB, actOB,
			fmt.Sprintf("expected (%s), got (%s)", expOB, actOB))
	}

	// 6. Rollups.
	expRollups := canonicalRollups(expected.Rollups)
	actRollups := canonicalRollups(actual.Rollups)
	if expRollups != actRollups {
		add(DriftRollupChanged, DriftMutable, "rollups", expRollups, actRollups,
			fmt.Sprintf("expected [%s], got [%s]", expRollups, actRollups))
	}

	// 7. Table comment.
	if !opts.IgnoreComments && expected.IsDorisInternalTable() {
		expC := effectiveDorisTableComment(expected)
		actC := effectiveDorisTableComment(actual)
		if expC != actC {
			add(DriftTableCommentChanged, DriftMutable, "comment", expC, actC,
				fmt.Sprintf("expected %q, got %q", expC, actC))
		}
	}

	// 8. Columns (optional).
	if !opts.IgnoreColumns {
		findings = append(findings, compareTableColumns(tblName, dialect, expected, actual, opts)...)
	}

	// 9. Secondary indexes.
	findings = append(findings, compareTableIndexes(tblName, dialect, expected.Indexes, actual.Indexes, opts)...)

	// 10. Properties (symmetric, Doris 4.2 normalized).
	findings = append(findings, compareTableProperties(tblName, dialect, expected, actual, opts)...)

	return findings
}

func compareTableColumns(tblName, dialect string, expected, actual *TableDef, opts CompareOptions) []DriftFinding {
	var findings []DriftFinding
	isIceberg := expected.IsIcebergTable()

	expByName := make(map[string]*ColumnDef, len(expected.Columns))
	for _, c := range expected.Columns {
		if c != nil {
			expByName[c.Name] = c
		}
	}
	actByName := make(map[string]*ColumnDef, len(actual.Columns))
	actPos := make(map[string]int, len(actual.Columns))
	for i, c := range actual.Columns {
		if c != nil {
			actByName[c.Name] = c
			actPos[c.Name] = i
		}
	}

	// Track shared column order for DriftColumnOrder.
	var expShared, actShared []string
	for _, ec := range expected.Columns {
		if ec == nil {
			continue
		}
		ac, ok := actByName[ec.Name]
		if !ok {
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftColumnMissing, Severity: DriftBreaking,
				Object: ec.Name, Expected: FormatColumnDef(ec),
				Message: fmt.Sprintf("column %q missing in actual schema", ec.Name),
			})
			continue
		}
		expShared = append(expShared, ec.Name)
		typeMatch := TypesSemanticallyEqual(ec.Type, ac.Type) ||
			(isIceberg && IsIcebergVarcharStringCompatible(ec.Type, ac.Type))
		if !typeMatch {
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftColumnType, Severity: DriftBreaking,
				Object: ec.Name, Expected: NormalizeType(ec.Type), Actual: NormalizeType(ac.Type),
				Message: fmt.Sprintf("expected type %s, got %s", NormalizeType(ec.Type), NormalizeType(ac.Type)),
			})
		}
		if ec.Nullable != ac.Nullable {
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftColumnNullability, Severity: DriftBreaking,
				Object: ec.Name, Expected: fmt.Sprintf("nullable=%t", ec.Nullable), Actual: fmt.Sprintf("nullable=%t", ac.Nullable),
				Message: fmt.Sprintf("expected nullable=%t, got nullable=%t", ec.Nullable, ac.Nullable),
			})
		}
		if !strings.EqualFold(strings.TrimSpace(ec.AggType), strings.TrimSpace(ac.AggType)) {
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftColumnAggType, Severity: DriftBreaking,
				Object: ec.Name, Expected: ec.AggType, Actual: ac.AggType,
				Message: fmt.Sprintf("expected agg_type %q, got %q", ec.AggType, ac.AggType),
			})
		}
		if ec.HasDefault != ac.HasDefault || ec.Default != ac.Default {
			expDef := "<none>"
			if ec.HasDefault {
				expDef = fmt.Sprintf("%q", ec.Default)
			}
			actDef := "<none>"
			if ac.HasDefault {
				actDef = fmt.Sprintf("%q", ac.Default)
			}
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftColumnDefault, Severity: DriftMutable,
				Object: ec.Name, Expected: expDef, Actual: actDef,
				Message: fmt.Sprintf("expected default %s, got %s", expDef, actDef),
			})
		}
		if !opts.IgnoreComments && ec.Comment != ac.Comment {
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftColumnComment, Severity: DriftMutable,
				Object: ec.Name, Expected: ec.Comment, Actual: ac.Comment,
				Message: fmt.Sprintf("expected comment %q, got %q", ec.Comment, ac.Comment),
			})
		}
	}

	var extraNames []string
	for _, ac := range actual.Columns {
		if ac == nil {
			continue
		}
		if _, ok := expByName[ac.Name]; ok {
			actShared = append(actShared, ac.Name)
		} else {
			extraNames = append(extraNames, ac.Name)
		}
	}
	sort.Strings(extraNames)
	for _, name := range extraNames {
		ac := actByName[name]
		findings = append(findings, DriftFinding{
			Table: tblName, Dialect: dialect, Kind: DriftColumnExtra, Severity: DriftBreaking,
			Object: name, Actual: FormatColumnDef(ac),
			Message: fmt.Sprintf("extra column %q present in actual schema", name),
		})
	}

	if !opts.IgnoreColumnOrder && len(expShared) == len(actShared) && !stringSlicesEqual(expShared, actShared) {
		findings = append(findings, DriftFinding{
			Table: tblName, Dialect: dialect, Kind: DriftColumnOrder, Severity: DriftInfo,
			Object: "columns", Expected: strings.Join(expShared, ", "), Actual: strings.Join(actShared, ", "),
			Message: fmt.Sprintf("shared column order differs (expected [%s], got [%s])", strings.Join(expShared, ", "), strings.Join(actShared, ", ")),
		})
	}

	return findings
}

func compareTableIndexes(tblName, dialect string, expected, actual []*IndexDef, opts CompareOptions) []DriftFinding {
	ignoredTypes := make(map[string]bool, len(opts.IgnoreIndexTypes))
	for _, t := range opts.IgnoreIndexTypes {
		if u := strings.ToUpper(strings.TrimSpace(t)); u != "" {
			ignoredTypes[u] = true
		}
	}
	filterIdxs := func(in []*IndexDef) []*IndexDef {
		out := make([]*IndexDef, 0, len(in))
		for _, idx := range in {
			if idx == nil {
				continue
			}
			if ignoredTypes[normalizeIndexUsing(idx.Using)] {
				continue
			}
			out = append(out, idx)
		}
		return out
	}

	expIdxs := filterIdxs(expected)
	actIdxs := filterIdxs(actual)

	matchedExp := make([]bool, len(expIdxs))
	matchedAct := make([]bool, len(actIdxs))
	var findings []DriftFinding

	// Pass 1: exact name (case-insensitive) match.
	for ei, eIdx := range expIdxs {
		for ai, aIdx := range actIdxs {
			if matchedAct[ai] {
				continue
			}
			if strings.EqualFold(eIdx.Name, aIdx.Name) {
				matchedExp[ei] = true
				matchedAct[ai] = true
				if !indexesCompareEqual(eIdx, aIdx, opts.IgnoreComments) {
					expS := canonicalIndexDebug(eIdx, opts.IgnoreComments)
					actS := canonicalIndexDebug(aIdx, opts.IgnoreComments)
					findings = append(findings, DriftFinding{
						Table: tblName, Dialect: dialect, Kind: DriftIndexChanged, Severity: DriftMutable,
						Object: eIdx.Name, Expected: expS, Actual: actS,
						Message: fmt.Sprintf("index %q differs: expected %s, got %s", eIdx.Name, expS, actS),
					})
				}
				break
			}
		}
	}

	// Pass 2: if IgnoreIndexNames, match remaining single-column indexes semantically.
	if opts.IgnoreIndexNames {
		for ei, eIdx := range expIdxs {
			if matchedExp[ei] {
				continue
			}
			for ai, aIdx := range actIdxs {
				if matchedAct[ai] {
					continue
				}
				if !opts.IgnoreComments && eIdx.Comment != aIdx.Comment {
					continue
				}
				if singleColumnIndexesSemanticallyEqual(eIdx, aIdx) {
					matchedExp[ei] = true
					matchedAct[ai] = true
					break
				}
			}
		}
	}

	var missing []*IndexDef
	for ei, eIdx := range expIdxs {
		if !matchedExp[ei] {
			missing = append(missing, eIdx)
		}
	}
	sort.Slice(missing, func(i, j int) bool {
		return canonicalIndexSortKey(missing[i]) < canonicalIndexSortKey(missing[j])
	})
	for _, eIdx := range missing {
		expS := canonicalIndexDebug(eIdx, opts.IgnoreComments)
		findings = append(findings, DriftFinding{
			Table: tblName, Dialect: dialect, Kind: DriftIndexMissing, Severity: DriftMutable,
			Object: eIdx.Name, Expected: expS,
			Message: fmt.Sprintf("index %q (%s) missing in actual schema", eIdx.Name, expS),
		})
	}

	var extra []*IndexDef
	for ai, aIdx := range actIdxs {
		if !matchedAct[ai] {
			extra = append(extra, aIdx)
		}
	}
	sort.Slice(extra, func(i, j int) bool {
		return canonicalIndexSortKey(extra[i]) < canonicalIndexSortKey(extra[j])
	})
	for _, aIdx := range extra {
		actS := canonicalIndexDebug(aIdx, opts.IgnoreComments)
		findings = append(findings, DriftFinding{
			Table: tblName, Dialect: dialect, Kind: DriftIndexExtra, Severity: DriftMutable,
			Object: aIdx.Name, Actual: actS,
			Message: fmt.Sprintf("extra index %q (%s) present in actual schema", aIdx.Name, actS),
		})
	}

	sort.SliceStable(findings, func(i, j int) bool {
		if findings[i].Kind != findings[j].Kind {
			return findings[i].Kind < findings[j].Kind
		}
		return findings[i].Object < findings[j].Object
	})
	return findings
}

func indexesCompareEqual(a, b *IndexDef, ignoreComments bool) bool {
	if !stringSlicesEqualCI(a.Columns, b.Columns) {
		return false
	}
	if normalizeIndexUsing(a.Using) != normalizeIndexUsing(b.Using) {
		return false
	}
	if !ignoreComments && a.Comment != b.Comment {
		return false
	}
	return normalizedIndexPropsEqual(a.Using, a.Properties, b.Properties)
}

func compareTableProperties(tblName, dialect string, expected, actual *TableDef, opts CompareOptions) []DriftFinding {
	ignoredKeys := make(map[string]bool, len(opts.IgnoreProperties))
	for _, k := range opts.IgnoreProperties {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			ignoredKeys[trimmed] = true
		}
	}
	isIgnored := func(k string) bool {
		if ignoredKeys[k] {
			return true
		}
		for _, pfx := range opts.IgnorePropertyPrefixes {
			if pfx != "" && strings.HasPrefix(k, pfx) {
				return true
			}
		}
		return false
	}

	expRaw := expected.PropertyMap()
	actRaw := actual.PropertyMap()
	isDoris := expected.IsDorisInternalTable()

	var findings []DriftFinding
	handled := make(map[string]bool)

	// 1. Joint row-store normalization (store_row_column + row_store_columns).
	if isDoris && !isIgnored("store_row_column") && !isIgnored("row_store_columns") {
		handled["store_row_column"] = true
		handled["row_store_columns"] = true
		expRS := normalizeRowStoreConfig(expRaw)
		actRS := normalizeRowStoreConfig(actRaw)
		if expRS != actRS {
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftPropertyChanged, Severity: DriftBreaking,
				Object: "store_row_column/row_store_columns", Expected: expRS, Actual: actRS,
				Message: fmt.Sprintf("expected row store %s, got %s", expRS, actRS),
			})
		}
	}

	// 2. Grouped dynamic_partition.* normalization (disabled == disabled ignoring dormant sub-keys).
	skipDyn := false
	for _, pfx := range opts.IgnorePropertyPrefixes {
		if pfx != "" && strings.HasPrefix("dynamic_partition.", pfx) {
			skipDyn = true
			break
		}
	}
	if isDoris && !skipDyn {
		expBuckets := ""
		if expected.Distribution != nil {
			expBuckets = expected.Distribution.Buckets
		}
		actBuckets := ""
		if actual.Distribution != nil {
			actBuckets = actual.Distribution.Buckets
		}
		expDyn := normalizeDynamicPartitionMap(expRaw, expBuckets, opts.NormalizeDorisDefaults)
		actDyn := normalizeDynamicPartitionMap(actRaw, actBuckets, opts.NormalizeDorisDefaults)
		for k := range expRaw {
			if strings.HasPrefix(k, "dynamic_partition.") {
				handled[k] = true
			}
		}
		for k := range actRaw {
			if strings.HasPrefix(k, "dynamic_partition.") {
				handled[k] = true
			}
		}
		dynKeys := make(map[string]bool, len(expDyn)+len(actDyn))
		for k := range expDyn {
			if !isIgnored(k) {
				dynKeys[k] = true
			}
		}
		for k := range actDyn {
			if !isIgnored(k) {
				dynKeys[k] = true
			}
		}
		sortedDyn := sortedMapKeys(dynKeys)
		for _, k := range sortedDyn {
			ev, hasE := expDyn[k]
			av, hasA := actDyn[k]
			if hasE && !hasA {
				findings = append(findings, DriftFinding{
					Table: tblName, Dialect: dialect, Kind: DriftPropertyMissing, Severity: DriftMutable,
					Object: k, Expected: ev,
					Message: fmt.Sprintf("property %q expected %q, missing in actual schema", k, ev),
				})
			} else if !hasE && hasA {
				findings = append(findings, DriftFinding{
					Table: tblName, Dialect: dialect, Kind: DriftPropertyExtra, Severity: DriftMutable,
					Object: k, Actual: av,
					Message: fmt.Sprintf("extra property %q = %q in actual schema", k, av),
				})
			} else if ev != av {
				findings = append(findings, DriftFinding{
					Table: tblName, Dialect: dialect, Kind: DriftPropertyChanged, Severity: DriftMutable,
					Object: k, Expected: ev, Actual: av,
					Message: fmt.Sprintf("property %q expected %q, got %q", k, ev, av),
				})
			}
		}
	}

	// 3. Remaining individual properties (symmetric).
	isCloud := strings.TrimSpace(expRaw["storage_vault_name"]) != "" ||
		strings.TrimSpace(actRaw["storage_vault_name"]) != ""
	expNorm := normalizeRemainingProperties(expRaw, expected, opts.NormalizeDorisDefaults, isCloud, handled, isIgnored)
	actNorm := normalizeRemainingProperties(actRaw, actual, opts.NormalizeDorisDefaults, isCloud, handled, isIgnored)

	// Handle Iceberg compression_codec <-> write.parquet.compression-codec symmetry.
	if !isDoris {
		alignIcebergCodecAlias(expNorm, actNorm)
	}

	// Handle replication_num <-> replication_allocation symmetry for non-cloud tables.
	if isDoris && !isCloud {
		alignReplicationAlias(expNorm, actNorm)
	}

	allKeys := make(map[string]bool, len(expNorm)+len(actNorm))
	for k := range expNorm {
		allKeys[k] = true
	}
	for k := range actNorm {
		allKeys[k] = true
	}
	for _, k := range sortedMapKeys(allKeys) {
		ev, hasE := expNorm[k]
		av, hasA := actNorm[k]
		sev := propertyDriftSeverity(k, isCloud)
		switch {
		case hasE && !hasA:
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftPropertyMissing, Severity: sev,
				Object: k, Expected: ev,
				Message: fmt.Sprintf("property %q expected %q, missing in actual schema", k, ev),
			})
		case !hasE && hasA:
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftPropertyExtra, Severity: sev,
				Object: k, Actual: av,
				Message: fmt.Sprintf("extra property %q = %q in actual schema", k, av),
			})
		case ev != av:
			findings = append(findings, DriftFinding{
				Table: tblName, Dialect: dialect, Kind: DriftPropertyChanged, Severity: sev,
				Object: k, Expected: ev, Actual: av,
				Message: fmt.Sprintf("property %q expected %q, got %q", k, ev, av),
			})
		}
	}

	return findings
}

func propertyDriftSeverity(key string, isCloud bool) DriftSeverity {
	switch key {
	case "colocate_with",
		"compaction_policy",
		"file_cache_ttl_seconds",
		"group_commit_interval_ms",
		"bloom_filter_columns",
		"enable_single_replica_compaction",
		"compression_codec":
		return DriftMutable
	case "replication_num", "replication_allocation":
		if isCloud {
			return DriftBreaking
		}
		return DriftMutable
	}
	if strings.HasPrefix(key, "write.parquet.") || strings.HasPrefix(key, "dynamic_partition.") {
		return DriftMutable
	}
	return DriftBreaking
}

func normalizeRemainingProperties(
	raw map[string]string,
	tbl *TableDef,
	normDefaults bool,
	isCloud bool,
	handled map[string]bool,
	isIgnored func(string) bool,
) map[string]string {
	out := make(map[string]string, len(raw))
	isDoris := tbl != nil && tbl.IsDorisInternalTable()
	for k, v := range raw {
		if handled[k] || isIgnored(k) {
			continue
		}
		if isDoris && normDefaults {
			switch k {
			case "enable_unique_key_merge_on_write":
				if tbl.Key != nil && tbl.Key.Kind == KeyUnique && strings.EqualFold(strings.TrimSpace(v), "true") {
					continue
				}
			case "light_schema_change":
				if strings.EqualFold(strings.TrimSpace(v), "true") {
					continue
				}
			case "compaction_policy":
				if normalizeCompactionPolicy(v) == "size_based" {
					continue
				}
			case "file_cache_ttl_seconds":
				if normalizeFileCacheTTL(v) == "0" {
					continue
				}
			case "group_commit_interval_ms":
				if normalizeGroupCommitInterval(v) == "10000" {
					continue
				}
			case "enable_single_replica_compaction":
				if normalizeBoolPropertyDefaultFalse(v) == "false" {
					continue
				}
			case "replication_allocation":
				if isCloud {
					if cnt, ok := replicationCountFromAllocation(v); ok && cnt == "1" {
						continue
					}
				}
			case "bloom_filter_columns":
				if normalizeBloomFilterColumns(v) == "" {
					continue
				}
			case "colocate_with", "function_column.sequence_col":
				if strings.Trim(strings.TrimSpace(v), "`") == "" {
					continue
				}
			}
		}
		switch k {
		case "bloom_filter_columns":
			nv := normalizeBloomFilterColumns(v)
			if nv != "" {
				out[k] = nv
			}
		case "compaction_policy":
			out[k] = normalizeCompactionPolicy(v)
		case "file_cache_ttl_seconds":
			out[k] = normalizeFileCacheTTL(v)
		case "group_commit_interval_ms":
			out[k] = normalizeGroupCommitInterval(v)
		case "enable_unique_key_merge_on_write", "light_schema_change", "enable_single_replica_compaction":
			out[k] = strings.ToLower(strings.TrimSpace(v))
		case "function_column.sequence_col":
			nv := strings.ToLower(strings.Trim(strings.TrimSpace(v), "`"))
			if nv != "" {
				out[k] = nv
			}
		case "colocate_with":
			nv := strings.TrimSpace(v)
			if nv != "" {
				out[k] = nv
			}
		case "compression", "compression_codec", "write.parquet.compression-codec":
			out[k] = strings.ToLower(strings.TrimSpace(v))
		default:
			out[k] = strings.TrimSpace(v)
		}
	}
	return out
}

func alignIcebergCodecAlias(expNorm, actNorm map[string]string) {
	ev, hasE := expNorm["write.parquet.compression-codec"]
	av, hasA := actNorm["compression_codec"]
	if hasE && hasA && strings.EqualFold(ev, av) {
		delete(expNorm, "write.parquet.compression-codec")
		delete(actNorm, "compression_codec")
		return
	}
	ev2, hasE2 := expNorm["compression_codec"]
	av2, hasA2 := actNorm["write.parquet.compression-codec"]
	if hasE2 && hasA2 && strings.EqualFold(ev2, av2) {
		delete(expNorm, "compression_codec")
		delete(actNorm, "write.parquet.compression-codec")
	}
}

func alignReplicationAlias(expNorm, actNorm map[string]string) {
	if ev, hasE := expNorm["replication_num"]; hasE {
		if alloc, hasA := actNorm["replication_allocation"]; hasA {
			if cnt, ok := replicationCountFromAllocation(alloc); ok && cnt == strings.TrimSpace(ev) {
				delete(expNorm, "replication_num")
				delete(actNorm, "replication_allocation")
			}
		}
	}
	if alloc, hasE := expNorm["replication_allocation"]; hasE {
		if av, hasA := actNorm["replication_num"]; hasA {
			if cnt, ok := replicationCountFromAllocation(alloc); ok && cnt == strings.TrimSpace(av) {
				delete(expNorm, "replication_allocation")
				delete(actNorm, "replication_num")
			}
		}
	}
}

// --- Shared Doris 4.2 canonical normalization helpers ---

func normalizeBloomFilterColumns(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	seen := make(map[string]bool)
	var cols []string
	for _, part := range strings.Split(trimmed, ",") {
		c := strings.ToLower(strings.Trim(strings.TrimSpace(part), "`"))
		if c != "" && !seen[c] {
			seen[c] = true
			cols = append(cols, c)
		}
	}
	sort.Strings(cols)
	return strings.Join(cols, ",")
}

func normalizeRowStoreConfig(props map[string]string) string {
	rsRaw := strings.TrimSpace(props["row_store_columns"])
	if rsRaw != "" {
		seen := make(map[string]bool)
		var cols []string
		for _, part := range strings.Split(rsRaw, ",") {
			c := strings.ToLower(strings.Trim(strings.TrimSpace(part), "`"))
			if c != "" && !seen[c] {
				seen[c] = true
				cols = append(cols, c)
			}
		}
		sort.Strings(cols)
		if len(cols) > 0 {
			return "subset(" + strings.Join(cols, ",") + ")"
		}
	}
	if strings.EqualFold(strings.TrimSpace(props["store_row_column"]), "true") {
		return "all"
	}
	return "none"
}

func normalizeCompactionPolicy(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "size_based"
	}
	return s
}

func normalizeFileCacheTTL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "0"
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		// Preserve invalid/negative strings raw so drift catches them.
		return s
	}
	return strconv.FormatInt(n, 10)
}

func normalizeGroupCommitInterval(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "10000"
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return s
	}
	return strconv.FormatInt(n, 10)
}

func normalizeBoolPropertyDefaultFalse(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "false"
	}
	return s
}

func normalizeEffectiveMoW(t *TableDef) string {
	if t == nil {
		return ""
	}
	v, ok := t.GetProperty("enable_unique_key_merge_on_write")
	if !ok || strings.TrimSpace(v) == "" {
		if t.Key != nil && t.Key.Kind == KeyUnique {
			return "true"
		}
		return ""
	}
	return strings.ToLower(strings.TrimSpace(v))
}

func normalizeEffectiveLightSchemaChange(props map[string]string) string {
	v := strings.TrimSpace(props["light_schema_change"])
	if v == "" {
		return "true"
	}
	return strings.ToLower(v)
}

func normalizeDynamicPartitionMap(props map[string]string, tableBuckets string, normDefaults bool) map[string]string {
	hasAny := false
	for k := range props {
		if strings.HasPrefix(k, "dynamic_partition.") {
			hasAny = true
			break
		}
	}
	if !hasAny {
		return map[string]string{}
	}
	enabled := strings.EqualFold(strings.TrimSpace(props["dynamic_partition.enable"]), "true")
	if !enabled {
		// When dynamic_partition.enable is false (or omitted), Doris ignores all dormant sub-keys.
		return map[string]string{}
	}

	out := map[string]string{
		"dynamic_partition.enable": "true",
	}
	timeUnit := strings.ToUpper(strings.TrimSpace(props["dynamic_partition.time_unit"]))
	if timeUnit != "" {
		out["dynamic_partition.time_unit"] = timeUnit
	}

	if startRaw := strings.TrimSpace(props["dynamic_partition.start"]); startRaw != "" {
		if n, err := strconv.ParseInt(startRaw, 10, 64); err == nil {
			startStr := strconv.FormatInt(n, 10)
			if !normDefaults || startStr != "-2147483648" {
				out["dynamic_partition.start"] = startStr
			}
		} else {
			out["dynamic_partition.start"] = startRaw
		}
	}
	if endRaw := strings.TrimSpace(props["dynamic_partition.end"]); endRaw != "" {
		if n, err := strconv.ParseInt(endRaw, 10, 64); err == nil {
			out["dynamic_partition.end"] = strconv.FormatInt(n, 10)
		} else {
			out["dynamic_partition.end"] = endRaw
		}
	}
	if prefix := strings.TrimSpace(props["dynamic_partition.prefix"]); prefix != "" {
		out["dynamic_partition.prefix"] = prefix
	}

	createHist := strings.EqualFold(strings.TrimSpace(props["dynamic_partition.create_history_partition"]), "true")
	if createHist {
		out["dynamic_partition.create_history_partition"] = "true"
		if histRaw := strings.TrimSpace(props["dynamic_partition.history_partition_num"]); histRaw != "" {
			if n, err := strconv.Atoi(histRaw); err == nil {
				if !normDefaults || n != -1 {
					out["dynamic_partition.history_partition_num"] = strconv.Itoa(n)
				}
			} else {
				out["dynamic_partition.history_partition_num"] = histRaw
			}
		}
	} else if histRaw := strings.TrimSpace(props["dynamic_partition.history_partition_num"]); histRaw != "" && !normDefaults {
		out["dynamic_partition.history_partition_num"] = histRaw
	}

	if bRaw := strings.TrimSpace(props["dynamic_partition.buckets"]); bRaw != "" {
		nb := normalizeBucketSpec(bRaw)
		if !normDefaults || tableBuckets == "" || nb != normalizeBucketSpec(tableBuckets) {
			out["dynamic_partition.buckets"] = nb
		}
	}

	if timeUnit == "WEEK" {
		if dow := strings.TrimSpace(props["dynamic_partition.start_day_of_week"]); dow != "" && (!normDefaults || dow != "1") {
			out["dynamic_partition.start_day_of_week"] = dow
		}
	}
	if timeUnit == "MONTH" {
		if dom := strings.TrimSpace(props["dynamic_partition.start_day_of_month"]); dom != "" && (!normDefaults || dom != "1") {
			out["dynamic_partition.start_day_of_month"] = dom
		}
	}

	for k, v := range props {
		if !strings.HasPrefix(k, "dynamic_partition.") {
			continue
		}
		switch k {
		case "dynamic_partition.enable",
			"dynamic_partition.time_unit",
			"dynamic_partition.start",
			"dynamic_partition.end",
			"dynamic_partition.prefix",
			"dynamic_partition.create_history_partition",
			"dynamic_partition.history_partition_num",
			"dynamic_partition.buckets",
			"dynamic_partition.start_day_of_week",
			"dynamic_partition.start_day_of_month":
			continue
		case "dynamic_partition.reserved_history_periods":
			if normDefaults && (strings.EqualFold(strings.TrimSpace(v), "NULL") || strings.TrimSpace(v) == "") {
				continue
			}
		case "dynamic_partition.hot_partition_num":
			if normDefaults && (strings.TrimSpace(v) == "0" || strings.TrimSpace(v) == "") {
				continue
			}
		case "dynamic_partition.storage_policy":
			if normDefaults && strings.TrimSpace(v) == "" {
				continue
			}
		case "dynamic_partition.replication_allocation":
			if normDefaults {
				if cnt, ok := replicationCountFromAllocation(v); ok && cnt == "1" {
					continue
				}
			}
		}
		out[k] = strings.TrimSpace(v)
	}

	return out
}

func normalizePartitionExpr(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Strip backticks and collapse whitespace outside single/double quotes.
	var b strings.Builder
	b.Grow(len(s))
	var inSingle, inDouble bool
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch >= 'A' && ch <= 'Z' {
				ch = ch - 'A' + 'a'
			}
			b.WriteByte(ch)
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		if inDouble {
			if ch == '"' {
				b.WriteByte('\'')
				inDouble = false
			} else {
				if ch >= 'A' && ch <= 'Z' {
					ch = ch - 'A' + 'a'
				}
				b.WriteByte(ch)
			}
			continue
		}
		switch ch {
		case '`':
			continue
		case '\'':
			inSingle = true
			b.WriteByte('\'')
		case '"':
			inDouble = true
			b.WriteByte('\'')
		case ' ', '\t', '\n', '\r':
			continue
		case ',':
			b.WriteString(", ")
		default:
			if ch >= 'A' && ch <= 'Z' {
				ch = ch - 'A' + 'a'
			}
			b.WriteByte(ch)
		}
	}
	return b.String()
}

func normalizeBucketSpec(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.EqualFold(s, "AUTO") {
		return "AUTO"
	}
	if n, err := strconv.Atoi(s); err == nil && n > 0 {
		return strconv.Itoa(n)
	}
	// Preserve template placeholders like ${TENANT_BUCKETS}, ${TENANT_SMALL_BUCKETS}, ${TENANT_CONFIG_BUCKETS} exactly.
	return s
}

func normalizeIndexPropertiesWithDefaults(using string, props []Property) map[string]string {
	out := make(map[string]string, len(props))
	for _, p := range props {
		k := strings.ToLower(strings.TrimSpace(p.Key))
		v := strings.ToLower(strings.TrimSpace(p.Value))
		if k == "" {
			continue
		}
		out[k] = v
	}

	switch normalizeIndexUsing(using) {
	case "INVERTED":
		if out["parser"] == "none" || out["parser"] == "" {
			delete(out, "parser")
			delete(out, "lower_case")
			delete(out, "support_phrase")
		} else {
			if out["lower_case"] == "true" {
				delete(out, "lower_case")
			}
			if out["support_phrase"] == "false" {
				delete(out, "support_phrase")
			}
		}
	case "ANN":
		if out["quantizer"] == "flat" {
			delete(out, "quantizer")
		}
		if out["index_type"] == "hnsw" {
			if out["max_degree"] == "32" {
				delete(out, "max_degree")
			}
			if out["ef_construction"] == "40" {
				delete(out, "ef_construction")
			}
		}
		for _, intKey := range []string{"dim", "nlist", "max_degree", "ef_construction"} {
			if raw, ok := out[intKey]; ok {
				if n, err := strconv.Atoi(raw); err == nil {
					out[intKey] = strconv.Itoa(n)
				}
			}
		}
	case "NGRAM_BF":
		for _, intKey := range []string{"gram_size", "bf_size"} {
			if raw, ok := out[intKey]; ok {
				if n, err := strconv.Atoi(raw); err == nil {
					out[intKey] = strconv.Itoa(n)
				}
			}
		}
	}
	return out
}

func normalizedIndexPropsEqual(using string, a, b []Property) bool {
	pa := normalizeIndexPropertiesWithDefaults(using, a)
	pb := normalizeIndexPropertiesWithDefaults(using, b)
	if len(pa) != len(pb) {
		return false
	}
	for k, v := range pa {
		if vb, ok := pb[k]; !ok || v != vb {
			return false
		}
	}
	return true
}

func keysEqualCI(a, b *KeyClause) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(string(a.Kind), string(b.Kind)) && stringSlicesEqualCI(a.Columns, b.Columns)
}

func stringSlicesEqualCI(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(strings.Trim(strings.TrimSpace(a[i]), "`"), strings.Trim(strings.TrimSpace(b[i]), "`")) {
			return false
		}
	}
	return true
}

func distributionParts(d *DistributionClause) (kind string, cols []string, buckets string) {
	if d == nil {
		return "", nil, ""
	}
	return strings.ToUpper(strings.TrimSpace(d.Kind)), d.Columns, d.Buckets
}

func formatDistributionColsDebug(d *DistributionClause) string {
	if d == nil {
		return "<none>"
	}
	if strings.EqualFold(d.Kind, "RANDOM") {
		return "RANDOM"
	}
	return fmt.Sprintf("HASH(%s)", strings.Join(d.Columns, ", "))
}

func formatPartitionDebug(p *PartitionClause) string {
	if p == nil {
		return "<unpartitioned>"
	}
	prefix := ""
	if p.Auto {
		prefix = "AUTO "
	}
	if strings.TrimSpace(p.RawExpr) != "" {
		return fmt.Sprintf("%s%s(%s)", prefix, strings.ToUpper(p.Kind), normalizePartitionExpr(p.RawExpr))
	}
	return fmt.Sprintf("%s%s(%s)", prefix, strings.ToUpper(p.Kind), strings.Join(p.Columns, ", "))
}

func canonicalRollups(rollups []*RollupDef) string {
	if len(rollups) == 0 {
		return ""
	}
	parts := make([]string, 0, len(rollups))
	for _, r := range rollups {
		if r == nil {
			continue
		}
		cols := make([]string, len(r.Columns))
		for i, c := range r.Columns {
			cols[i] = strings.ToLower(strings.Trim(strings.TrimSpace(c), "`"))
		}
		parts = append(parts, strings.ToLower(strings.TrimSpace(r.Name))+"("+strings.Join(cols, ",")+")")
	}
	sort.Strings(parts)
	return strings.Join(parts, "; ")
}

func canonicalIndexDebug(idx *IndexDef, ignoreComments bool) string {
	using := normalizeIndexUsing(idx.Using)
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		cols[i] = normalizeIndexColumnName(c)
	}
	props := normalizeIndexPropertiesWithDefaults(using, idx.Properties)
	pKeys := sortedMapKeys(toBoolMap(props))
	propParts := make([]string, 0, len(pKeys))
	for _, k := range pKeys {
		propParts = append(propParts, fmt.Sprintf("%s=%s", k, props[k]))
	}
	s := fmt.Sprintf("(%s) USING %s", strings.Join(cols, ","), using)
	if len(propParts) > 0 {
		s += " {" + strings.Join(propParts, ", ") + "}"
	}
	if !ignoreComments && idx.Comment != "" {
		s += fmt.Sprintf(" COMMENT %q", idx.Comment)
	}
	return s
}

func canonicalIndexSortKey(idx *IndexDef) string {
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		cols[i] = normalizeIndexColumnName(c)
	}
	return normalizeIndexUsing(idx.Using) + ":" + strings.Join(cols, ",") + ":" + strings.ToLower(idx.Name)
}

func filterTablesForCompare(tables []*TableDef, target string, includeSet map[string]bool) []*TableDef {
	out := make([]*TableDef, 0, len(tables))
	for _, t := range tables {
		if t == nil {
			continue
		}
		switch target {
		case "doris":
			if !t.IsDorisInternalTable() {
				continue
			}
		case "iceberg":
			if !t.IsIcebergTable() {
				continue
			}
		}
		if len(includeSet) > 0 {
			lk := t.LookupKey()
			short := strings.ToLower(t.Name)
			if !includeSet[lk] && !includeSet[short] {
				continue
			}
		}
		out = append(out, t)
	}
	return out
}

func compareTablePairKey(t *TableDef, normalizeIcebergCat bool) string {
	if t.IsIcebergTable() && normalizeIcebergCat {
		db := normalizeLookupKeyPart(t.Database)
		if db != "" {
			return "iceberg:" + db + "." + strings.TrimSpace(t.Name)
		}
		return "iceberg:" + strings.TrimSpace(t.Name)
	}
	return t.DialectLookupKey()
}

func tableDialectLabel(t *TableDef) string {
	if t != nil && t.IsIcebergTable() {
		return "iceberg"
	}
	return "doris"
}

func normalizeLookupFilter(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.Contains(s, ".") {
		return normalizeTableLookupKey(s)
	}
	return strings.ToLower(strings.Trim(s, "`"))
}

func sortedMapKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func toBoolMap(m map[string]string) map[string]bool {
	out := make(map[string]bool, len(m))
	for k := range m {
		out[k] = true
	}
	return out
}
