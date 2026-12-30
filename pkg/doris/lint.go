package doris

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// LintRule identifies a compile-time or migration-time Apache Doris 4.x /
// Apache Iceberg v2 schema & evolution safety rule.
type LintRule string

const (
	// DORIS001_IMMUTABLE_KEY blocks mutating UNIQUE KEY, DUPLICATE KEY, or AGGREGATE KEY columns on an existing table.
	DORIS001_IMMUTABLE_KEY LintRule = "DORIS001_IMMUTABLE_KEY"
	// DORIS002_IMMUTABLE_SEQUENCE blocks mutating "function_column.sequence_col" on an existing table.
	DORIS002_IMMUTABLE_SEQUENCE LintRule = "DORIS002_IMMUTABLE_SEQUENCE"
	// DORIS003_IMMUTABLE_DISTRIBUTION blocks mutating DISTRIBUTED BY HASH columns on an existing table.
	DORIS003_IMMUTABLE_DISTRIBUTION LintRule = "DORIS003_IMMUTABLE_DISTRIBUTION"
	// DORIS004_NO_COLUMN_DROP blocks dropping existing columns (or tables) unless AllowDestructive is set.
	DORIS004_NO_COLUMN_DROP LintRule = "DORIS004_NO_COLUMN_DROP"
	// DORIS005_NON_NULL_SCALAR_DEFAULT requires an explicit DEFAULT on newly added NOT NULL scalar columns on existing tables.
	DORIS005_NON_NULL_SCALAR_DEFAULT LintRule = "DORIS005_NON_NULL_SCALAR_DEFAULT"
	// DORIS006_SAFE_TYPE_EVOLUTION validates column type changes against Doris 4.x LSC & Iceberg v2 widening rules.
	DORIS006_SAFE_TYPE_EVOLUTION LintRule = "DORIS006_SAFE_TYPE_EVOLUTION"
	// DORIS007_FORBIDDEN_TYPE rejects JSONB and VARIANT column types across all tables (ADR-0008).
	DORIS007_FORBIDDEN_TYPE LintRule = "DORIS007_FORBIDDEN_TYPE"
	// DORIS008_CONFLICTING_PARTITION_POLICY rejects combining AUTO PARTITION BY with dynamic_partition.enable = "true".
	DORIS008_CONFLICTING_PARTITION_POLICY LintRule = "DORIS008_CONFLICTING_PARTITION_POLICY"
)

// LintOptions configures schema and evolution lint behavior.
type LintOptions struct {
	AllowDestructive bool
}

// Violation represents a single lint rule violation.
type Violation struct {
	Rule       LintRule
	TableName  string
	ColumnName string
	Message    string
}

// String formats the violation as a deterministic human-readable diagnostic.
func (v Violation) String() string {
	if v.ColumnName != "" {
		return fmt.Sprintf("[%s] table %s column %s: %s", v.Rule, v.TableName, v.ColumnName, v.Message)
	}
	return fmt.Sprintf("[%s] table %s: %s", v.Rule, v.TableName, v.Message)
}

// Error implements the error interface.
func (v Violation) Error() string {
	return v.String()
}

// ViolationsToError converts a slice of Violation into a single joined error, or nil if empty.
func ViolationsToError(violations []Violation) error {
	if len(violations) == 0 {
		return nil
	}
	errs := make([]error, len(violations))
	for i, v := range violations {
		errs[i] = v
	}
	return errors.Join(errs...)
}

// LintSchema runs static lint checks (such as DORIS007_FORBIDDEN_TYPE) across all tables in s.
func LintSchema(s *Schema) []Violation {
	if s == nil {
		return nil
	}
	var violations []Violation
	for _, t := range s.Tables {
		violations = append(violations, LintTable(t)...)
	}
	return violations
}

// LintTable runs static lint checks on a single table definition.
func LintTable(t *TableDef) []Violation {
	if t == nil {
		return nil
	}
	var violations []Violation
	tblName := t.CanonicalName()
	colByName := make(map[string]*ColumnDef, len(t.Columns))
	for _, c := range t.Columns {
		colByName[c.Name] = c
		if IsForbiddenColumnType(c.Type) {
			violations = append(violations, Violation{
				Rule:       DORIS007_FORBIDDEN_TYPE,
				TableName:  tblName,
				ColumnName: c.Name,
				Message:    fmt.Sprintf("column %q uses forbidden type %q (JSONB and VARIANT are prohibited by ADR-0008)", c.Name, c.Type),
			})
		}
	}
	violations = append(violations, lintTableKeyAndANN(t, colByName)...)
	return violations
}

func isIneligibleKeyOrHashType(upperType, rawType string) bool {
	return IsNonScalarColumnType(rawType) ||
		upperType == "BITMAP" ||
		upperType == "HLL" ||
		upperType == "STRING" ||
		upperType == "TEXT" ||
		upperType == "QUANTILE_STATE" ||
		strings.HasPrefix(upperType, "AGG_STATE")
}

func isIneligibleRowStoreType(rawType string) bool {
	upperType := NormalizeType(rawType)
	return IsNonScalarColumnType(rawType) ||
		upperType == "BITMAP" ||
		upperType == "HLL" ||
		upperType == "QUANTILE_STATE" ||
		strings.HasPrefix(upperType, "AGG_STATE")
}

func parseColumnListProperty(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := make(map[string]bool)
	var cols []string
	for _, part := range strings.Split(raw, ",") {
		c := strings.Trim(strings.TrimSpace(part), "`")
		if c == "" {
			continue
		}
		key := strings.ToLower(c)
		if !seen[key] {
			seen[key] = true
			cols = append(cols, c)
		}
	}
	return cols
}

func lintTableKeyAndANN(t *TableDef, colByName map[string]*ColumnDef) []Violation {
	if t == nil {
		return nil
	}
	var violations []Violation
	tblName := t.CanonicalName()

	colByLower := make(map[string]*ColumnDef, len(colByName))
	for k, v := range colByName {
		colByLower[strings.ToLower(k)] = v
	}

	keyColSet := make(map[string]bool)
	if t.Key != nil {
		for _, kc := range t.Key.Columns {
			keyColSet[kc] = true
			col, ok := colByName[kc]
			if !ok {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: kc,
					Message:    fmt.Sprintf("key column %q does not exist in table", kc),
				})
				continue
			}
			upperType := NormalizeType(col.Type)
			if upperType == "FLOAT" || upperType == "DOUBLE" {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: kc,
					Message:    fmt.Sprintf("key column %q uses floating-point type %s (prohibited by Doris)", kc, col.Type),
				})
			} else if isIneligibleKeyOrHashType(upperType, col.Type) {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: kc,
					Message:    fmt.Sprintf("key column %q uses ineligible key type %s", kc, col.Type),
				})
			}
		}
	}

	if len(t.ClusterBy) > 0 {
		if t.Key != nil && t.Key.Kind != KeyUnique {
			violations = append(violations, Violation{
				Rule:      DORIS001_IMMUTABLE_KEY,
				TableName: tblName,
				Message:   fmt.Sprintf("CLUSTER BY is only supported on UNIQUE KEY merge-on-write tables (found %s KEY)", t.Key.Kind),
			})
		} else if mow, hasMoW := t.GetProperty("enable_unique_key_merge_on_write"); hasMoW && strings.EqualFold(strings.TrimSpace(mow), "false") {
			violations = append(violations, Violation{
				Rule:      DORIS001_IMMUTABLE_KEY,
				TableName: tblName,
				Message:   `CLUSTER BY is only supported when "enable_unique_key_merge_on_write" is enabled`,
			})
		}
		seenCluster := make(map[string]bool, len(t.ClusterBy))
		for _, cc := range t.ClusterBy {
			ccLower := strings.ToLower(strings.Trim(strings.TrimSpace(cc), "`"))
			if seenCluster[ccLower] {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: cc,
					Message:    fmt.Sprintf("CLUSTER BY contains duplicate column %q", cc),
				})
				continue
			}
			seenCluster[ccLower] = true
			col, ok := colByLower[ccLower]
			if !ok {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: cc,
					Message:    fmt.Sprintf("CLUSTER BY column %q does not exist in table", cc),
				})
				continue
			}
			upperType := NormalizeType(col.Type)
			if upperType == "FLOAT" || upperType == "DOUBLE" {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: cc,
					Message:    fmt.Sprintf("CLUSTER BY column %q uses floating-point type %s (prohibited by Doris)", cc, col.Type),
				})
			} else if isIneligibleKeyOrHashType(upperType, col.Type) {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: cc,
					Message:    fmt.Sprintf("CLUSTER BY column %q uses ineligible key type %s", cc, col.Type),
				})
			}
		}
		if t.Key != nil && t.Key.Kind == KeyUnique && len(t.Key.Columns) > 0 {
			prefixLen := len(t.Key.Columns)
			if len(t.ClusterBy) < prefixLen {
				prefixLen = len(t.ClusterBy)
			}
			samePrefix := true
			for i := 0; i < prefixLen; i++ {
				kc := strings.ToLower(strings.Trim(strings.TrimSpace(t.Key.Columns[i]), "`"))
				cc := strings.ToLower(strings.Trim(strings.TrimSpace(t.ClusterBy[i]), "`"))
				if kc != cc {
					samePrefix = false
					break
				}
			}
			if samePrefix {
				violations = append(violations, Violation{
					Rule:      DORIS001_IMMUTABLE_KEY,
					TableName: tblName,
					Message:   fmt.Sprintf("CLUSTER BY (%s) cannot share the leading prefix with UNIQUE KEY (%s): unique keys and order keys should be different", strings.Join(t.ClusterBy, ", "), strings.Join(t.Key.Columns, ", ")),
				})
			}
		}
	}

	if t.Distribution != nil {
		isHashDist := t.Distribution.Kind == "" || strings.EqualFold(t.Distribution.Kind, "HASH")
		requireKeyMembership := isHashDist && t.Key != nil && (t.Key.Kind == KeyUnique || t.Key.Kind == KeyAggregate) && len(t.Key.Columns) > 0
		for _, dc := range t.Distribution.Columns {
			col, ok := colByName[dc]
			if !ok {
				violations = append(violations, Violation{
					Rule:       DORIS003_IMMUTABLE_DISTRIBUTION,
					TableName:  tblName,
					ColumnName: dc,
					Message:    fmt.Sprintf("distribution column %q does not exist in table", dc),
				})
				continue
			}
			upperType := NormalizeType(col.Type)
			if upperType == "FLOAT" || upperType == "DOUBLE" || isIneligibleKeyOrHashType(upperType, col.Type) {
				violations = append(violations, Violation{
					Rule:       DORIS003_IMMUTABLE_DISTRIBUTION,
					TableName:  tblName,
					ColumnName: dc,
					Message:    fmt.Sprintf("distribution column %q uses ineligible hash type %s", dc, col.Type),
				})
			}
			if requireKeyMembership && !keyColSet[dc] {
				violations = append(violations, Violation{
					Rule:       DORIS003_IMMUTABLE_DISTRIBUTION,
					TableName:  tblName,
					ColumnName: dc,
					Message:    fmt.Sprintf("distribution column %q must be a key column on %s KEY tables", dc, t.Key.Kind),
				})
			}
		}
	}

	if seq := strings.TrimSpace(t.SequenceCol()); seq != "" {
		if t.Key != nil && t.Key.Kind != KeyUnique {
			violations = append(violations, Violation{
				Rule:       DORIS002_IMMUTABLE_SEQUENCE,
				TableName:  tblName,
				ColumnName: seq,
				Message:    fmt.Sprintf("function_column.sequence_col %q is only supported on UNIQUE KEY tables (found %s KEY)", seq, t.Key.Kind),
			})
		}
	}

	if t.Partition != nil && t.Partition.Auto {
		if dyn, ok := t.GetProperty("dynamic_partition.enable"); ok && strings.EqualFold(strings.TrimSpace(dyn), "true") {
			violations = append(violations, Violation{
				Rule:      DORIS008_CONFLICTING_PARTITION_POLICY,
				TableName: tblName,
				Message:   `AUTO PARTITION BY cannot be combined with "dynamic_partition.enable" = "true"`,
			})
		}
	}

	if t.IsDorisInternalTable() {
		if cp, ok := t.GetProperty("compaction_policy"); ok && strings.EqualFold(strings.TrimSpace(cp), "time_series") {
			if t.Key != nil && t.Key.Kind != KeyDuplicate {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   fmt.Sprintf(`"compaction_policy" = "time_series" is only supported on DUPLICATE KEY tables (found %s KEY)`, t.Key.Kind),
				})
			}
		}
		if dynEn, ok := t.GetProperty("dynamic_partition.enable"); ok && strings.EqualFold(strings.TrimSpace(dynEn), "true") {
			if histRaw, hasHist := t.GetProperty("dynamic_partition.history_partition_num"); hasHist {
				if histNum, err := strconv.Atoi(strings.TrimSpace(histRaw)); err == nil && histNum > 0 {
					createHist, hasCreate := t.GetProperty("dynamic_partition.create_history_partition")
					if !hasCreate || !strings.EqualFold(strings.TrimSpace(createHist), "true") {
						violations = append(violations, Violation{
							Rule:      DORIS008_CONFLICTING_PARTITION_POLICY,
							TableName: tblName,
							Message:   `"dynamic_partition.history_partition_num" > 0 requires "dynamic_partition.create_history_partition" = "true"`,
						})
					}
				}
			}
		}
		if ttlRaw, ok := t.GetProperty("file_cache_ttl_seconds"); ok {
			const maxFileCacheTTL = int64(4611686018427387903)
			if ttl, err := strconv.ParseInt(strings.TrimSpace(ttlRaw), 10, 64); err != nil || ttl < 0 || ttl > maxFileCacheTTL {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   fmt.Sprintf(`"file_cache_ttl_seconds" must be an integer between 0 and %d (got %q)`, maxFileCacheTTL, ttlRaw),
				})
			}
		}
		if gcRaw, ok := t.GetProperty("group_commit_interval_ms"); ok {
			if gc, err := strconv.ParseInt(strings.TrimSpace(gcRaw), 10, 64); err != nil || gc <= 0 {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   fmt.Sprintf(`"group_commit_interval_ms" must be a positive integer (got %q)`, gcRaw),
				})
			}
		}
		if rsCols, ok := t.GetProperty("row_store_columns"); ok && strings.TrimSpace(rsCols) != "" {
			if t.Key != nil && t.Key.Kind != KeyUnique {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   fmt.Sprintf(`"row_store_columns" is only supported on UNIQUE KEY merge-on-write tables (found %s KEY)`, t.Key.Kind),
				})
			}
			if mow, hasMoW := t.GetProperty("enable_unique_key_merge_on_write"); hasMoW && strings.EqualFold(strings.TrimSpace(mow), "false") {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   `"row_store_columns" is only supported when "enable_unique_key_merge_on_write" is enabled`,
				})
			}
			if src, hasSRC := t.GetProperty("store_row_column"); hasSRC && strings.EqualFold(strings.TrimSpace(src), "false") {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   `"row_store_columns" cannot be combined with "store_row_column" = "false"`,
				})
			}
			for _, rsCol := range parseColumnListProperty(rsCols) {
				col, exists := colByLower[strings.ToLower(rsCol)]
				if !exists {
					violations = append(violations, Violation{
						Rule:       DORIS006_SAFE_TYPE_EVOLUTION,
						TableName:  tblName,
						ColumnName: rsCol,
						Message:    fmt.Sprintf(`"row_store_columns" column %q does not exist in table`, rsCol),
					})
					continue
				}
				if isIneligibleRowStoreType(col.Type) {
					violations = append(violations, Violation{
						Rule:       DORIS006_SAFE_TYPE_EVOLUTION,
						TableName:  tblName,
						ColumnName: col.Name,
						Message:    fmt.Sprintf(`"row_store_columns" column %q uses ineligible complex type %s`, col.Name, col.Type),
					})
				}
			}
		}
	}

	for _, idx := range t.Indexes {
		usingUpper := strings.ToUpper(strings.TrimSpace(idx.Using))
		if usingUpper != "ANN" {
			continue
		}
		if t.Key != nil {
			validKeyModel := false
			switch t.Key.Kind {
			case KeyDuplicate:
				validKeyModel = true
			case KeyUnique:
				v, ok := t.GetProperty("enable_unique_key_merge_on_write")
				validKeyModel = !ok || !strings.EqualFold(strings.TrimSpace(v), "false")
			}
			if !validKeyModel {
				violations = append(violations, Violation{
					Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
					TableName: tblName,
					Message:   fmt.Sprintf("ANN index %q is only supported on DUPLICATE KEY tables or UNIQUE KEY tables with merge-on-write enabled (found %s KEY)", idx.Name, t.Key.Kind),
				})
			}
		}
		if len(idx.Columns) != 1 {
			violations = append(violations, Violation{
				Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
				TableName: tblName,
				Message:   fmt.Sprintf("ANN index %q must target exactly 1 column", idx.Name),
			})
		} else if col, ok := colByName[idx.Columns[0]]; !ok {
			violations = append(violations, Violation{
				Rule:       DORIS006_SAFE_TYPE_EVOLUTION,
				TableName:  tblName,
				ColumnName: idx.Columns[0],
				Message:    fmt.Sprintf("ANN index %q references unknown column %q", idx.Name, idx.Columns[0]),
			})
		} else if NormalizeType(col.Type) != "ARRAY<FLOAT>" || col.Nullable {
			violations = append(violations, Violation{
				Rule:       DORIS006_SAFE_TYPE_EVOLUTION,
				TableName:  tblName,
				ColumnName: col.Name,
				Message:    fmt.Sprintf("ANN index %q column %q must be ARRAY<FLOAT> NOT NULL (got %s, nullable=%v)", idx.Name, col.Name, col.Type, col.Nullable),
			})
		}
		idxProps := propertiesToMap(idx.Properties)
		indexType := strings.ToLower(strings.TrimSpace(idxProps["index_type"]))
		switch indexType {
		case "hnsw", "ivf", "ivf_on_disk", "ivfpq":
		default:
			violations = append(violations, Violation{
				Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
				TableName: tblName,
				Message:   fmt.Sprintf("ANN index %q must set \"index_type\" to \"hnsw\", \"ivf\", \"ivf_on_disk\", or \"ivfpq\" (got %q)", idx.Name, idxProps["index_type"]),
			})
		}
		metricType := strings.ToLower(strings.TrimSpace(idxProps["metric_type"]))
		switch metricType {
		case "l2_distance", "inner_product", "cosine_distance":
		default:
			violations = append(violations, Violation{
				Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
				TableName: tblName,
				Message:   fmt.Sprintf("ANN index %q must set \"metric_type\" to \"l2_distance\", \"inner_product\", or \"cosine_distance\" (got %q)", idx.Name, idxProps["metric_type"]),
			})
		}
		if dim, err := strconv.Atoi(strings.TrimSpace(idxProps["dim"])); err != nil || dim <= 0 {
			violations = append(violations, Violation{
				Rule:      DORIS006_SAFE_TYPE_EVOLUTION,
				TableName: tblName,
				Message:   fmt.Sprintf("ANN index %q must specify positive integer \"dim\"", idx.Name),
			})
		}
	}
	return violations
}

// LintTableEvolution validates evolving an existing table definition from before to after.
func LintTableEvolution(before, after *TableDef, opts LintOptions) []Violation {
	if before == nil && after == nil {
		return nil
	}
	if before == nil {
		return LintTable(after)
	}
	if after == nil {
		if !opts.AllowDestructive {
			return []Violation{{
				Rule:      DORIS004_NO_COLUMN_DROP,
				TableName: before.CanonicalName(),
				Message:   fmt.Sprintf("dropping existing table %q is forbidden without --allow-destructive", before.CanonicalName()),
			}}
		}
		return nil
	}

	tblName := after.CanonicalName()
	if tblName == "" {
		tblName = before.CanonicalName()
	}

	var violations []Violation

	// DORIS001_IMMUTABLE_KEY: Block mutating UNIQUE KEY, DUPLICATE KEY, or AGGREGATE KEY columns.
	if !keysEqual(before.Key, after.Key) {
		violations = append(violations, Violation{
			Rule:      DORIS001_IMMUTABLE_KEY,
			TableName: tblName,
			Message:   fmt.Sprintf("table key clause cannot be mutated on existing table (before=%s, after=%s)", formatKeyDebug(before.Key), formatKeyDebug(after.Key)),
		})
	}
	if !stringSlicesEqualCI(before.ClusterBy, after.ClusterBy) {
		violations = append(violations, Violation{
			Rule:      DORIS001_IMMUTABLE_KEY,
			TableName: tblName,
			Message:   fmt.Sprintf("CLUSTER BY clause cannot be mutated on existing table (before=(%s), after=(%s))", strings.Join(before.ClusterBy, ", "), strings.Join(after.ClusterBy, ", ")),
		})
	}

	// DORIS002_IMMUTABLE_SEQUENCE: Block mutating "function_column.sequence_col" or "enable_unique_key_merge_on_write".
	beforeSeq := strings.ToLower(strings.Trim(strings.TrimSpace(before.SequenceCol()), "`"))
	afterSeq := strings.ToLower(strings.Trim(strings.TrimSpace(after.SequenceCol()), "`"))
	if beforeSeq != afterSeq {
		seqCol := afterSeq
		if seqCol == "" {
			seqCol = beforeSeq
		}
		violations = append(violations, Violation{
			Rule:       DORIS002_IMMUTABLE_SEQUENCE,
			TableName:  tblName,
			ColumnName: seqCol,
			Message:    fmt.Sprintf("function_column.sequence_col cannot be mutated on existing table (before=%q, after=%q)", beforeSeq, afterSeq),
		})
	}
	if (before.Key != nil && before.Key.Kind == KeyUnique) || (after.Key != nil && after.Key.Kind == KeyUnique) {
		beforeMoW := normalizeEffectiveMoW(before)
		afterMoW := normalizeEffectiveMoW(after)
		if beforeMoW != afterMoW {
			violations = append(violations, Violation{
				Rule:      DORIS002_IMMUTABLE_SEQUENCE,
				TableName: tblName,
				Message:   fmt.Sprintf("enable_unique_key_merge_on_write cannot be mutated on existing table (before=%q, after=%q)", beforeMoW, afterMoW),
			})
		}
	}

	// DORIS003_IMMUTABLE_DISTRIBUTION: Block mutating DISTRIBUTED BY HASH columns, BUCKETS, or PARTITION BY clause.
	// Online ALTER TABLE ... SET ("colocate_with" = "...") is supported by Apache Doris when hash distribution is unchanged.
	if !distributionHashEqual(before.Distribution, after.Distribution) {
		distCol := ""
		if after.Distribution != nil && len(after.Distribution.Columns) > 0 {
			distCol = after.Distribution.Columns[0]
		} else if before.Distribution != nil && len(before.Distribution.Columns) > 0 {
			distCol = before.Distribution.Columns[0]
		}
		violations = append(violations, Violation{
			Rule:       DORIS003_IMMUTABLE_DISTRIBUTION,
			TableName:  tblName,
			ColumnName: distCol,
			Message:    fmt.Sprintf("DISTRIBUTED BY clause cannot be mutated on existing table (before=%s, after=%s)", formatDistDebug(before.Distribution), formatDistDebug(after.Distribution)),
		})
	}
	if !partitionStrategyEqual(before.Partition, after.Partition) {
		violations = append(violations, Violation{
			Rule:      DORIS003_IMMUTABLE_DISTRIBUTION,
			TableName: tblName,
			Message:   "PARTITION BY clause cannot be mutated on existing table",
		})
	}
	if before.IsDorisInternalTable() && after.IsDorisInternalTable() {
		beforeRS := normalizeRowStoreConfig(before.PropertyMap())
		afterRS := normalizeRowStoreConfig(after.PropertyMap())
		if beforeRS != afterRS {
			violations = append(violations, Violation{
				Rule:      DORIS003_IMMUTABLE_DISTRIBUTION,
				TableName: tblName,
				Message:   fmt.Sprintf("store_row_column / row_store_columns cannot be mutated on existing table (before=%s, after=%s)", beforeRS, afterRS),
			})
		}
		beforeLSC := normalizeEffectiveLightSchemaChange(before.PropertyMap())
		afterLSC := normalizeEffectiveLightSchemaChange(after.PropertyMap())
		if beforeLSC != afterLSC {
			violations = append(violations, Violation{
				Rule:      DORIS003_IMMUTABLE_DISTRIBUTION,
				TableName: tblName,
				Message:   fmt.Sprintf("light_schema_change cannot be mutated on existing table (before=%q, after=%q)", beforeLSC, afterLSC),
			})
		}
		if bc, hasB := before.GetProperty("compression"); hasB {
			if ac, hasA := after.GetProperty("compression"); hasA && !strings.EqualFold(strings.TrimSpace(bc), strings.TrimSpace(ac)) {
				violations = append(violations, Violation{
					Rule:      DORIS003_IMMUTABLE_DISTRIBUTION,
					TableName: tblName,
					Message:   fmt.Sprintf("compression cannot be mutated on existing table (before=%q, after=%q)", bc, ac),
				})
			}
		}
		if bv, hasB := before.GetProperty("storage_vault_name"); hasB {
			if av, hasA := after.GetProperty("storage_vault_name"); hasA && strings.TrimSpace(bv) != strings.TrimSpace(av) {
				violations = append(violations, Violation{
					Rule:      DORIS003_IMMUTABLE_DISTRIBUTION,
					TableName: tblName,
					Message:   fmt.Sprintf("storage_vault_name cannot be mutated on existing table (before=%q, after=%q)", bv, av),
				})
			}
		}
	}

	beforeColByName := make(map[string]*ColumnDef, len(before.Columns))
	beforeColByLower := make(map[string]*ColumnDef, len(before.Columns))
	for _, c := range before.Columns {
		beforeColByName[c.Name] = c
		beforeColByLower[strings.ToLower(c.Name)] = c
	}
	afterColByName := make(map[string]*ColumnDef, len(after.Columns))
	afterColByLower := make(map[string]*ColumnDef, len(after.Columns))
	for _, c := range after.Columns {
		afterColByName[c.Name] = c
		afterColByLower[strings.ToLower(c.Name)] = c
	}

	// DORIS001_IMMUTABLE_KEY: Block DROP COLUMN and MODIFY COLUMN (type/length/nullability)
	// on any column listed in before.ClusterBy (even when AllowDestructive is true).
	if len(before.ClusterBy) > 0 {
		seenCB := make(map[string]bool, len(before.ClusterBy))
		for _, cc := range before.ClusterBy {
			ccLower := strings.ToLower(strings.Trim(strings.TrimSpace(cc), "`"))
			if ccLower == "" || seenCB[ccLower] {
				continue
			}
			seenCB[ccLower] = true
			bc, existed := beforeColByLower[ccLower]
			if !existed {
				continue
			}
			ac, stillExists := afterColByLower[ccLower]
			if !stillExists {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: bc.Name,
					Message:    fmt.Sprintf("cannot drop column %q because it is referenced by CLUSTER BY", bc.Name),
				})
				continue
			}
			if !TypesSemanticallyEqual(bc.Type, ac.Type) || bc.Nullable != ac.Nullable {
				violations = append(violations, Violation{
					Rule:       DORIS001_IMMUTABLE_KEY,
					TableName:  tblName,
					ColumnName: bc.Name,
					Message:    fmt.Sprintf("cannot modify column %q (type %s->%s, nullable %v->%v) because it is referenced by CLUSTER BY", bc.Name, bc.Type, ac.Type, bc.Nullable, ac.Nullable),
				})
			}
		}
	}

	// DORIS003_IMMUTABLE_DISTRIBUTION: Block dropping any column referenced by before's
	// row_store_columns (even when AllowDestructive is true).
	if before.IsDorisInternalTable() {
		if rsRaw, ok := before.GetProperty("row_store_columns"); ok && strings.TrimSpace(rsRaw) != "" {
			for _, rsCol := range parseColumnListProperty(rsRaw) {
				rsLower := strings.ToLower(rsCol)
				if _, existed := beforeColByLower[rsLower]; existed {
					if _, stillExists := afterColByLower[rsLower]; !stillExists {
						violations = append(violations, Violation{
							Rule:       DORIS003_IMMUTABLE_DISTRIBUTION,
							TableName:  tblName,
							ColumnName: rsCol,
							Message:    fmt.Sprintf("cannot drop column %q because it is referenced by row_store_columns", rsCol),
						})
					}
				}
			}
		}
	}

	// DORIS004_NO_COLUMN_DROP: Block removing existing columns unless AllowDestructive is true.
	if !opts.AllowDestructive {
		for _, bc := range before.Columns {
			if _, ok := afterColByName[bc.Name]; !ok {
				violations = append(violations, Violation{
					Rule:       DORIS004_NO_COLUMN_DROP,
					TableName:  tblName,
					ColumnName: bc.Name,
					Message:    fmt.Sprintf("dropping existing column %q is forbidden without --allow-destructive", bc.Name),
				})
			}
		}
	}

	// DORIS005, DORIS006, and DORIS007 on after columns.
	isIcebergPair := before.IsIcebergTable() && after.IsIcebergTable()
	isIcebergV2 := after.IsIcebergTable() && strings.TrimSpace(after.PropertyMap()["format-version"]) != "3"
	for _, ac := range after.Columns {
		if IsForbiddenColumnType(ac.Type) {
			violations = append(violations, Violation{
				Rule:       DORIS007_FORBIDDEN_TYPE,
				TableName:  tblName,
				ColumnName: ac.Name,
				Message:    fmt.Sprintf("column %q uses forbidden type %q (JSONB and VARIANT are prohibited by ADR-0008)", ac.Name, ac.Type),
			})
		}

		bc, existed := beforeColByName[ac.Name]
		if !existed {
			// Newly added column: check DORIS005_NON_NULL_SCALAR_DEFAULT (except on Iceberg v2 tables,
			// where diffTable automatically relaxes newly added columns to Nullable = true).
			if !isIcebergV2 && !ac.Nullable && !IsNonScalarColumnType(ac.Type) && !HasValidExplicitDefault(ac) {
				violations = append(violations, Violation{
					Rule:       DORIS005_NON_NULL_SCALAR_DEFAULT,
					TableName:  tblName,
					ColumnName: ac.Name,
					Message:    fmt.Sprintf("newly added NOT NULL scalar column %q (%s) requires an explicit DEFAULT value", ac.Name, ac.Type),
				})
			}
			continue
		}

		// Existing column: check DORIS006_SAFE_TYPE_EVOLUTION.
		typeSafe := IsSafeTypeEvolution(bc.Type, ac.Type) ||
			(isIcebergPair && IsIcebergVarcharStringCompatible(bc.Type, ac.Type))
		if !typeSafe {
			violations = append(violations, Violation{
				Rule:       DORIS006_SAFE_TYPE_EVOLUTION,
				TableName:  tblName,
				ColumnName: ac.Name,
				Message:    fmt.Sprintf("unsafe type evolution on column %q from %q to %q", ac.Name, bc.Type, ac.Type),
			})
		}
		if !isIcebergV2 && bc.Nullable && !ac.Nullable {
			violations = append(violations, Violation{
				Rule:       DORIS006_SAFE_TYPE_EVOLUTION,
				TableName:  tblName,
				ColumnName: ac.Name,
				Message:    fmt.Sprintf("cannot tighten column %q from NULL to NOT NULL", ac.Name),
			})
		}
	}

	violations = append(violations, lintTableKeyAndANN(after, afterColByName)...)

	return violations
}

// LintSchemaEvolution validates evolving current Schema into desired Schema.
func LintSchemaEvolution(current, desired *Schema, opts LintOptions) []Violation {
	if current == nil {
		return LintSchema(desired)
	}
	if desired == nil {
		return nil
	}

	var violations []Violation
	currentForDesired, desiredForCurrent := pairSchemaTables(current.Tables, desired.Tables)

	// Check dropped tables if destructive changes are disallowed.
	if !opts.AllowDestructive {
		for _, ct := range current.Tables {
			if _, ok := desiredForCurrent[ct]; !ok {
				violations = append(violations, Violation{
					Rule:      DORIS004_NO_COLUMN_DROP,
					TableName: ct.CanonicalName(),
					Message:   fmt.Sprintf("dropping existing table %q is forbidden without --allow-destructive", ct.CanonicalName()),
				})
			}
		}
	}

	for _, dt := range desired.Tables {
		if ct, existed := currentForDesired[dt]; existed {
			violations = append(violations, LintTableEvolution(ct, dt, opts)...)
		} else {
			violations = append(violations, LintTable(dt)...)
		}
	}
	return violations
}

// IsSafeTypeEvolution reports whether evolving a column from beforeType to
// afterType is either a no-op or a safe widening type change supported by both
// Apache Doris 4.x Light Schema Change (LSC) and Apache Iceberg v2:
//   - VARCHAR(m) -> VARCHAR(n) where n >= m
//   - TINYINT -> SMALLINT, INT, BIGINT, or LARGEINT
//   - SMALLINT -> INT, BIGINT, or LARGEINT
//   - INT -> BIGINT or LARGEINT
//   - BIGINT -> LARGEINT
//   - FLOAT -> DOUBLE
//   - DECIMAL(p1, s) -> DECIMAL(p2, s) and DECIMALV3(p1, s) -> DECIMALV3(p2, s) where p2 >= p1
func IsSafeTypeEvolution(beforeType, afterType string) bool {
	bt := NormalizeType(beforeType)
	at := NormalizeType(afterType)
	if bt == "" || at == "" {
		return false
	}
	if TypesSemanticallyEqual(bt, at) {
		return true
	}

	if strings.HasPrefix(bt, "ARRAY<") && strings.HasSuffix(bt, ">") {
		if !strings.HasPrefix(at, "ARRAY<") || !strings.HasSuffix(at, ">") {
			return false
		}
		return IsSafeTypeEvolution(bt[6:len(bt)-1], at[6:len(at)-1])
	}

	if strings.HasPrefix(bt, "MAP<") && strings.HasSuffix(bt, ">") {
		if !strings.HasPrefix(at, "MAP<") || !strings.HasSuffix(at, ">") {
			return false
		}
		partsB := splitTopLevelComma(bt[4 : len(bt)-1])
		partsA := splitTopLevelComma(at[4 : len(at)-1])
		if len(partsB) != 2 || len(partsA) != 2 {
			return false
		}
		return TypesSemanticallyEqual(partsB[0], partsA[0]) && IsSafeTypeEvolution(partsB[1], partsA[1])
	}

	if strings.HasPrefix(bt, "STRUCT<") && strings.HasSuffix(bt, ">") {
		if !strings.HasPrefix(at, "STRUCT<") || !strings.HasSuffix(at, ">") {
			return false
		}
		fieldsB := splitTopLevelComma(bt[7 : len(bt)-1])
		fieldsA := splitTopLevelComma(at[7 : len(at)-1])
		if len(fieldsA) < len(fieldsB) {
			return false
		}
		for i := 0; i < len(fieldsB); i++ {
			nameB, typeB, okB := splitStructField(fieldsB[i])
			nameA, typeA, okA := splitStructField(fieldsA[i])
			if !okB || !okA || nameB != nameA || !IsSafeTypeEvolution(typeB, typeA) {
				return false
			}
		}
		for i := len(fieldsB); i < len(fieldsA); i++ {
			nameA, typeA, okA := splitStructField(fieldsA[i])
			if !okA || nameA == "" || typeA == "" || IsForbiddenColumnType(typeA) {
				return false
			}
		}
		return true
	}

	if m, okB := parseVarcharLength(bt); okB {
		if n, okA := parseVarcharLength(at); okA {
			return n >= m
		}
		if at == "STRING" || at == "TEXT" {
			return true
		}
		return false
	}

	if p1, s1, okB := parseDecimalPrecisionScale(bt); okB {
		if p2, s2, okA := parseDecimalPrecisionScale(at); okA {
			return p2 >= p1 && s1 == s2
		}
		return false
	}

	if pBefore, okB := parseDatetimePrecision(bt); okB {
		if pAfter, okA := parseDatetimePrecision(at); okA {
			return pAfter >= pBefore
		}
		return false
	}

	switch bt {
	case "TINYINT":
		return at == "SMALLINT" || at == "INT" || at == "BIGINT" || at == "LARGEINT"
	case "SMALLINT":
		return at == "INT" || at == "BIGINT" || at == "LARGEINT"
	case "INT":
		return at == "BIGINT" || at == "LARGEINT"
	case "BIGINT":
		return at == "LARGEINT"
	case "FLOAT":
		return at == "DOUBLE"
	case "DATE", "DATEV2":
		_, okA := parseDatetimePrecision(at)
		return okA
	default:
		return false
	}
}

// IsIcebergVarcharStringCompatible reports whether t1 and t2 are Iceberg-compatible
// with respect to Doris VARCHAR(N) vs Iceberg STRING/TEXT representations, including
// scalar VARCHAR(N) <-> STRING/TEXT and recursively inside ARRAY, MAP, and STRUCT types.
func IsIcebergVarcharStringCompatible(t1, t2 string) bool {
	c1 := CanonicalSemanticType(t1)
	c2 := CanonicalSemanticType(t2)
	if c1 == "" || c2 == "" {
		return false
	}
	return isIcebergVarcharStringCanonicalCompatible(c1, c2)
}

func isIcebergVarcharStringCanonicalCompatible(c1, c2 string) bool {
	if c1 == c2 {
		return true
	}
	if isScalarVarcharStringPair(c1, c2) {
		return true
	}
	if strings.HasPrefix(c1, "ARRAY<") && strings.HasSuffix(c1, ">") &&
		strings.HasPrefix(c2, "ARRAY<") && strings.HasSuffix(c2, ">") {
		return isIcebergVarcharStringCanonicalCompatible(c1[6:len(c1)-1], c2[6:len(c2)-1])
	}
	if strings.HasPrefix(c1, "MAP<") && strings.HasSuffix(c1, ">") &&
		strings.HasPrefix(c2, "MAP<") && strings.HasSuffix(c2, ">") {
		p1 := splitTopLevelComma(c1[4 : len(c1)-1])
		p2 := splitTopLevelComma(c2[4 : len(c2)-1])
		if len(p1) == 2 && len(p2) == 2 {
			return isIcebergVarcharStringCanonicalCompatible(strings.TrimSpace(p1[0]), strings.TrimSpace(p2[0])) &&
				isIcebergVarcharStringCanonicalCompatible(strings.TrimSpace(p1[1]), strings.TrimSpace(p2[1]))
		}
		return false
	}
	if strings.HasPrefix(c1, "STRUCT<") && strings.HasSuffix(c1, ">") &&
		strings.HasPrefix(c2, "STRUCT<") && strings.HasSuffix(c2, ">") {
		f1 := splitTopLevelComma(c1[7 : len(c1)-1])
		f2 := splitTopLevelComma(c2[7 : len(c2)-1])
		if len(f1) != len(f2) {
			return false
		}
		for i := range f1 {
			n1, t1, ok1 := splitStructField(strings.TrimSpace(f1[i]))
			n2, t2, ok2 := splitStructField(strings.TrimSpace(f2[i]))
			if !ok1 || !ok2 {
				if !isIcebergVarcharStringCanonicalCompatible(strings.TrimSpace(f1[i]), strings.TrimSpace(f2[i])) {
					return false
				}
				continue
			}
			if n1 != n2 || !isIcebergVarcharStringCanonicalCompatible(CanonicalSemanticType(t1), CanonicalSemanticType(t2)) {
				return false
			}
		}
		return true
	}
	return false
}

func isScalarVarcharStringPair(c1, c2 string) bool {
	if _, ok := parseVarcharLength(c1); ok && c2 == "STRING" {
		return true
	}
	if _, ok := parseVarcharLength(c2); ok && c1 == "STRING" {
		return true
	}
	return false
}

// IsIcebergArrayVarcharStringCompatible reports whether t1 and t2 represent an
// Apache Iceberg-equivalent pair of ARRAY types containing VARCHAR(N) and STRING/TEXT.
func IsIcebergArrayVarcharStringCompatible(t1, t2 string) bool {
	c1 := CanonicalSemanticType(t1)
	c2 := CanonicalSemanticType(t2)
	if !strings.HasPrefix(c1, "ARRAY<") || !strings.HasSuffix(c1, ">") ||
		!strings.HasPrefix(c2, "ARRAY<") || !strings.HasSuffix(c2, ">") {
		return false
	}
	return isIcebergVarcharStringCanonicalCompatible(c1[6:len(c1)-1], c2[6:len(c2)-1])
}

func parseDatetimePrecision(t string) (int, bool) {
	switch t {
	case "DATETIME", "DATETIMEV2":
		return 0, true
	}
	var inner string
	switch {
	case strings.HasPrefix(t, "DATETIME(") && strings.HasSuffix(t, ")"):
		inner = strings.TrimSpace(t[len("DATETIME(") : len(t)-1])
	case strings.HasPrefix(t, "DATETIMEV2(") && strings.HasSuffix(t, ")"):
		inner = strings.TrimSpace(t[len("DATETIMEV2(") : len(t)-1])
	default:
		return 0, false
	}
	p, err := strconv.Atoi(inner)
	if err != nil || p < 0 || p > 6 {
		return 0, false
	}
	return p, true
}

func partitionStrategyEqual(a, b *PartitionClause) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Auto != b.Auto ||
		!strings.EqualFold(a.Kind, b.Kind) ||
		!stringSlicesEqualCI(a.Columns, b.Columns) ||
		normalizePartitionExpr(a.RawExpr) != normalizePartitionExpr(b.RawExpr) {
		return false
	}
	rawA := strings.TrimSpace(a.PartitionsRaw)
	rawB := strings.TrimSpace(b.PartitionsRaw)
	if !a.Auto && rawA != "" && rawA != "()" && rawB != "" && rawB != "()" {
		return rawA == rawB
	}
	return true
}

// IsForbiddenColumnType reports whether rawType is or contains JSON, JSONB, or VARIANT.
func IsForbiddenColumnType(rawType string) bool {
	dt := NormalizeType(rawType)
	if dt == "JSON" || dt == "JSONB" || dt == "VARIANT" {
		return true
	}
	if strings.HasPrefix(dt, "ARRAY<") && strings.HasSuffix(dt, ">") {
		inner := strings.TrimSuffix(strings.TrimPrefix(dt, "ARRAY<"), ">")
		return IsForbiddenColumnType(inner)
	}
	if strings.HasPrefix(dt, "MAP<") && strings.HasSuffix(dt, ">") {
		parts := splitTopLevelComma(dt[4 : len(dt)-1])
		for _, p := range parts {
			if IsForbiddenColumnType(p) {
				return true
			}
		}
	}
	if strings.HasPrefix(dt, "STRUCT<") && strings.HasSuffix(dt, ">") {
		fields := splitTopLevelComma(dt[7 : len(dt)-1])
		for _, f := range fields {
			if _, fType, ok := splitStructField(f); ok && IsForbiddenColumnType(fType) {
				return true
			}
		}
	}
	return false
}

// IsStringColumnType reports whether sqlType is a Doris character/string scalar type
// that permits an empty-string literal default (DEFAULT "").
func IsStringColumnType(sqlType string) bool {
	norm := NormalizeType(sqlType)
	return norm == "STRING" || norm == "TEXT" ||
		strings.HasPrefix(norm, "VARCHAR") ||
		strings.HasPrefix(norm, "CHAR")
}

// HasValidExplicitDefault reports whether col declares an explicit DEFAULT valid
// for DORIS005_NON_NULL_SCALAR_DEFAULT. String scalar types accept explicit
// empty-string defaults (DEFAULT ""); non-string scalar types require a non-empty value.
func HasValidExplicitDefault(col *ColumnDef) bool {
	if col == nil || !col.HasDefault {
		return false
	}
	if strings.TrimSpace(col.Default) != "" {
		return true
	}
	return IsStringColumnType(col.Type)
}

// IsNonScalarColumnType reports whether rawType is a complex or semi-structured
// Doris column type (ARRAY, MAP, STRUCT, JSON, JSONB, VARIANT).
func IsNonScalarColumnType(rawType string) bool {
	dt := NormalizeType(rawType)
	switch dt {
	case "JSON", "JSONB", "VARIANT":
		return true
	}
	return strings.HasPrefix(dt, "ARRAY<") ||
		strings.HasPrefix(dt, "MAP<") ||
		strings.HasPrefix(dt, "STRUCT<")
}

func parseVarcharLength(normType string) (int, bool) {
	if !strings.HasPrefix(normType, "VARCHAR(") || !strings.HasSuffix(normType, ")") {
		return 0, false
	}
	inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(normType, "VARCHAR("), ")"))
	if inner == "" {
		return 0, false
	}
	n, err := strconv.Atoi(inner)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

func parseDecimalPrecisionScale(normType string) (precision int, scale int, ok bool) {
	var inner string
	switch {
	case strings.HasPrefix(normType, "DECIMALV3(") && strings.HasSuffix(normType, ")"):
		inner = strings.TrimSuffix(strings.TrimPrefix(normType, "DECIMALV3("), ")")
	case strings.HasPrefix(normType, "DECIMAL(") && strings.HasSuffix(normType, ")"):
		inner = strings.TrimSuffix(strings.TrimPrefix(normType, "DECIMAL("), ")")
	default:
		return 0, 0, false
	}
	parts := strings.Split(inner, ",")
	if len(parts) != 1 && len(parts) != 2 {
		return 0, 0, false
	}
	p, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || p <= 0 {
		return 0, 0, false
	}
	s := 0
	if len(parts) == 2 {
		s, err = strconv.Atoi(strings.TrimSpace(parts[1]))
		if err != nil || s < 0 || s > p {
			return 0, 0, false
		}
	}
	return p, s, true
}

func keysEqual(a, b *KeyClause) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Kind == b.Kind && stringSlicesEqual(a.Columns, b.Columns)
}

func formatKeyDebug(k *KeyClause) string {
	if k == nil {
		return "<none>"
	}
	return fmt.Sprintf("%s(%s)", k.Kind, strings.Join(k.Columns, ","))
}

func distributionHashEqual(a, b *DistributionClause) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(a.Kind, b.Kind) &&
		stringSlicesEqualCI(a.Columns, b.Columns) &&
		normalizeBucketSpec(a.Buckets) == normalizeBucketSpec(b.Buckets)
}

func formatDistDebug(d *DistributionClause) string {
	if d == nil {
		return "<none>"
	}
	if strings.EqualFold(d.Kind, "RANDOM") {
		return fmt.Sprintf("RANDOM BUCKETS %s", d.Buckets)
	}
	return fmt.Sprintf("%s(%s) BUCKETS %s", strings.ToUpper(d.Kind), strings.Join(d.Columns, ","), d.Buckets)
}
