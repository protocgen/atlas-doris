package doris

import (
	"sort"
	"strconv"
	"strings"
)

// DiffOptions configures schema diff computation and lint enforcement.
type DiffOptions struct {
	LintOptions
	SkipLint bool
}

// Diff computes the deterministic migration statements required to evolve
// current Schema into desired Schema, enforcing standard non-destructive lint rules.
func Diff(current, desired *Schema) ([]Statement, error) {
	return DiffWithOptions(current, desired, DiffOptions{})
}

// DiffWithOptions computes the deterministic migration statements required to
// evolve current Schema into desired Schema with custom DiffOptions.
func DiffWithOptions(current, desired *Schema, opts DiffOptions) ([]Statement, error) {
	if current == nil {
		current = NewSchema()
	}
	if desired == nil {
		desired = NewSchema()
	}

	if !opts.SkipLint {
		violations := LintSchemaEvolution(current, desired, opts.LintOptions)
		if len(violations) > 0 {
			return nil, ViolationsToError(violations)
		}
	}

	var stmts []Statement

	// 1. Platform objects (storage vaults, workload groups, catalogs, resources).
	stmts = append(stmts, diffPlatformObjects(current.PlatformObjects, desired.PlatformObjects)...)

	// 2. Missing databases.
	for _, db := range desired.Databases {
		if _, exists := current.DatabaseByName(db.CanonicalName()); !exists && !schemaHasDatabaseObjects(current, db) {
			dbCopy := db.Clone()
			dbCopy.IfNotExists = true
			stmts = append(stmts, Statement{
				Kind:     StmtCreateDatabase,
				Database: dbCopy,
			})
		}
	}

	// 3. Tables (create new, alter existing, or drop removed when AllowDestructive is set).
	currentForDesired, desiredForCurrent := pairSchemaTables(current.Tables, desired.Tables)

	for _, dt := range desired.Tables {
		ct, existed := currentForDesired[dt]
		if !existed {
			tblCopy := dt.Clone()
			tblCopy.IfNotExists = true
			stmts = append(stmts, Statement{
				Kind:  StmtCreateTable,
				Table: tblCopy,
			})
			continue
		}
		stmts = append(stmts, diffTable(ct, dt, opts)...)
	}

	if opts.AllowDestructive {
		for _, ct := range current.Tables {
			if _, ok := desiredForCurrent[ct]; !ok {
				stmts = append(stmts, Statement{
					Kind:        StmtDropTable,
					TargetTable: ct.CanonicalName(),
					IfExists:    true,
				})
			}
		}
	}

	// 4. Views (new or changed).
	for _, dv := range desired.Views {
		cv, existed := current.ViewByName(dv.CanonicalName())
		if !existed || !viewsEqual(cv, dv) {
			vCopy := dv.Clone()
			if vCopy.Materialized {
				if existed {
					dropKind := StmtDropMaterializedView
					if !cv.Materialized {
						dropKind = StmtDropView
					}
					stmts = append(stmts, Statement{
						Kind:        dropKind,
						TargetTable: dv.CanonicalName(),
						IfExists:    true,
					})
				}
				stmts = append(stmts, Statement{
					Kind: StmtCreateMaterializedView,
					View: vCopy,
				})
			} else {
				if existed && cv.Materialized {
					stmts = append(stmts, Statement{
						Kind:        StmtDropMaterializedView,
						TargetTable: dv.CanonicalName(),
						IfExists:    true,
					})
				}
				vCopy.OrReplace = true
				stmts = append(stmts, Statement{
					Kind: StmtCreateOrReplaceView,
					View: vCopy,
				})
			}
		}
	}

	return stmts, nil
}

func diffTable(current, desired *TableDef, opts DiffOptions) []Statement {
	var stmts []Statement
	targetName := desired.CanonicalName()
	if current != nil && current.Database != "" && isDefaultDorisCatalog(current.Catalog) && isDefaultDorisCatalog(desired.Catalog) {
		targetName = current.CanonicalName()
	}

	currentColByName := make(map[string]*ColumnDef, len(current.Columns))
	for _, c := range current.Columns {
		if c == nil {
			continue
		}
		currentColByName[c.Name] = c
	}
	desiredColByName := make(map[string]*ColumnDef, len(desired.Columns))
	for _, c := range desired.Columns {
		if c == nil {
			continue
		}
		desiredColByName[c.Name] = c
	}

	// 1. Dropped columns (if AllowDestructive).
	evolvingCols := make([]string, 0, len(current.Columns)+len(desired.Columns))
	for _, cc := range current.Columns {
		if cc == nil {
			continue
		}
		if opts.AllowDestructive {
			if _, ok := desiredColByName[cc.Name]; !ok {
				stmts = append(stmts, Statement{
					Kind:           StmtAlterTableDropColumn,
					TargetTable:    targetName,
					DropColumnName: cc.Name,
				})
				continue
			}
		}
		evolvingCols = append(evolvingCols, cc.Name)
	}

	// 2. Added and modified columns in desired order.
	isIceberg := desired.IsIcebergTable()
	isIcebergV3 := isIceberg && strings.TrimSpace(desired.PropertyMap()["format-version"]) == "3"
	for i, dc := range desired.Columns {
		if dc == nil {
			continue
		}
		cc, existed := currentColByName[dc.Name]
		if !existed {
			colToAdd := dc.Clone()
			if isIceberg && !isIcebergV3 {
				colToAdd.Nullable = true
				colToAdd.HasDefault = false
				colToAdd.Default = ""
			}
			var isFirst bool
			var afterCol string
			if i == 0 {
				if len(evolvingCols) > 0 {
					isFirst = true
				}
				evolvingCols = append([]string{dc.Name}, evolvingCols...)
			} else {
				prevName := desired.Columns[i-1].Name
				if len(evolvingCols) > 0 && evolvingCols[len(evolvingCols)-1] == prevName {
					evolvingCols = append(evolvingCols, dc.Name)
				} else {
					afterCol = prevName
					evolvingCols = insertAfterCol(evolvingCols, prevName, dc.Name)
				}
			}
			stmts = append(stmts, Statement{
				Kind:        StmtAlterTableAddColumn,
				TargetTable: targetName,
				Column:      colToAdd,
				First:       isFirst,
				AfterColumn: afterCol,
			})
			continue
		}
		targetCol := dc.Clone()
		if isIceberg {
			// Iceberg schema evolution cannot tighten a nullable column to NOT NULL
			// ("Cannot change optional to required") or modify column defaults
			// ("Modifying default values is not supported for Iceberg columns").
			// Preserve current nullability (when nullable) and default attributes so a
			// column added via Iceberg v2 ADD COLUMN does not trigger a spurious MODIFY COLUMN
			// on subsequent diffs.
			if cc.Nullable {
				targetCol.Nullable = true
			}
			targetCol.HasDefault = cc.HasDefault
			targetCol.Default = cc.Default
			if IsIcebergVarcharStringCompatible(cc.Type, targetCol.Type) {
				targetCol.Type = cc.Type
			}
		}
		if !cc.Equal(targetCol) {
			if !isIceberg && cc.EqualExceptComment(targetCol) {
				stmts = append(stmts, Statement{
					Kind:        StmtAlterTableModifyColumnComment,
					TargetTable: targetName,
					Column:      &ColumnDef{Name: targetCol.Name, Comment: targetCol.Comment},
					Comment:     targetCol.Comment,
				})
			} else {
				stmts = append(stmts, Statement{
					Kind:         StmtAlterTableModifyColumn,
					TargetTable:  targetName,
					Column:       targetCol,
					ClearComment: cc.Comment != "" && targetCol.Comment == "",
				})
			}
		}
	}

	// 3. Indexes: match exact names first, then match single-column indexes
	// semantically on normalized (column, index-type, properties) even when
	// names differ to avoid spurious drop+add+build index rename churn.
	matchedCurrent, matchedDesired := pairTableIndexes(current.Indexes, desired.Indexes)

	for ci, cIdx := range current.Indexes {
		if !matchedCurrent[ci] && cIdx != nil {
			stmts = append(stmts, Statement{
				Kind:          StmtAlterTableDropIndex,
				TargetTable:   targetName,
				DropIndexName: cIdx.Name,
			})
		}
	}

	for di, dIdx := range desired.Indexes {
		if !matchedDesired[di] && dIdx != nil {
			stmts = append(stmts, Statement{
				Kind:        StmtAlterTableAddIndex,
				TargetTable: targetName,
				Index:       dIdx.Clone(),
			})
			if desired.IsDorisInternalTable() && shouldBuildIndexOnline(dIdx.Using) {
				stmts = append(stmts, Statement{
					Kind:          StmtBuildIndex,
					TargetTable:   targetName,
					DropIndexName: dIdx.Name,
				})
			}
		}
	}

	// 4. Changed mutable table properties.
	// dynamic_partition.* properties are batched into a single ALTER TABLE ... SET (...)
	// statement because Doris FE validates them atomically.
	// replication_num / replication_allocation are gated off in Cloud mode (storage_vault_name set).
	curProps := current.PropertyMap()
	isCloudTable := strings.TrimSpace(curProps["storage_vault_name"]) != "" ||
		strings.TrimSpace(desired.PropertyMap()["storage_vault_name"]) != ""
	var dynBatch []Property
	for _, dp := range desired.Properties {
		if !isMutableTableProperty(dp.Key) {
			continue
		}
		if isCloudTable && (dp.Key == "replication_num" || dp.Key == "replication_allocation") {
			continue
		}
		if dp.Key == "compaction_policy" && (desired.Key == nil || desired.Key.Kind != KeyDuplicate) {
			continue
		}
		if strings.HasPrefix(dp.Key, "dynamic_partition.") {
			if !tablePropertyMatches(curProps, dp.Key, dp.Value) {
				dynBatch = append(dynBatch, Property{Key: dp.Key, Value: dp.Value})
			}
			continue
		}
		if tablePropertyMatches(curProps, dp.Key, dp.Value) {
			continue
		}
		stmts = append(stmts, Statement{
			Kind:        StmtAlterTableSetProperties,
			TargetTable: targetName,
			Properties:  []Property{{Key: dp.Key, Value: dp.Value}},
		})
	}
	if len(dynBatch) > 0 {
		sort.Slice(dynBatch, func(i, j int) bool { return dynBatch[i].Key < dynBatch[j].Key })
		stmts = append(stmts, Statement{
			Kind:        StmtAlterTableSetProperties,
			TargetTable: targetName,
			Properties:  dynBatch,
		})
	}
	// If current belongs to a colocate group and desired omits colocate_with,
	// emit an explicit detach so migrate diff converges instead of reporting a no-op.
	if curColocate := strings.TrimSpace(current.ColocateGroup()); curColocate != "" {
		if _, hasDesiredColocate := desired.GetProperty("colocate_with"); !hasDesiredColocate {
			stmts = append(stmts, Statement{
				Kind:        StmtAlterTableSetProperties,
				TargetTable: targetName,
				Properties:  []Property{{Key: "colocate_with", Value: ""}},
			})
		}
	}

	// 5. Table comment (Doris internal OLAP tables only; Iceberg comments are not altered here).
	if desired.IsDorisInternalTable() && effectiveDorisTableComment(current) != effectiveDorisTableComment(desired) {
		stmts = append(stmts, Statement{
			Kind:        StmtAlterTableModifyComment,
			TargetTable: targetName,
			Comment:     effectiveDorisTableComment(desired),
		})
	}

	return stmts
}

// effectiveDorisTableComment treats live Doris SHOW CREATE TABLE's default sentinel
// COMMENT "OLAP" on internal tables as equivalent to an unset table comment.
func effectiveDorisTableComment(t *TableDef) string {
	if t == nil {
		return ""
	}
	if t.IsDorisInternalTable() && t.Comment == "OLAP" {
		return ""
	}
	return t.Comment
}

func insertAfterCol(cols []string, afterName, newName string) []string {
	for i, c := range cols {
		if c == afterName {
			out := make([]string, 0, len(cols)+1)
			out = append(out, cols[:i+1]...)
			out = append(out, newName)
			out = append(out, cols[i+1:]...)
			return out
		}
	}
	return append(cols, newName)
}

func schemaHasDatabaseObjects(s *Schema, db *DatabaseDef) bool {
	if s == nil || db == nil {
		return false
	}
	targetKey := db.LookupKey()
	if targetKey == "" {
		return false
	}
	for _, t := range s.Tables {
		if t != nil && t.Database != "" {
			tblDB := DatabaseDef{Catalog: t.Catalog, Name: t.Database}
			if tblDB.LookupKey() == targetKey {
				return true
			}
		}
	}
	for _, v := range s.Views {
		if v != nil && v.Database != "" {
			vwDB := DatabaseDef{Catalog: v.Catalog, Name: v.Database}
			if vwDB.LookupKey() == targetKey {
				return true
			}
		}
	}
	return false
}

func tablePropertyMatches(curProps map[string]string, key, desiredVal string) bool {
	switch key {
	case "colocate_with":
		return strings.TrimSpace(curProps[key]) == strings.TrimSpace(desiredVal)
	case "bloom_filter_columns":
		return normalizeBloomFilterColumns(curProps[key]) == normalizeBloomFilterColumns(desiredVal)
	case "compaction_policy":
		return normalizeCompactionPolicy(curProps[key]) == normalizeCompactionPolicy(desiredVal)
	case "file_cache_ttl_seconds":
		return normalizeFileCacheTTL(curProps[key]) == normalizeFileCacheTTL(desiredVal)
	case "enable_single_replica_compaction",
		"dynamic_partition.enable",
		"dynamic_partition.create_history_partition":
		return normalizeBoolPropertyDefaultFalse(curProps[key]) == normalizeBoolPropertyDefaultFalse(desiredVal)
	case "dynamic_partition.time_unit":
		curVal, curExists := curProps[key]
		if !curExists {
			return false
		}
		return strings.EqualFold(strings.TrimSpace(curVal), strings.TrimSpace(desiredVal))
	case "dynamic_partition.start":
		curVal := strings.TrimSpace(curProps[key])
		if curVal == "" {
			curVal = "-2147483648"
		}
		desVal := strings.TrimSpace(desiredVal)
		if desVal == "" {
			desVal = "-2147483648"
		}
		return curVal == desVal
	}
	if curVal, exists := curProps[key]; exists {
		return curVal == desiredVal
	}
	// Live Doris SHOW CREATE TABLE renders "replication_num" = "N" as
	// "replication_allocation" = "tag.location.default: N" (and vice versa).
	if key == "replication_num" {
		if alloc, ok := curProps["replication_allocation"]; ok {
			if count, ok := replicationCountFromAllocation(alloc); ok && count == strings.TrimSpace(desiredVal) {
				return true
			}
		}
	}
	if key == "replication_allocation" {
		if repNum, ok := curProps["replication_num"]; ok {
			if count, ok := replicationCountFromAllocation(desiredVal); ok && count == strings.TrimSpace(repNum) {
				return true
			}
		}
	}
	// Doris Iceberg SQL uses "compression_codec" while Iceberg HCL uses "write.parquet.compression-codec".
	if key == "write.parquet.compression-codec" {
		if codec, ok := curProps["compression_codec"]; ok && strings.EqualFold(strings.TrimSpace(codec), strings.TrimSpace(desiredVal)) {
			return true
		}
	}
	if key == "compression_codec" {
		if codec, ok := curProps["write.parquet.compression-codec"]; ok && strings.EqualFold(strings.TrimSpace(codec), strings.TrimSpace(desiredVal)) {
			return true
		}
	}
	return false
}

func replicationCountFromAllocation(alloc string) (string, bool) {
	parts := strings.Split(alloc, ",")
	total := 0
	found := false
	for _, p := range parts {
		colonIdx := strings.LastIndexByte(p, ':')
		if colonIdx < 0 {
			return "", false
		}
		n, err := strconv.Atoi(strings.TrimSpace(p[colonIdx+1:]))
		if err != nil || n <= 0 {
			return "", false
		}
		total += n
		found = true
	}
	if !found {
		return "", false
	}
	return strconv.Itoa(total), true
}

func shouldBuildIndexOnline(using string) bool {
	switch strings.ToUpper(strings.TrimSpace(using)) {
	case "INVERTED", "NGRAM_BF", "ANN":
		return true
	default:
		return false
	}
}

func pairTableIndexes(current, desired []*IndexDef) (matchedCurrent, matchedDesired []bool) {
	matchedCurrent = make([]bool, len(current))
	matchedDesired = make([]bool, len(desired))

	// Pass 1: exact name + exact IndexDef.Equal match.
	for di, dIdx := range desired {
		if dIdx == nil {
			matchedDesired[di] = true
			continue
		}
		for ci, cIdx := range current {
			if matchedCurrent[ci] {
				continue
			}
			if cIdx == nil {
				matchedCurrent[ci] = true
				continue
			}
			if cIdx.Name == dIdx.Name && cIdx.Equal(dIdx) {
				matchedCurrent[ci] = true
				matchedDesired[di] = true
				break
			}
		}
	}

	// Track lowercase names of still-unmatched desired indexes so Pass 2 does not
	// steal a current index whose name is claimed by an unmatched desired index.
	claimedDesiredNames := make(map[string]int, len(desired))
	for di, dIdx := range desired {
		if matchedDesired[di] || dIdx == nil {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(dIdx.Name))
		if name != "" {
			claimedDesiredNames[name]++
		}
	}

	// Pass 2: semantic single-column match on normalized (column, index-type, properties)
	// with consistent comment equality.
	for di, dIdx := range desired {
		if matchedDesired[di] || dIdx == nil {
			continue
		}
		dLower := strings.ToLower(strings.TrimSpace(dIdx.Name))
		for ci, cIdx := range current {
			if matchedCurrent[ci] || cIdx == nil {
				continue
			}
			if cIdx.Comment != dIdx.Comment {
				continue
			}
			cLower := strings.ToLower(strings.TrimSpace(cIdx.Name))
			if cLower != dLower && claimedDesiredNames[cLower] > 0 {
				continue
			}
			if singleColumnIndexesSemanticallyEqual(cIdx, dIdx) {
				matchedCurrent[ci] = true
				matchedDesired[di] = true
				if claimedDesiredNames[dLower] > 0 {
					claimedDesiredNames[dLower]--
				}
				break
			}
		}
	}

	return matchedCurrent, matchedDesired
}

func singleColumnIndexesSemanticallyEqual(a, b *IndexDef) bool {
	if a == nil || b == nil || len(a.Columns) != 1 || len(b.Columns) != 1 {
		return false
	}
	if normalizeIndexColumnName(a.Columns[0]) != normalizeIndexColumnName(b.Columns[0]) {
		return false
	}
	if normalizeIndexUsing(a.Using) != normalizeIndexUsing(b.Using) {
		return false
	}
	return normalizedIndexPropsEqual(a.Using, a.Properties, b.Properties)
}

func normalizeIndexColumnName(col string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(col), "`"))
}

func normalizeIndexUsing(using string) string {
	u := strings.ToUpper(strings.TrimSpace(using))
	if u == "" {
		return "INVERTED"
	}
	return u
}

func isMutableTableProperty(key string) bool {
	switch key {
	case "colocate_with",
		"compaction_policy",
		"file_cache_ttl_seconds",
		"group_commit_interval_ms",
		"bloom_filter_columns",
		"compression_codec",
		"replication_num",
		"replication_allocation",
		"enable_single_replica_compaction":
		return true
	}
	return strings.HasPrefix(key, "write.parquet.") ||
		strings.HasPrefix(key, "dynamic_partition.")
}

func diffPlatformObjects(current, desired []*PlatformObject) []Statement {
	var stmts []Statement
	currentByKey := make(map[string]*PlatformObject, len(current))
	for _, p := range current {
		currentByKey[p.Kind+":"+p.Name] = p
	}

	for _, dp := range desired {
		cp, existed := currentByKey[dp.Kind+":"+dp.Name]
		if !existed {
			stmts = append(stmts, Statement{
				Kind:     StmtPlatformObject,
				Platform: dp.Clone(),
			})
			continue
		}
		if !platformObjectsEqual(cp, dp) {
			if dp.Kind == "WORKLOAD_GROUP" && len(dp.Properties) > 0 {
				stmts = append(stmts, Statement{
					Kind: StmtPlatformObject,
					Platform: &PlatformObject{
						Kind:       "ALTER_WORKLOAD_GROUP",
						Name:       dp.Name,
						Properties: append([]Property(nil), dp.Properties...),
					},
				})
			} else {
				stmts = append(stmts, Statement{
					Kind:     StmtPlatformObject,
					Platform: dp.Clone(),
				})
			}
		}
	}
	return stmts
}

func platformObjectsEqual(a, b *PlatformObject) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Kind != b.Kind || a.Name != b.Name {
		return false
	}
	if len(a.Properties) != len(b.Properties) {
		return false
	}
	mapA := propertiesToMap(a.Properties)
	mapB := propertiesToMap(b.Properties)
	if len(mapA) != len(mapB) {
		return false
	}
	for k, v := range mapA {
		if vb, ok := mapB[k]; !ok || v != vb {
			return false
		}
	}
	if len(a.Properties) == 0 {
		return strings.TrimSpace(a.RawSQL) == strings.TrimSpace(b.RawSQL)
	}
	return true
}

func viewsEqual(cur, des *ViewDef) bool {
	if cur == nil || des == nil {
		return cur == des
	}
	if cur.Materialized != des.Materialized {
		return false
	}
	if cur.Materialized {
		return formatMaterializedViewForEquality(cur) == formatMaterializedViewForEquality(des)
	}
	return normalizeViewSQL(cur) == normalizeViewSQL(des)
}

func formatMaterializedViewForEquality(v *ViewDef) string {
	cp := v.Clone()
	cp.IfNotExists = false
	sqlStr := FormatView(cp)
	if after := consumePhraseCI(sqlStr, "CREATE", "MATERIALIZED", "VIEW"); after != sqlStr {
		if withoutINE := consumePhraseCI(after, "IF", "NOT", "EXISTS"); withoutINE != after {
			after = withoutINE
		}
		after = strings.TrimSpace(after)
		if nameTok, _ := readQualifiedTableToken(after); nameTok != "" {
			normName := normalizeTableLookupKey(nameTok)
			if normName == "" {
				normName = v.LookupKey()
			}
			sqlStr = "CREATE MATERIALIZED VIEW " + normName + after[len(nameTok):]
		} else {
			sqlStr = "CREATE MATERIALIZED VIEW " + after
		}
	}
	return normalizeSQLWhitespace(sqlStr)
}

func normalizeViewSQL(v *ViewDef) string {
	if v == nil {
		return ""
	}
	return normalizeSQLWhitespace(v.AsSQL)
}

// normalizeSQLWhitespace collapses formatting whitespace runs into single spaces
// only outside single-quoted, double-quoted, and backtick-quoted segments.
func normalizeSQLWhitespace(s string) string {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(s), ";"))
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	var inSingle, inDouble, inBacktick bool
	n := len(trimmed)
	for i := 0; i < n; {
		ch := trimmed[i]
		if inSingle {
			b.WriteByte(ch)
			if ch == '\\' && i+1 < n {
				i++
				b.WriteByte(trimmed[i])
			} else if ch == '\'' {
				if i+1 < n && trimmed[i+1] == '\'' {
					i++
					b.WriteByte(trimmed[i])
				} else {
					inSingle = false
				}
			}
			i++
			continue
		}
		if inDouble {
			b.WriteByte(ch)
			if ch == '\\' && i+1 < n {
				i++
				b.WriteByte(trimmed[i])
			} else if ch == '"' {
				if i+1 < n && trimmed[i+1] == '"' {
					i++
					b.WriteByte(trimmed[i])
				} else {
					inDouble = false
				}
			}
			i++
			continue
		}
		if inBacktick {
			b.WriteByte(ch)
			if ch == '`' {
				if i+1 < n && trimmed[i+1] == '`' {
					i++
					b.WriteByte(trimmed[i])
				} else {
					inBacktick = false
				}
			}
			i++
			continue
		}
		if isSQLSpace(ch) {
			for i < n && isSQLSpace(trimmed[i]) {
				i++
			}
			if b.Len() > 0 && i < n {
				prev := b.String()[b.Len()-1]
				next := trimmed[i]
				if prev != '(' && next != ')' {
					b.WriteByte(' ')
				}
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '`':
			inBacktick = true
		}
		b.WriteByte(ch)
		i++
	}
	return b.String()
}
