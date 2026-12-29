package doris

import (
	"fmt"
	"strings"
)

// IsReservedKeyword reports whether colName is a reserved SQL keyword in
// Apache Doris 4.x that must be backtick-quoted in DDL statements.
func IsReservedKeyword(colName string) bool {
	switch strings.ToLower(strings.TrimSpace(colName)) {
	case "system", "key", "keys", "order", "range", "values", "index", "rank",
		"group", "table", "tables", "database", "databases", "schema", "schemas",
		"partition", "partitions", "buckets", "desc", "describe", "asc", "default",
		"primary", "unique", "duplicate", "aggregate", "check", "references",
		"foreign", "constraint", "select", "from", "where", "join", "inner",
		"left", "right", "full", "outer", "cross", "on", "using", "in", "is",
		"null", "not", "and", "or", "xor", "as", "by", "limit", "offset",
		"having", "union", "intersect", "except", "all", "distinct", "case",
		"when", "then", "else", "end", "exists", "between", "like", "ilike",
		"regexp", "rlike", "div", "mod", "interval", "function", "procedure",
		"trigger", "view", "grant", "revoke", "show", "explain", "use", "set",
		"kill", "load", "export", "backup", "restore", "alter", "create", "drop",
		"truncate", "rename", "replace", "insert", "update", "delete", "merge",
		"into", "over", "window", "rows", "preceding", "following", "current",
		"true", "false", "properties", "inverted", "ngram_bf", "ann", "bitmap":
		return true
	default:
		return false
	}
}

// FormatIdent formats a single SQL column/object identifier, quoting it with
// backticks if it is a Doris reserved keyword.
func FormatIdent(ident string) string {
	clean := strings.Trim(strings.TrimSpace(ident), "`")
	if IsReservedKeyword(clean) {
		return "`" + clean + "`"
	}
	return clean
}

// FormatIdentList formats a slice of column identifiers as a comma-separated list.
func FormatIdentList(cols []string) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = FormatIdent(c)
	}
	return strings.Join(out, ", ")
}

// NormalizeType normalizes a Doris or Iceberg SQL type string into canonical
// uppercase form with standardized comma spacing (e.g. "DECIMALV3(12, 4)", "ARRAY<VARCHAR(64)>"),
// preserving STRUCT<...> field names in their original case and normalizing live Doris
// SHOW CREATE TABLE type aliases (e.g. TINYINT(1) -> BOOLEAN, INT(11) -> INT,
// INTEGER -> INT, DOUBLE PRECISION -> DOUBLE).
func NormalizeType(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	upper := strings.ToUpper(s)

	if strings.HasPrefix(upper, "ARRAY<") && strings.HasSuffix(s, ">") {
		inner := s[6 : len(s)-1]
		return "ARRAY<" + NormalizeType(inner) + ">"
	}
	if strings.HasPrefix(upper, "MAP<") && strings.HasSuffix(s, ">") {
		inner := s[4 : len(s)-1]
		parts := splitTopLevelComma(inner)
		if len(parts) == 2 {
			return "MAP<" + NormalizeType(parts[0]) + ", " + NormalizeType(parts[1]) + ">"
		}
	}
	if strings.HasPrefix(upper, "STRUCT<") && strings.HasSuffix(s, ">") {
		inner := s[7 : len(s)-1]
		fields := splitTopLevelComma(inner)
		normFields := make([]string, 0, len(fields))
		for _, f := range fields {
			f = strings.TrimSpace(f)
			if f == "" {
				continue
			}
			fName, fType, ok := splitStructField(f)
			if !ok {
				normFields = append(normFields, NormalizeType(f))
				continue
			}
			normFields = append(normFields, fName+":"+NormalizeType(fType))
		}
		return "STRUCT<" + strings.Join(normFields, ", ") + ">"
	}

	// Normalize multi-word SQL type aliases before stripping whitespace.
	collapsed := strings.Join(strings.Fields(upper), " ")
	switch {
	case collapsed == "DOUBLE PRECISION":
		return "DOUBLE"
	case strings.HasPrefix(collapsed, "CHARACTER VARYING("):
		s = "VARCHAR(" + strings.TrimPrefix(collapsed, "CHARACTER VARYING(")
	}

	var b strings.Builder
	b.Grow(len(s) + 4)
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			continue
		}
		if ch >= 'a' && ch <= 'z' {
			ch = ch - 'a' + 'A'
		}
		if ch == ',' {
			b.WriteString(", ")
			continue
		}
		b.WriteByte(ch)
	}
	norm := b.String()
	switch norm {
	case "BOOL", "TINYINT(1)":
		return "BOOLEAN"
	case "INTEGER":
		return "INT"
	}
	if base, ok := stripIntegerDisplayWidth(norm); ok {
		return base
	}
	return norm
}

func splitStructField(field string) (string, string, bool) {
	inBacktick := false
	parenDepth := 0
	angleDepth := 0
	for i := 0; i < len(field); i++ {
		ch := field[i]
		if ch == '`' {
			inBacktick = !inBacktick
			continue
		}
		if inBacktick {
			continue
		}
		switch ch {
		case '(':
			parenDepth++
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
		case '<':
			angleDepth++
		case '>':
			if angleDepth > 0 {
				angleDepth--
			}
		case ':':
			if parenDepth == 0 && angleDepth == 0 {
				name := strings.Trim(strings.TrimSpace(field[:i]), "`")
				typ := strings.TrimSpace(field[i+1:])
				if name != "" && typ != "" {
					return name, typ, true
				}
			}
		}
	}
	nameTok, rest := nextToken(field)
	name := strings.Trim(strings.TrimSpace(nameTok), "`")
	typ := strings.TrimSpace(rest)
	if name != "" && typ != "" {
		return name, typ, true
	}
	return "", "", false
}

func stripIntegerDisplayWidth(norm string) (string, bool) {
	openIdx := strings.IndexByte(norm, '(')
	if openIdx <= 0 || !strings.HasSuffix(norm, ")") {
		return "", false
	}
	base := norm[:openIdx]
	digits := norm[openIdx+1 : len(norm)-1]
	if digits == "" {
		return "", false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return "", false
		}
	}
	switch base {
	case "TINYINT":
		if digits == "1" {
			return "BOOLEAN", true
		}
		return "TINYINT", true
	case "SMALLINT":
		return "SMALLINT", true
	case "INT", "INTEGER":
		return "INT", true
	case "BIGINT":
		return "BIGINT", true
	case "LARGEINT":
		return "LARGEINT", true
	default:
		return "", false
	}
}

// TypesSemanticallyEqual reports whether t1 and t2 are semantically identical
// in Apache Doris 4.x / Apache Iceberg, accounting for Doris 4.x SHOW CREATE TABLE
// type aliases (DATE == DATEV2, DATETIME == DATETIMEV2 == DATETIME(0) == DATETIMEV2(0),
// DATETIME(p) == DATETIMEV2(p), and DECIMAL(p, s) == DECIMALV3(p, s)), including nested
// ARRAY, MAP, and STRUCT types.
func TypesSemanticallyEqual(t1, t2 string) bool {
	return CanonicalSemanticType(t1) == CanonicalSemanticType(t2)
}

// CanonicalSemanticType maps a normalized SQL type to its canonical Doris 4.x
// semantic form for equality comparisons.
func CanonicalSemanticType(raw string) string {
	norm := NormalizeType(raw)
	if norm == "" {
		return ""
	}
	if strings.HasPrefix(norm, "ARRAY<") && strings.HasSuffix(norm, ">") {
		return "ARRAY<" + CanonicalSemanticType(norm[6:len(norm)-1]) + ">"
	}
	if strings.HasPrefix(norm, "MAP<") && strings.HasSuffix(norm, ">") {
		parts := splitTopLevelComma(norm[4 : len(norm)-1])
		if len(parts) == 2 {
			return "MAP<" + CanonicalSemanticType(parts[0]) + ", " + CanonicalSemanticType(parts[1]) + ">"
		}
	}
	if strings.HasPrefix(norm, "STRUCT<") && strings.HasSuffix(norm, ">") {
		fields := splitTopLevelComma(norm[7 : len(norm)-1])
		out := make([]string, 0, len(fields))
		for _, f := range fields {
			if fName, fType, ok := splitStructField(f); ok {
				out = append(out, fName+":"+CanonicalSemanticType(fType))
			} else {
				out = append(out, CanonicalSemanticType(f))
			}
		}
		return "STRUCT<" + strings.Join(out, ", ") + ">"
	}
	switch norm {
	case "DATE", "DATEV2":
		return "DATEV2"
	case "DATETIME", "DATETIMEV2", "DATETIME(0)", "DATETIMEV2(0)":
		return "DATETIMEV2"
	case "TEXT", "STRING":
		return "STRING"
	}
	if strings.HasPrefix(norm, "DATETIME(") && strings.HasSuffix(norm, ")") {
		return "DATETIMEV2(" + strings.TrimPrefix(norm, "DATETIME(")
	}
	if strings.HasPrefix(norm, "DECIMAL(") && strings.HasSuffix(norm, ")") {
		norm = "DECIMALV3(" + strings.TrimPrefix(norm, "DECIMAL(")
	}
	if strings.HasPrefix(norm, "DECIMALV3(") && strings.HasSuffix(norm, ")") {
		inner := strings.TrimSuffix(strings.TrimPrefix(norm, "DECIMALV3("), ")")
		if !strings.Contains(inner, ",") {
			return "DECIMALV3(" + strings.TrimSpace(inner) + ", 0)"
		}
		return "DECIMALV3(" + inner + ")"
	}
	return norm
}

// FormatColumnDef formats a single ColumnDef for use inside CREATE TABLE or ALTER TABLE.
func FormatColumnDef(c *ColumnDef) string {
	if c == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(FormatIdent(c.Name))
	b.WriteByte(' ')
	b.WriteString(NormalizeType(c.Type))
	if c.AggType != "" {
		b.WriteByte(' ')
		b.WriteString(strings.ToUpper(strings.TrimSpace(c.AggType)))
	}
	if !c.Nullable {
		b.WriteString(" NOT NULL")
	}
	if c.HasDefault {
		if strings.HasPrefix(NormalizeType(c.Type), "ARRAY<") && strings.TrimSpace(c.Default) == "[]" {
			b.WriteString(" DEFAULT []")
		} else {
			_, _ = fmt.Fprintf(&b, " DEFAULT %q", c.Default)
		}
	}
	if c.Comment != "" {
		_, _ = fmt.Fprintf(&b, " COMMENT %q", c.Comment)
	}
	return b.String()
}

// FormatIndexDefInline formats an inline INDEX definition.
func FormatIndexDefInline(idx *IndexDef) string {
	if idx == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("INDEX ")
	b.WriteString(idx.Name)
	b.WriteString(" (")
	b.WriteString(FormatIdentList(idx.Columns))
	b.WriteString(") USING ")
	usingUpper := strings.ToUpper(strings.TrimSpace(idx.Using))
	b.WriteString(usingUpper)
	if len(idx.Properties) > 0 {
		pairs := make([]string, len(idx.Properties))
		for i, p := range idx.Properties {
			pairs[i] = fmt.Sprintf("%q = %q", p.Key, p.Value)
		}
		b.WriteString(" PROPERTIES (")
		b.WriteString(strings.Join(pairs, ", "))
		b.WriteByte(')')
	}
	if idx.Comment != "" {
		_, _ = fmt.Fprintf(&b, " COMMENT %q", idx.Comment)
	}
	return b.String()
}

// FormatCreateDatabase renders a canonical CREATE DATABASE / CREATE SCHEMA statement.
func FormatCreateDatabase(d *DatabaseDef) string {
	if d == nil {
		return ""
	}
	kw := "DATABASE"
	if d.IsSchemaKeyword {
		kw = "SCHEMA"
	}
	if d.IfNotExists {
		return fmt.Sprintf("CREATE %s IF NOT EXISTS %s;", kw, d.CanonicalName())
	}
	return fmt.Sprintf("CREATE %s %s;", kw, d.CanonicalName())
}

// FormatCreateTable renders a deterministic, canonical CREATE TABLE statement for t.
func FormatCreateTable(t *TableDef) string {
	if t == nil {
		return ""
	}
	var bodyLines []string
	for _, c := range t.Columns {
		bodyLines = append(bodyLines, "    "+FormatColumnDef(c))
	}
	for _, idx := range t.Indexes {
		bodyLines = append(bodyLines, "    "+FormatIndexDefInline(idx))
	}

	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	if t.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	b.WriteString(t.CanonicalName())
	b.WriteString(" (\n")
	b.WriteString(strings.Join(bodyLines, ",\n"))
	b.WriteString("\n)")

	if t.Key != nil && len(t.Key.Columns) > 0 {
		b.WriteByte('\n')
		b.WriteString(string(t.Key.Kind))
		b.WriteString(" KEY(")
		b.WriteString(FormatIdentList(t.Key.Columns))
		b.WriteByte(')')
	}

	if len(t.ClusterBy) > 0 {
		b.WriteByte('\n')
		b.WriteString("CLUSTER BY(")
		b.WriteString(FormatIdentList(t.ClusterBy))
		b.WriteByte(')')
	}

	if t.Comment != "" {
		b.WriteByte('\n')
		_, _ = fmt.Fprintf(&b, "COMMENT %q", t.Comment)
	}

	if t.Partition != nil {
		b.WriteByte('\n')
		if t.Partition.Auto {
			b.WriteString("AUTO ")
		}
		switch strings.ToUpper(t.Partition.Kind) {
		case "LIST", "RANGE":
			b.WriteString("PARTITION BY ")
			b.WriteString(strings.ToUpper(t.Partition.Kind))
			b.WriteString(" (")
			if expr := strings.TrimSpace(t.Partition.RawExpr); expr != "" {
				b.WriteString(expr)
			} else {
				b.WriteString(FormatIdentList(t.Partition.Columns))
			}
			b.WriteByte(')')
			raw := strings.TrimSpace(t.Partition.PartitionsRaw)
			if raw == "" {
				raw = "()"
			}
			b.WriteByte(' ')
			b.WriteString(raw)
		case "EXPR":
			b.WriteString("PARTITION BY (")
			b.WriteString(strings.TrimSpace(t.Partition.RawExpr))
			b.WriteByte(')')
		}
	}

	if len(t.OrderBy) > 0 {
		b.WriteByte('\n')
		b.WriteString("ORDER BY (")
		b.WriteString(FormatIdentList(t.OrderBy))
		b.WriteByte(')')
	}

	if t.Distribution != nil {
		b.WriteByte('\n')
		if strings.EqualFold(t.Distribution.Kind, "RANDOM") {
			b.WriteString("DISTRIBUTED BY RANDOM BUCKETS ")
			b.WriteString(t.Distribution.Buckets)
		} else {
			b.WriteString("DISTRIBUTED BY HASH(")
			b.WriteString(FormatIdentList(t.Distribution.Columns))
			b.WriteString(") BUCKETS ")
			b.WriteString(t.Distribution.Buckets)
		}
	}

	if len(t.Rollups) > 0 {
		parts := make([]string, 0, len(t.Rollups))
		for _, r := range t.Rollups {
			if r == nil || r.Name == "" || len(r.Columns) == 0 {
				continue
			}
			parts = append(parts, fmt.Sprintf("%s (%s)", FormatIdent(r.Name), FormatIdentList(r.Columns)))
		}
		if len(parts) > 0 {
			b.WriteString("\nROLLUP (")
			b.WriteString(strings.Join(parts, ", "))
			b.WriteByte(')')
		}
	}

	if len(t.Properties) > 0 {
		b.WriteString("\nPROPERTIES (\n")
		propLines := make([]string, len(t.Properties))
		for i, p := range t.Properties {
			propLines[i] = fmt.Sprintf("    %q = %q", p.Key, p.Value)
		}
		b.WriteString(strings.Join(propLines, ",\n"))
		b.WriteString("\n)")
	}

	b.WriteByte(';')
	return b.String()
}

// FormatView renders a CREATE [OR REPLACE] VIEW or CREATE MATERIALIZED VIEW statement.
func FormatView(v *ViewDef) string {
	if v == nil {
		return ""
	}
	asBody := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v.AsSQL), ";"))
	if v.RawSQL != "" {
		rawTrimmed := trimLeadingSQLTrivia(v.RawSQL)
		rawIsMat := consumePhraseCI(rawTrimmed, "CREATE", "MATERIALIZED", "VIEW") != rawTrimmed
		if rawIsMat == v.Materialized {
			if asBody != "" {
				if header, _, ok := splitTopLevelKeywordCI(strings.TrimSpace(v.RawSQL), "AS"); ok {
					return fmt.Sprintf("%s\nAS\n%s;", strings.TrimRight(header, " \t\r\n"), asBody)
				}
			} else {
				raw := strings.TrimSpace(v.RawSQL)
				if !strings.HasSuffix(raw, ";") {
					raw += ";"
				}
				return raw
			}
		} else if asBody == "" {
			if _, extractedAs, ok := splitTopLevelKeywordCI(strings.TrimSpace(v.RawSQL), "AS"); ok {
				asBody = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(extractedAs), ";"))
			}
		}
	}
	kw := "CREATE VIEW"
	if v.Materialized {
		kw = "CREATE MATERIALIZED VIEW"
		if v.IfNotExists {
			kw = "CREATE MATERIALIZED VIEW IF NOT EXISTS"
		}
	} else if v.OrReplace {
		kw = "CREATE OR REPLACE VIEW"
	} else if v.IfNotExists {
		kw = "CREATE VIEW IF NOT EXISTS"
	}
	return fmt.Sprintf("%s %s AS\n%s;", kw, v.CanonicalName(), asBody)
}

// FormatPlatformObject renders a platform-level DDL statement.
func FormatPlatformObject(p *PlatformObject) string {
	if p == nil {
		return ""
	}
	if p.RawSQL != "" {
		raw := strings.TrimSpace(p.RawSQL)
		if !strings.HasSuffix(raw, ";") {
			raw += ";"
		}
		return raw
	}
	switch p.Kind {
	case "SET_DEFAULT_STORAGE_VAULT":
		return fmt.Sprintf("SET %s AS DEFAULT STORAGE VAULT;", p.Name)
	case "STORAGE_VAULT", "WORKLOAD_GROUP", "CATALOG", "RESOURCE":
		kw := strings.ReplaceAll(p.Kind, "_", " ")
		ine := ""
		if p.IfNotExists {
			ine = "IF NOT EXISTS "
		}
		var b strings.Builder
		_, _ = fmt.Fprintf(&b, "CREATE %s %s%s", kw, ine, p.Name)
		if len(p.Properties) > 0 {
			b.WriteString("\nPROPERTIES (\n")
			lines := make([]string, len(p.Properties))
			for i, prop := range p.Properties {
				lines[i] = fmt.Sprintf("    %q = %q", prop.Key, prop.Value)
			}
			b.WriteString(strings.Join(lines, ",\n"))
			b.WriteString("\n)")
		}
		b.WriteByte(';')
		return b.String()
	case "ALTER_WORKLOAD_GROUP":
		var b strings.Builder
		_, _ = fmt.Fprintf(&b, "ALTER WORKLOAD GROUP %s", p.Name)
		if len(p.Properties) > 0 {
			b.WriteString("\nPROPERTIES (\n")
			lines := make([]string, len(p.Properties))
			for i, prop := range p.Properties {
				lines[i] = fmt.Sprintf("    %q = %q", prop.Key, prop.Value)
			}
			b.WriteString(strings.Join(lines, ",\n"))
			b.WriteString("\n)")
		}
		b.WriteByte(';')
		return b.String()
	}
	return ""
}

// FormatSchema renders the entire Schema into deterministic canonical SQL.
func FormatSchema(s *Schema) string {
	if s == nil {
		return ""
	}
	var blocks []string
	for _, p := range s.PlatformObjects {
		if sql := FormatPlatformObject(p); sql != "" {
			blocks = append(blocks, sql)
		}
	}
	for _, d := range s.Databases {
		if sql := FormatCreateDatabase(d); sql != "" {
			blocks = append(blocks, sql)
		}
	}
	for _, t := range s.Tables {
		if sql := FormatCreateTable(t); sql != "" {
			blocks = append(blocks, sql)
		}
	}
	for _, v := range s.Views {
		if sql := FormatView(v); sql != "" {
			blocks = append(blocks, sql)
		}
	}
	if len(blocks) == 0 {
		return ""
	}
	return strings.Join(blocks, "\n\n") + "\n"
}

// FormatStatements renders a slice of Statements into deterministic SQL text.
func FormatStatements(stmts []Statement) string {
	if len(stmts) == 0 {
		return ""
	}
	var blocks []string
	for _, st := range stmts {
		if sql := st.SQL(); sql != "" {
			blocks = append(blocks, sql)
		}
	}
	if len(blocks) == 0 {
		return ""
	}
	return strings.Join(blocks, "\n\n") + "\n"
}
