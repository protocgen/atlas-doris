// Command atlas-doris provides an Atlas-compatible schema migration driver,
// differ, linter, executor, and external_schema plugin for Apache Doris 4.x
// and Apache Iceberg v2.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/protocgen/atlas-doris/pkg/doris"
	"github.com/protocgen/atlas-doris/pkg/external"
	"github.com/protocgen/atlas-doris/pkg/migrate"
)

// Version is the semantic version reported by atlas-doris.
var Version = "v0.6.0"

var exitFunc = os.Exit

func main() {
	exitFunc(Run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

// Run executes the atlas-doris CLI with the given arguments and output writers.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 1
	}

	switch args[0] {
	case "version", "--version", "-v":
		_, _ = fmt.Fprintf(stdout, "atlas-doris %s\n", Version)
		return 0
	case "help", "--help", "-h":
		printUsage(stdout)
		return 0
	case "migrate":
		return runMigrate(ctx, args[1:], stdout, stderr)
	case "schema":
		return runSchema(ctx, args[1:], stdout, stderr)
	case "external-schema":
		return runExternalSchema(ctx, args[1:], stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n\n", args[0])
		printUsage(stderr)
		return 1
	}
}

func runMigrate(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "migrate subcommand required: diff | validate | hash | lint | status | apply")
		return 1
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "diff":
		return runMigrateDiff(ctx, rest, stdout, stderr)
	case "validate":
		return runMigrateValidate(rest, stdout, stderr)
	case "hash":
		return runMigrateHash(rest, stdout, stderr)
	case "lint":
		return runMigrateLint(ctx, rest, stdout, stderr)
	case "status":
		return runMigrateStatus(ctx, rest, stdout, stderr)
	case "apply":
		return runMigrateApply(ctx, rest, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "unknown migrate subcommand %q\n", sub)
		return 1
	}
}

func runMigrateDiff(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate diff", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dirURL, target, pluginPath, versionOverride string
	var allowDestructive bool
	var toURLs, includes multiStringFlag
	fs.StringVar(&dirURL, "dir", "", "migration directory URL (file://path/to/migrations)")
	fs.Var(&toURLs, "to", "desired schema URL (file://path or proto://path, repeatable)")
	fs.StringVar(&target, "target", "", "target filter: all | doris | iceberg")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.StringVar(&versionOverride, "version", "", "optional explicit 14-digit migration version")
	fs.BoolVar(&allowDestructive, "allow-drop-column", false, "allow destructive column/table drops")
	fs.BoolVar(&allowDestructive, "allow-destructive", false, "allow destructive column/table drops")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"--allow-drop-column": true,
		"--allow-destructive": true,
	})
	if err := fs.Parse(reordered); err != nil {
		return 1
	}
	if dirURL == "" || len(toURLs) == 0 {
		_, _ = fmt.Fprintln(stderr, "migrate diff requires --dir and --to")
		return 1
	}
	migName := "migration"
	if fs.NArg() > 0 {
		migName = fs.Arg(0)
	}

	desired, err := external.LoadSchemas(ctx, toURLs, external.LoadOptions{
		Target:        external.TargetFilter(strings.ToLower(target)),
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load desired schema: %v\n", err)
		return 1
	}

	fileName, stmts, err := migrate.DiffAndWrite(dirURL, migName, desired, migrate.DiffWriteOptions{
		LintOptions: doris.LintOptions{AllowDestructive: allowDestructive},
		Version:     versionOverride,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "migrate diff failed: %v\n", err)
		return 1
	}
	if len(stmts) == 0 {
		_, _ = fmt.Fprintln(stdout, "The migration directory is synced with the desired state, no changes to be made.")
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "Created migration %s (%d statement(s))\n", fileName, len(stmts))
	return 0
}

func runMigrateValidate(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate validate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dirURL string
	var allowDestructive bool
	fs.StringVar(&dirURL, "dir", "", "migration directory URL (file://path/to/migrations)")
	fs.BoolVar(&allowDestructive, "allow-drop-column", false, "allow destructive column/table drops")
	fs.BoolVar(&allowDestructive, "allow-destructive", false, "allow destructive column/table drops")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"--allow-drop-column": true,
		"--allow-destructive": true,
	})
	if err := fs.Parse(reordered); err != nil {
		return 1
	}
	if dirURL == "" {
		_, _ = fmt.Fprintln(stderr, "migrate validate requires --dir")
		return 1
	}
	if err := migrate.ValidateDir(dirURL, doris.LintOptions{AllowDestructive: allowDestructive}); err != nil {
		_, _ = fmt.Fprintf(stderr, "migrate validate failed: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "migrations directory is valid")
	return 0
}

func runMigrateHash(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate hash", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dirURL string
	fs.StringVar(&dirURL, "dir", "", "migration directory URL (file://path/to/migrations)")

	if err := fs.Parse(reorderFlagsFirst(args, nil)); err != nil {
		return 1
	}
	if dirURL == "" {
		_, _ = fmt.Fprintln(stderr, "migrate hash requires --dir")
		return 1
	}
	if err := migrate.HashDir(dirURL); err != nil {
		_, _ = fmt.Fprintf(stderr, "migrate hash failed: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "atlas.sum updated")
	return 0
}

func runMigrateLint(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate lint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dirURL, target, pluginPath string
	var allowDestructive bool
	var toURLs, includes multiStringFlag
	fs.StringVar(&dirURL, "dir", "", "migration directory URL (file://path/to/migrations)")
	fs.Var(&toURLs, "to", "optional desired target schema URL (file:// or proto://, repeatable)")
	fs.StringVar(&target, "target", "", "target filter: all | doris | iceberg")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.BoolVar(&allowDestructive, "allow-drop-column", false, "allow destructive column/table drops")
	fs.BoolVar(&allowDestructive, "allow-destructive", false, "allow destructive column/table drops")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"--allow-drop-column": true,
		"--allow-destructive": true,
	})
	if err := fs.Parse(reordered); err != nil {
		return 1
	}
	if dirURL == "" {
		_, _ = fmt.Fprintln(stderr, "migrate lint requires --dir")
		return 1
	}

	var desired *doris.Schema
	if len(toURLs) > 0 {
		var err error
		desired, err = external.LoadSchemas(ctx, toURLs, external.LoadOptions{
			Target:        external.TargetFilter(strings.ToLower(target)),
			ProtoIncludes: includes,
			PluginPath:    pluginPath,
		})
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "load --to schema: %v\n", err)
			return 1
		}
	}

	violations, err := migrate.LintDir(dirURL, desired, doris.LintOptions{AllowDestructive: allowDestructive})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "migrate lint error: %v\n", err)
		return 1
	}
	if len(violations) > 0 {
		for _, v := range violations {
			_, _ = fmt.Fprintln(stderr, v.String())
		}
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "migrate lint passed (0 violations)")
	return 0
}

func runMigrateStatus(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dirURL, dbURL, revisionsSchema, chainScope string
	fs.StringVar(&dirURL, "dir", "", "migration directory URL (file://path/to/migrations)")
	fs.StringVar(&dbURL, "url", "", "Doris FE URL (doris://user:pass@host:9030/db)")
	fs.StringVar(&revisionsSchema, "revisions-table", "", "optional database/schema or table for atlas_schema_revisions")
	fs.StringVar(&revisionsSchema, "revisions-schema", "", "optional database/schema for atlas_schema_revisions")
	fs.StringVar(&chainScope, "chain-scope", "", "optional migration chain scope prefix (<service>:<version>)")

	if err := fs.Parse(reorderFlagsFirst(args, nil)); err != nil {
		return 1
	}
	if dirURL == "" || dbURL == "" {
		_, _ = fmt.Fprintln(stderr, "migrate status requires --dir and --url")
		return 1
	}

	exec, err := migrate.DialExecutorWithOptions(dbURL, revisionsSchema, migrate.WithChainScope(chainScope))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "connect to Doris: %v\n", err)
		return 1
	}
	defer func() { _ = exec.Close() }()

	st, err := exec.Status(ctx, dirURL)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "migrate status failed: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "Migration Status: %s\n", st.Status)
	_, _ = fmt.Fprintf(stdout, "  -- Current Version: %s\n", st.Current)
	if st.Next != "" {
		_, _ = fmt.Fprintf(stdout, "  -- Next Version:    %s\n", st.Next)
	}
	_, _ = fmt.Fprintf(stdout, "  -- Executed Files:  %d\n", len(st.Applied))
	_, _ = fmt.Fprintf(stdout, "  -- Pending Files:   %d\n", len(st.Pending))
	return 0
}

func runMigrateApply(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate apply", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var dirURL, dbURL, baseline, revisionsSchema, chainScope string
	var dryRun, allowDestructive, nonBlocking bool
	var varPairs multiStringFlag
	fs.StringVar(&dirURL, "dir", "", "migration directory URL (file://path/to/migrations)")
	fs.StringVar(&dbURL, "url", "", "Doris FE URL (doris://user:pass@host:9030/db)")
	fs.StringVar(&baseline, "baseline", "", "optional baseline version to mark as already applied")
	fs.StringVar(&revisionsSchema, "revisions-table", "", "optional database/schema or table for atlas_schema_revisions")
	fs.StringVar(&revisionsSchema, "revisions-schema", "", "optional database/schema for atlas_schema_revisions")
	fs.StringVar(&chainScope, "chain-scope", "", "optional migration chain scope prefix (<service>:<version>)")
	fs.BoolVar(&dryRun, "dry-run", false, "validate and render SQL without executing against Doris")
	fs.BoolVar(&nonBlocking, "non-blocking", false, "return immediately on pending async Doris jobs instead of polling")
	fs.BoolVar(&allowDestructive, "allow-drop-column", false, "allow destructive column/table drops")
	fs.BoolVar(&allowDestructive, "allow-destructive", false, "allow destructive column/table drops")
	fs.Var(&varPairs, "var", "template variable KEY=VALUE (repeatable)")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"--dry-run":           true,
		"--non-blocking":      true,
		"--allow-drop-column": true,
		"--allow-destructive": true,
	})
	if err := fs.Parse(reordered); err != nil {
		return 1
	}
	if dirURL == "" {
		_, _ = fmt.Fprintln(stderr, "migrate apply requires --dir")
		return 1
	}
	if dbURL == "" && !dryRun {
		_, _ = fmt.Fprintln(stderr, "migrate apply requires --url (or --dry-run)")
		return 1
	}

	vars, err := parseKeyValueFlags(varPairs)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "invalid --var flag: %v\n", err)
		return 1
	}

	var exec *migrate.Executor
	if dbURL != "" {
		exec, err = migrate.DialExecutor(dbURL, revisionsSchema)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "connect to Doris: %v\n", err)
			return 1
		}
		defer func() { _ = exec.Close() }()
	} else {
		exec = migrate.NewExecutor(nil, revisionsSchema)
	}

	res, err := exec.Apply(ctx, migrate.ApplyOptions{
		DirPath:          dirURL,
		Vars:             vars,
		DryRun:           dryRun,
		BaselineVersion:  baseline,
		RevisionsSchema:  revisionsSchema,
		ChainScope:       chainScope,
		NonBlocking:      nonBlocking,
		AllowDestructive: allowDestructive,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "migrate apply failed: %v\n", err)
		return 1
	}

	if dryRun {
		for _, sqlStmt := range res.ExecutedSQL {
			_, _ = fmt.Fprintln(stdout, sqlStmt)
		}
		return 0
	}
	if res.AlreadyUpToDate {
		_, _ = fmt.Fprintln(stdout, "No new migrations to execute")
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "Applied %d migration file(s) (%d statement(s))\n", len(res.AppliedFiles), len(res.ExecutedSQL))
	return 0
}

func runSchema(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "schema subcommand required: inspect | diff | drift | parity")
		return 1
	}
	sub := args[0]
	rest := args[1:]

	switch sub {
	case "inspect":
		return runSchemaInspect(ctx, rest, stdout, stderr)
	case "diff":
		return runSchemaDiff(ctx, rest, stdout, stderr)
	case "drift":
		return runSchemaDrift(ctx, rest, stdout, stderr)
	case "parity":
		return runSchemaParity(ctx, rest, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "unknown schema subcommand %q\n", sub)
		return 1
	}
}

func runSchemaInspect(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("schema inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var targetURL, target, format, pluginPath string
	var includes multiStringFlag
	fs.StringVar(&targetURL, "url", "", "schema URL (file://path, proto://path, or doris://...)")
	fs.StringVar(&targetURL, "u", "", "schema URL shorthand")
	fs.StringVar(&target, "target", "", "target filter: all | doris | iceberg")
	fs.StringVar(&format, "format", "sql", "output format: sql | hcl")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	if err := fs.Parse(reorderFlagsFirst(args, nil)); err != nil {
		return 1
	}
	if targetURL == "" {
		_, _ = fmt.Fprintln(stderr, "schema inspect requires --url")
		return 1
	}

	s, err := external.LoadSchema(ctx, targetURL, external.LoadOptions{
		Target:        external.TargetFilter(strings.ToLower(target)),
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "schema inspect failed: %v\n", err)
		return 1
	}
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "sql":
		_, _ = fmt.Fprint(stdout, doris.FormatSchema(s))
	case "hcl":
		_, _ = fmt.Fprint(stdout, doris.FormatHCL(s))
	default:
		_, _ = fmt.Fprintf(stderr, "unsupported --format %q (expected sql or hcl)\n", format)
		return 1
	}
	return 0
}

func runSchemaDiff(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("schema diff", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var target, pluginPath string
	var allowDestructive bool
	var fromURLs, toURLs, includes multiStringFlag
	fs.Var(&fromURLs, "from", "source schema URL (file://path or proto://path, repeatable)")
	fs.Var(&toURLs, "to", "target schema URL (file://path or proto://path, repeatable)")
	fs.StringVar(&target, "target", "", "target filter: all | doris | iceberg")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.BoolVar(&allowDestructive, "allow-drop-column", false, "allow destructive column/table drops")
	fs.BoolVar(&allowDestructive, "allow-destructive", false, "allow destructive column/table drops")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	reordered := reorderFlagsFirst(args, map[string]bool{
		"--allow-drop-column": true,
		"--allow-destructive": true,
	})
	if err := fs.Parse(reordered); err != nil {
		return 1
	}
	if len(fromURLs) == 0 || len(toURLs) == 0 {
		_, _ = fmt.Fprintln(stderr, "schema diff requires --from and --to")
		return 1
	}

	loadOpts := external.LoadOptions{
		Target:        external.TargetFilter(strings.ToLower(target)),
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	}
	fromSchema, err := external.LoadSchemas(ctx, fromURLs, loadOpts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load --from schema: %v\n", err)
		return 1
	}
	toSchema, err := external.LoadSchemas(ctx, toURLs, loadOpts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load --to schema: %v\n", err)
		return 1
	}

	stmts, err := doris.DiffWithOptions(fromSchema, toSchema, doris.DiffOptions{
		LintOptions: doris.LintOptions{AllowDestructive: allowDestructive},
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "schema diff failed: %v\n", err)
		return 1
	}
	if len(stmts) == 0 {
		_, _ = fmt.Fprintln(stdout, "-- Schemas are identical.")
		return 0
	}
	_, _ = fmt.Fprint(stdout, doris.FormatStatements(stmts))
	return 0
}

func runSchemaDrift(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("schema drift", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var target, format, failOn, pluginPath string
	var ignoreExtra, ignoreMissing, ignoreColumns, ignoreComments, ignoreColOrder bool
	var ignoreBuckets, ignoreIdxNames, normDefaults, normIcebergCat bool
	var expectedURLs, actualURLs, includes, ignoreIdxTypes, ignoreProps, ignorePropPrefixes multiStringFlag

	fs.Var(&expectedURLs, "expected", "expected schema URL or path (repeatable)")
	fs.Var(&actualURLs, "actual", "actual schema URL or path (repeatable)")
	fs.StringVar(&target, "target", "", "target filter: all | doris | iceberg")
	fs.StringVar(&format, "format", "text", "output format: text | json")
	fs.StringVar(&failOn, "fail-on", "any", "minimum severity causing exit code 2: any | info | mutable | breaking")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.BoolVar(&ignoreExtra, "ignore-extra-tables", false, "ignore tables present in actual but absent from expected")
	fs.BoolVar(&ignoreMissing, "ignore-missing-tables", false, "ignore tables present in expected but absent from actual")
	fs.BoolVar(&ignoreColumns, "ignore-columns", false, "skip column-level comparison")
	fs.BoolVar(&ignoreComments, "ignore-comments", false, "ignore table, column, and index comments")
	fs.BoolVar(&ignoreColOrder, "ignore-column-order", false, "ignore shared column ordering differences")
	fs.BoolVar(&ignoreBuckets, "ignore-buckets", false, "ignore BUCKETS differences")
	fs.BoolVar(&ignoreIdxNames, "ignore-index-names", false, "match single-column indexes semantically regardless of name")
	fs.BoolVar(&normDefaults, "normalize-doris-defaults", false, "treat Doris 4.2 default property values as equivalent to omitted")
	fs.BoolVar(&normIcebergCat, "normalize-iceberg-catalog", false, "treat different Iceberg catalog names as equivalent when pairing")
	fs.Var(&ignoreIdxTypes, "ignore-index-type", "secondary index type to ignore (repeatable, e.g. NGRAM_BF)")
	fs.Var(&ignoreProps, "ignore-property", "table property key to ignore (repeatable)")
	fs.Var(&ignorePropPrefixes, "ignore-property-prefix", "table property prefix to ignore (repeatable)")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	boolFlags := map[string]bool{
		"--ignore-extra-tables":       true,
		"--ignore-missing-tables":     true,
		"--ignore-columns":            true,
		"--ignore-comments":           true,
		"--ignore-column-order":       true,
		"--ignore-buckets":            true,
		"--ignore-index-names":        true,
		"--normalize-doris-defaults":  true,
		"--normalize-iceberg-catalog": true,
	}
	if err := fs.Parse(reorderFlagsFirst(args, boolFlags)); err != nil {
		return 1
	}
	if len(expectedURLs) == 0 || len(actualURLs) == 0 {
		_, _ = fmt.Fprintln(stderr, "schema drift requires --expected and --actual")
		return 1
	}
	formatLower := strings.ToLower(strings.TrimSpace(format))
	if formatLower != "text" && formatLower != "json" {
		_, _ = fmt.Fprintf(stderr, "unsupported --format %q (expected text or json)\n", format)
		return 1
	}
	var minSeverity doris.DriftSeverity
	switch strings.ToLower(strings.TrimSpace(failOn)) {
	case "", "any", "info":
		minSeverity = doris.DriftInfo
	case "mutable":
		minSeverity = doris.DriftMutable
	case "breaking":
		minSeverity = doris.DriftBreaking
	default:
		_, _ = fmt.Fprintf(stderr, "unsupported --fail-on %q (expected any, info, mutable, or breaking)\n", failOn)
		return 1
	}

	targetFilter := external.TargetFilter(strings.ToLower(strings.TrimSpace(target)))
	loadOpts := external.LoadOptions{
		Target:        targetFilter,
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	}
	expectedSchema, err := external.LoadSchemas(ctx, expectedURLs, loadOpts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load --expected schema: %v\n", err)
		return 1
	}
	actualSchema, err := external.LoadSchemas(ctx, actualURLs, loadOpts)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load --actual schema: %v\n", err)
		return 1
	}

	report := doris.CompareSchemas(expectedSchema, actualSchema, doris.CompareOptions{
		Target:                  strings.ToLower(strings.TrimSpace(target)),
		IgnoreExtraTables:       ignoreExtra,
		IgnoreMissingTables:     ignoreMissing,
		IgnoreColumns:           ignoreColumns,
		IgnoreComments:          ignoreComments,
		IgnoreColumnOrder:       ignoreColOrder,
		IgnoreBuckets:           ignoreBuckets,
		IgnoreIndexNames:        ignoreIdxNames,
		IgnoreIndexTypes:        ignoreIdxTypes,
		IgnoreProperties:        ignoreProps,
		IgnorePropertyPrefixes:  ignorePropPrefixes,
		NormalizeDorisDefaults:  normDefaults,
		NormalizeIcebergCatalog: normIcebergCat,
	})

	if formatLower == "json" {
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "encode drift report: %v\n", err)
			return 1
		}
		_, _ = fmt.Fprintln(stdout, string(data))
	} else if !report.HasDrift() {
		_, _ = fmt.Fprintf(stdout, "schemas in sync (%d table(s) compared)\n", report.TablesCompared)
	} else {
		for _, f := range report.Findings {
			_, _ = fmt.Fprintln(stdout, f.String())
		}
		_, _ = fmt.Fprintf(stdout, "schema drift detected: %d finding(s) across %d table(s)\n", len(report.Findings), report.TablesCompared)
	}

	if report.HasSeverity(minSeverity) {
		return 2
	}
	return 0
}

func runSchemaParity(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("schema parity", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var pluginPath string
	var dorisURLs, icebergURLs, dirPaths, includes multiStringFlag
	fs.Var(&dorisURLs, "doris", "Doris schema URL or path (repeatable)")
	fs.Var(&icebergURLs, "iceberg", "Iceberg schema URL or path (repeatable)")
	fs.Var(&dirPaths, "dir", "directory containing *_doris.sql / *_iceberg.sql files (repeatable)")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	if err := fs.Parse(reorderFlagsFirst(args, nil)); err != nil {
		return 1
	}

	if len(dirPaths) > 0 && (len(dorisURLs) > 0 || len(icebergURLs) > 0) {
		_, _ = fmt.Fprintln(stderr, "schema parity: --dir cannot be combined with --doris or --iceberg")
		return 1
	}

	if len(dirPaths) > 0 {
		dorisURLs = append([]string(nil), dirPaths...)
		icebergURLs = append([]string(nil), dirPaths...)
	}

	if len(dorisURLs) == 0 || len(icebergURLs) == 0 {
		_, _ = fmt.Fprintln(stderr, "schema parity requires --dir or both --doris and --iceberg")
		return 1
	}

	dorisSchema, err := external.LoadSchemas(ctx, dorisURLs, external.LoadOptions{
		Target:        external.TargetDoris,
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load Doris schema: %v\n", err)
		return 1
	}

	icebergSchema, err := external.LoadSchemas(ctx, icebergURLs, external.LoadOptions{
		Target:        external.TargetIceberg,
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "load Iceberg schema: %v\n", err)
		return 1
	}

	mismatches := CheckSchemaParity(dorisSchema, icebergSchema)
	if len(mismatches) > 0 {
		for _, m := range mismatches {
			_, _ = fmt.Fprintf(stderr, "parity mismatch: %s\n", m)
		}
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "schema parity passed (%d table(s) verified)\n", len(dorisSchema.Tables))
	return 0
}

// CheckSchemaParity compares Apache Doris 4.x and Apache Iceberg v2 schemas for
// table, column, column order, semantic type, nullability, and partition column parity.
func CheckSchemaParity(dorisSchema, icebergSchema *doris.Schema) []string {
	var mismatches []string
	if dorisSchema == nil || icebergSchema == nil {
		return []string{"both Doris and Iceberg schemas are required"}
	}
	if len(dorisSchema.Tables) == 0 && len(icebergSchema.Tables) == 0 {
		return []string{"no tables found to verify parity"}
	}

	dorisTables := make(map[string]*doris.TableDef, len(dorisSchema.Tables))
	var dorisOrder []string
	for _, t := range dorisSchema.Tables {
		k := parityTableKey(t)
		dorisTables[k] = t
		dorisOrder = append(dorisOrder, k)
	}

	iceTables := make(map[string]*doris.TableDef, len(icebergSchema.Tables))
	var iceOrder []string
	for _, t := range icebergSchema.Tables {
		k := parityTableKey(t)
		iceTables[k] = t
		iceOrder = append(iceOrder, k)
	}

	for _, k := range dorisOrder {
		if _, ok := iceTables[k]; !ok {
			mismatches = append(mismatches, fmt.Sprintf("table %s present in Doris schema but missing in Iceberg schema", k))
		}
	}
	for _, k := range iceOrder {
		if _, ok := dorisTables[k]; !ok {
			mismatches = append(mismatches, fmt.Sprintf("table %s present in Iceberg schema but missing in Doris schema", k))
		}
	}

	for _, k := range dorisOrder {
		dt := dorisTables[k]
		it, ok := iceTables[k]
		if !ok {
			continue
		}
		if len(dt.Columns) != len(it.Columns) {
			mismatches = append(mismatches, fmt.Sprintf("table %s: Iceberg column count mismatch (doris=%d, iceberg=%d)", k, len(dt.Columns), len(it.Columns)))
		} else {
			for i := range dt.Columns {
				if dt.Columns[i].Name != it.Columns[i].Name {
					mismatches = append(mismatches, fmt.Sprintf("table %s: Iceberg column[%d] order/name mismatch (doris=%q, iceberg=%q)", k, i, dt.Columns[i].Name, it.Columns[i].Name))
				}
			}
		}
		for _, dc := range dt.Columns {
			ic, exists := it.ColumnByName(dc.Name)
			if !exists {
				mismatches = append(mismatches, fmt.Sprintf("table %s: column %q present in Doris but missing in Iceberg", k, dc.Name))
				continue
			}
			if !parityIcebergTypesCompatible(dc.Type, ic.Type) {
				mismatches = append(mismatches, fmt.Sprintf("table %s column %q: Iceberg type mismatch (doris=%s, iceberg=%s)", k, dc.Name, dc.Type, ic.Type))
			}
			if dc.Nullable != ic.Nullable {
				mismatches = append(mismatches, fmt.Sprintf("table %s column %q: nullability mismatch (doris nullable=%v, iceberg nullable=%v)", k, dc.Name, dc.Nullable, ic.Nullable))
			}
		}
		for _, ic := range it.Columns {
			if _, exists := dt.ColumnByName(ic.Name); !exists {
				mismatches = append(mismatches, fmt.Sprintf("table %s: column %q present in Iceberg but missing in Doris", k, ic.Name))
			}
		}
		if dt.Partition != nil && it.Partition == nil {
			mismatches = append(mismatches, fmt.Sprintf("table %s: Iceberg partition presence mismatch (doris partitioned=true, iceberg partitioned=false)", k))
		} else if dt.Partition == nil && it.Partition != nil && !isNonKeyIcebergPartition(dt, it.Partition) {
			mismatches = append(mismatches, fmt.Sprintf("table %s: Iceberg partition presence mismatch (doris partitioned=false, iceberg partitioned=true)", k))
		} else if dt.Partition != nil && it.Partition != nil {
			dorisCols, dorisUnresolved := partitionReferencedColumns(dt, dt.Partition)
			iceCols, iceUnresolved := partitionReferencedColumns(dt, it.Partition)
			if len(dorisUnresolved) > 0 || len(iceUnresolved) > 0 || len(dorisCols) == 0 || len(iceCols) == 0 {
				mismatches = append(mismatches, fmt.Sprintf("table %s: Iceberg partition columns unresolved (doris=%v unresolved=%v, iceberg=%v unresolved=%v)", k, dorisCols, dorisUnresolved, iceCols, iceUnresolved))
			} else if !stringSlicesEqual(dorisCols, iceCols) {
				mismatches = append(mismatches, fmt.Sprintf("table %s: Iceberg partition columns mismatch (doris=%v, iceberg=%v)", k, dorisCols, iceCols))
			}
		}
	}

	return mismatches
}

// isNonKeyIcebergPartition reports whether an unpartitioned Doris UNIQUE KEY table
// is paired with an Iceberg partition clause whose referenced columns are all
// non-key columns on the Doris table (which Doris DORIS002 forbids in PARTITION BY
// on UNIQUE KEY tables).
func isNonKeyIcebergPartition(dt *doris.TableDef, icePart *doris.PartitionClause) bool {
	if dt == nil || icePart == nil || dt.Key == nil || dt.Key.Kind != doris.KeyUnique {
		return false
	}
	partCols, unresolved := partitionReferencedColumns(dt, icePart)
	if len(partCols) == 0 || len(unresolved) > 0 {
		return false
	}
	keySet := make(map[string]bool, len(dt.Key.Columns))
	for _, kc := range dt.Key.Columns {
		keySet[strings.ToLower(kc)] = true
	}
	for _, pc := range partCols {
		if _, exists := dt.ColumnByName(pc); !exists {
			return false
		}
		if keySet[strings.ToLower(pc)] {
			return false
		}
	}
	return true
}

var partitionExprKeywords = map[string]bool{
	"NULL":     true,
	"TRUE":     true,
	"FALSE":    true,
	"AND":      true,
	"OR":       true,
	"NOT":      true,
	"IS":       true,
	"IN":       true,
	"AS":       true,
	"CASE":     true,
	"WHEN":     true,
	"THEN":     true,
	"ELSE":     true,
	"END":      true,
	"ASC":      true,
	"DESC":     true,
	"INTERVAL": true,
	"FROM":     true,
	"FOR":      true,
}

func buildLowerColMap(dt *doris.TableDef) map[string]string {
	m := make(map[string]string, len(dt.Columns))
	for _, c := range dt.Columns {
		m[strings.ToLower(c.Name)] = c.Name
	}
	return m
}

// partitionReferencedColumns returns the canonical column names referenced by icePart,
// resolving both explicit column lists and expression partitions (icePart.RawExpr)
// case-insensitively against dt, plus any unresolved identifier references.
func partitionReferencedColumns(dt *doris.TableDef, icePart *doris.PartitionClause) (cols []string, unresolved []string) {
	if icePart == nil {
		return nil, nil
	}
	if len(icePart.Columns) > 0 {
		if dt == nil {
			return icePart.Columns, nil
		}
		colByLower := buildLowerColMap(dt)
		seen := make(map[string]bool, len(icePart.Columns))
		seenUnres := make(map[string]bool)
		for _, raw := range icePart.Columns {
			lower := strings.ToLower(raw)
			if canon, ok := colByLower[lower]; ok {
				if !seen[canon] {
					seen[canon] = true
					cols = append(cols, canon)
				}
			} else if !seenUnres[lower] {
				seenUnres[lower] = true
				unresolved = append(unresolved, raw)
			}
		}
		return cols, unresolved
	}
	if strings.TrimSpace(icePart.RawExpr) == "" || dt == nil {
		return nil, nil
	}
	return extractExprColumnRefs(dt, icePart.RawExpr)
}

// extractExprColumnRefs extracts table column identifiers referenced in an Iceberg
// or Doris partition expression such as "day(event_date)", "bucket(16, patient_id)",
// or "date_trunc(event_month, 'month')", resolving identifiers case-insensitively
// and returning both resolved canonical column names and any unresolved identifiers.
func extractExprColumnRefs(dt *doris.TableDef, expr string) (cols []string, unresolved []string) {
	colByLower := buildLowerColMap(dt)
	seen := make(map[string]bool)
	seenUnres := make(map[string]bool)
	n := len(expr)
	for i := 0; i < n; {
		ch := expr[i]
		if ch == '\'' || ch == '"' {
			quote := ch
			i++
			for i < n && expr[i] != quote {
				if expr[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				i++
			}
			if i < n {
				i++
			}
			continue
		}
		if ch == '`' {
			i++
			start := i
			for i < n && expr[i] != '`' {
				i++
			}
			ident := expr[start:i]
			if i < n {
				i++
			}
			if ident != "" {
				lower := strings.ToLower(ident)
				if canon, ok := colByLower[lower]; ok {
					if !seen[canon] {
						seen[canon] = true
						cols = append(cols, canon)
					}
				} else if !seenUnres[lower] {
					seenUnres[lower] = true
					unresolved = append(unresolved, ident)
				}
			}
			continue
		}
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' {
			start := i
			i++
			for i < n {
				c := expr[i]
				if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
					i++
				} else {
					break
				}
			}
			ident := expr[start:i]
			j := i
			for j < n && (expr[j] == ' ' || expr[j] == '\t' || expr[j] == '\n' || expr[j] == '\r') {
				j++
			}
			// Skip function names immediately followed by '('
			if j < n && expr[j] == '(' {
				continue
			}
			upper := strings.ToUpper(ident)
			lower := strings.ToLower(ident)
			if canon, ok := colByLower[lower]; ok {
				if !seen[canon] {
					seen[canon] = true
					cols = append(cols, canon)
				}
			} else if !partitionExprKeywords[upper] && !seenUnres[lower] {
				seenUnres[lower] = true
				unresolved = append(unresolved, ident)
			}
			continue
		}
		i++
	}
	return cols, unresolved
}

func parityTableKey(t *doris.TableDef) string {
	if t == nil {
		return ""
	}
	if t.Database != "" {
		return t.Database + "." + t.Name
	}
	return t.Name
}

func parityCanonicalType(raw string) string {
	ct := doris.CanonicalSemanticType(raw)
	if strings.HasPrefix(ct, "ARRAY<") && strings.HasSuffix(ct, ">") {
		return "ARRAY<" + parityCanonicalType(ct[6:len(ct)-1]) + ">"
	}
	if strings.HasPrefix(ct, "DATETIMEV2(") && strings.HasSuffix(ct, ")") {
		return "DATETIMEV2"
	}
	return ct
}

func parityIcebergTypesCompatible(dorisType, icebergType string) bool {
	if doris.TypesSemanticallyEqual(dorisType, icebergType) {
		return true
	}
	dt := parityCanonicalType(dorisType)
	it := parityCanonicalType(icebergType)
	if dt == it {
		return true
	}
	if (dt == "JSON" || strings.HasPrefix(dt, "VARCHAR(")) && it == "STRING" {
		return true
	}
	if dt == "LARGEINT" && (it == "DECIMALV3(38, 0)" || it == "DECIMAL(38, 0)") {
		return true
	}
	if (dt == "TINYINT" || dt == "SMALLINT") && it == "INT" {
		return true
	}
	// NormalizeType maps TINYINT(1) -> BOOLEAN (Doris boolean convention), while Iceberg
	// widens TINYINT(1) to INT; accept either INT or BOOLEAN when raw Doris type is TINYINT(1).
	if isRawTinyInt1(dorisType) && (it == "INT" || it == "BOOLEAN") {
		return true
	}
	if strings.HasPrefix(dt, "ARRAY<") && strings.HasSuffix(dt, ">") &&
		strings.HasPrefix(it, "ARRAY<") && strings.HasSuffix(it, ">") {
		return parityIcebergTypesCompatible(dt[6:len(dt)-1], it[6:len(it)-1])
	}
	if strings.HasPrefix(dt, "MAP<") && strings.HasSuffix(dt, ">") &&
		strings.HasPrefix(it, "MAP<") && strings.HasSuffix(it, ">") {
		dParts := splitTopLevelTypeCSV(dt[4 : len(dt)-1])
		iParts := splitTopLevelTypeCSV(it[4 : len(it)-1])
		return len(dParts) == 2 && len(iParts) == 2 &&
			parityIcebergTypesCompatible(dParts[0], iParts[0]) &&
			parityIcebergTypesCompatible(dParts[1], iParts[1])
	}
	if strings.HasPrefix(dt, "STRUCT<") && strings.HasSuffix(dt, ">") &&
		strings.HasPrefix(it, "STRUCT<") && strings.HasSuffix(it, ">") {
		dFields := splitTopLevelTypeCSV(dt[7 : len(dt)-1])
		iFields := splitTopLevelTypeCSV(it[7 : len(it)-1])
		if len(dFields) != len(iFields) {
			return false
		}
		for i := range dFields {
			dName, dType, dOk := strings.Cut(dFields[i], ":")
			iName, iType, iOk := strings.Cut(iFields[i], ":")
			if !dOk || !iOk || strings.TrimSpace(dName) != strings.TrimSpace(iName) ||
				!parityIcebergTypesCompatible(strings.TrimSpace(dType), strings.TrimSpace(iType)) {
				return false
			}
		}
		return true
	}
	return false
}

func splitTopLevelTypeCSV(s string) []string {
	var parts []string
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '<', '(':
			depth++
		case '>', ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	if tail := strings.TrimSpace(s[start:]); tail != "" {
		parts = append(parts, tail)
	}
	return parts
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func runExternalSchema(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("external-schema", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var sqlDir, hclDir, protoPath, targetURL, target, format, pluginPath string
	var sqlFiles, hclFiles, includes multiStringFlag
	fs.StringVar(&sqlDir, "sql-dir", "", "directory containing *_doris.sql / *_iceberg.sql files")
	fs.Var(&sqlFiles, "sql-file", "path to SQL file (repeatable)")
	fs.StringVar(&hclDir, "hcl-dir", "", "directory containing *_doris.hcl / *_iceberg.hcl files")
	fs.Var(&hclFiles, "hcl-file", "path to HCL file (repeatable)")
	fs.StringVar(&protoPath, "proto", "", "path to .proto file or directory")
	fs.StringVar(&targetURL, "url", "", "schema URL (file:// or proto://)")
	fs.StringVar(&target, "target", "", "target filter: all | doris | iceberg")
	fs.StringVar(&format, "format", "sql", "output format: sql | hcl")
	fs.StringVar(&pluginPath, "plugin", "", "path to protoc-gen-proto2type binary")
	fs.Var(&includes, "include", "proto include directory (repeatable)")

	if err := fs.Parse(reorderFlagsFirst(args, nil)); err != nil {
		return 1
	}

	out, err := external.ExternalSchemaSQL(ctx, external.ExternalSchemaOptions{
		SQLDir:        sqlDir,
		SQLFiles:      sqlFiles,
		HCLDir:        hclDir,
		HCLFiles:      hclFiles,
		ProtoPath:     protoPath,
		URL:           targetURL,
		Target:        external.TargetFilter(strings.ToLower(target)),
		Format:        format,
		ProtoIncludes: includes,
		PluginPath:    pluginPath,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "external-schema failed: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprint(stdout, out)
	return 0
}

type multiStringFlag []string

func (m *multiStringFlag) String() string {
	return strings.Join(*m, ",")
}

func (m *multiStringFlag) Set(val string) error {
	*m = append(*m, val)
	return nil
}

func parseKeyValueFlags(pairs []string) (map[string]string, error) {
	out := make(map[string]string, len(pairs))
	for _, p := range pairs {
		eq := strings.IndexByte(p, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("expected KEY=VALUE, got %q", p)
		}
		k := strings.TrimSpace(p[:eq])
		v := strings.TrimSpace(p[eq+1:])
		out[k] = v
	}
	return out, nil
}

// reorderFlagsFirst places flag arguments before positional arguments so Go's
// flag.FlagSet parses flags regardless of whether positional args appear first.
func reorderFlagsFirst(args []string, boolFlags map[string]bool) []string {
	var flags []string
	var pos []string
	sawTerminator := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			sawTerminator = true
			break
		}
		if strings.HasPrefix(a, "-") {
			flags = append(flags, a)
			norm := "--" + strings.TrimLeft(a, "-")
			single := "-" + strings.TrimLeft(a, "-")
			isBool := boolFlags[a] || boolFlags[norm] || boolFlags[single]
			if !strings.Contains(a, "=") && !isBool && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
				flags = append(flags, args[i])
			}
		} else {
			pos = append(pos, a)
		}
	}
	if sawTerminator {
		flags = append(flags, "--")
	}
	return append(flags, pos...)
}

func isRawTinyInt1(raw string) bool {
	return strings.ReplaceAll(strings.ToUpper(strings.TrimSpace(raw)), " ", "") == "TINYINT(1)"
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `atlas-doris - Atlas-compatible schema migration driver, differ, linter, and executor for Apache Doris 4.x & Apache Iceberg v2

Usage:
  atlas-doris migrate diff [name] --dir file://... --to file://... [--to ...]
  atlas-doris migrate validate --dir file://...
  atlas-doris migrate hash --dir file://...
  atlas-doris migrate lint --dir file://... [--to file://... --to ...]
  atlas-doris migrate status --dir file://... --url doris://... [--chain-scope ...]
  atlas-doris migrate apply --dir file://... --url doris://... [--var K=V] [--dry-run] [--chain-scope ...] [--non-blocking]
  atlas-doris schema inspect --url file://... [--format sql|hcl]
  atlas-doris schema diff --from file://... [--from ...] --to file://... [--to ...]
  atlas-doris schema drift --expected file://... --actual file://... [--target doris|iceberg|all] [--format text|json]
  atlas-doris schema parity [--dir ... | --doris ... --iceberg ...]
  atlas-doris external-schema [--sql-dir ... | --sql-file ... | --hcl-dir ... | --hcl-file ... | --proto ...]
  atlas-doris version
`)
}
