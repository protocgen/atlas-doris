package migrate_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/protocgen/atlas-doris/pkg/migrate"
)

// A statement adding several indexes runs one Doris schema-change job. When that job fails,
// the error names the index Doris reports, not just the statement's first index.
func TestAsyncFailureOfAMultiIndexStatementNamesTheFailingIndex(t *testing.T) {
	ctx := context.Background()
	mfs := buildTestMigrationFS(t, map[string]string{
		"20261203000000_indexes.sql": strings.Join([]string{
			"CREATE TABLE IF NOT EXISTS internal.tenant_example.t (id VARCHAR(64) NOT NULL, a VARCHAR(64), b VARCHAR(64)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 4;",
			"ALTER TABLE internal.tenant_example.t ADD INDEX idx_a (a) USING INVERTED, ADD INDEX idx_b (b) USING INVERTED;",
		}, "\n"),
	})

	for _, tc := range []struct {
		name, reported, want string
	}{
		{"Doris names the failing index", "idx_b", "idx_b"},
		{"Doris names none", "", "idx_a,idx_b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &mockQuerier{showState: "CANCELLED", showIndexName: tc.reported, showBlankIndexName: tc.reported == "", showMsg: "index build cancelled"}
			exec := migrate.NewExecutorWithQuerier(q, "internal.tenant_example", migrate.WithNonBlocking(true))
			_, err := exec.Apply(ctx, migrate.ApplyOptions{FS: mfs})
			var failed *migrate.AsyncJobFailedError
			if !errors.As(err, &failed) {
				t.Fatalf("Apply error = %v, want *AsyncJobFailedError", err)
			}
			if failed.Index != tc.want || failed.State != "CANCELLED" {
				t.Fatalf("AsyncJobFailedError = %+v, want Index %q", failed, tc.want)
			}
		})
	}
}
