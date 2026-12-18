package worker

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const (
	healthCheckNameDataChecksums      = "data-checksums"
	healthCheckNameInvalidIndexes     = "invalid-indexes"
	healthCheckNameExpectedExtensions = "expected-extensions"

	maxReportedInvalidIndexes    = 5
	maxReportedMissingExtensions = 8
	maxInvalidIndexQueryLimit    = 50
)

// ListDatabasesFunc returns connectable non-template database names in the cluster.
type ListDatabasesFunc func(ctx context.Context, timeout time.Duration) ([]string, error)

// DataChecksumsFunc queries the cluster's data_checksums setting (expected "on").
type DataChecksumsFunc func(ctx context.Context, timeout time.Duration) (string, error)

// InvalidIndexesFunc returns schema-qualified invalid index names in a single database.
type InvalidIndexesFunc func(ctx context.Context, database string, timeout time.Duration) ([]string, error)

// InstalledExtensionsFunc returns installed extension names (pg_extension.extname) in a database.
type InstalledExtensionsFunc func(ctx context.Context, database string, timeout time.Duration) ([]string, error)

// ListPGDatabases queries pg_database for connectable non-template databases inside a READ ONLY transaction.
func ListPGDatabases(ctx context.Context, timeout time.Duration) ([]string, error) {
	var dbs []string
	err := withReadOnlyTx(ctx, defaultPostgresDB, timeout, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			"SELECT datname FROM pg_database WHERE datistemplate = false AND datallowconn = true ORDER BY datname")
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			dbs = append(dbs, name)
		}
		return rows.Err()
	})
	return dbs, err
}

// QueryPGDataChecksums reads SHOW data_checksums inside a READ ONLY transaction.
func QueryPGDataChecksums(ctx context.Context, timeout time.Duration) (string, error) {
	var val string
	err := withReadOnlyTx(ctx, defaultPostgresDB, timeout, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "SHOW data_checksums").Scan(&val)
	})
	return val, err
}

// QueryPGInvalidIndexes returns up to maxInvalidIndexQueryLimit+1 schema-qualified invalid
// user-schema index names (pg_index.indisvalid = false) in database so callers can detect
// when results were capped.
func QueryPGInvalidIndexes(ctx context.Context, database string, timeout time.Duration) ([]string, error) {
	var invalid []string
	err := withReadOnlyTx(ctx, database, timeout, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT n.nspname || '.' || c.relname
			FROM pg_index i
			JOIN pg_class c ON c.oid = i.indexrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE NOT i.indisvalid
			  AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
			  AND n.nspname !~ '^pg_(toast_)?temp_'
			ORDER BY n.nspname, c.relname
			LIMIT $1`, maxInvalidIndexQueryLimit+1)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var idx string
			if err := rows.Scan(&idx); err != nil {
				return err
			}
			invalid = append(invalid, idx)
		}
		return rows.Err()
	})
	return invalid, err
}

// QueryPGInstalledExtensions returns installed pg_extension names in database.
func QueryPGInstalledExtensions(ctx context.Context, database string, timeout time.Duration) ([]string, error) {
	var exts []string
	err := withReadOnlyTx(ctx, database, timeout, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, "SELECT extname FROM pg_extension ORDER BY extname")
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var ext string
			if err := rows.Scan(&ext); err != nil {
				return err
			}
			exts = append(exts, ext)
		}
		return rows.Err()
	})
	return exts, err
}

func withReadOnlyTx(ctx context.Context, database string, timeout time.Duration, fn func(pgx.Tx) error) error {
	connCfg, err := pgx.ParseConfig("")
	if err != nil {
		return fmt.Errorf("parse postgres config: %w", err)
	}
	connCfg.Database = database
	if connCfg.ConnectTimeout == 0 {
		connCfg.ConnectTimeout = 10 * time.Second
	}

	conn, err := pgx.ConnectConfig(ctx, connCfg)
	if err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanupCtx)
	}()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanupCtx)
	}()

	if timeout < time.Millisecond {
		timeout = DefaultStatementTimeout
	}
	timeoutSQL := fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", timeout.Milliseconds())
	if _, err := tx.Exec(ctx, timeoutSQL); err != nil {
		return err
	}

	return fn(tx)
}

func (r *Runner) runHealthChecks(ctx context.Context, defaultTimeout time.Duration) (*bool, []v1alpha1.AssertionResult, []string) {
	cfg := r.Config.HealthChecks
	if cfg == nil || !cfg.IsEnabled() {
		return nil, nil, nil
	}

	var results []v1alpha1.AssertionResult
	var failures []string

	if cfg.DataChecksums {
		res, failMsg := r.runDataChecksumsCheck(ctx, defaultTimeout)
		results = append(results, res)
		if failMsg != "" {
			failures = append(failures, failMsg)
		}
	}

	if cfg.InvalidIndexes {
		res, failMsg := r.runInvalidIndexesCheck(ctx, cfg.ExcludeDatabases, defaultTimeout)
		results = append(results, res)
		if failMsg != "" {
			failures = append(failures, failMsg)
		}
	}

	for _, extSpec := range cfg.ExpectedExtensions {
		res, failMsg := r.runExpectedExtensionsCheck(ctx, extSpec, defaultTimeout)
		results = append(results, res)
		if failMsg != "" {
			failures = append(failures, failMsg)
		}
	}

	passed := len(failures) == 0
	return &passed, results, failures
}

func (r *Runner) runDataChecksumsCheck(ctx context.Context, timeout time.Duration) (v1alpha1.AssertionResult, string) {
	fn := r.DataChecksumsChecker
	if fn == nil {
		fn = QueryPGDataChecksums
	}

	start := time.Now()
	val, err := fn(ctx, timeout)
	dur := max(int64(0), time.Since(start).Milliseconds())

	if err != nil {
		reason := sanitizeAssertionReason(err)
		r.logger().Error("Health check failed",
			"check", healthCheckNameDataChecksums,
			"database", defaultPostgresDB,
			"durationMs", dur,
			"reason", reason,
		)
		return v1alpha1.AssertionResult{
			Name:           healthCheckNameDataChecksums,
			Database:       defaultPostgresDB,
			Passed:         false,
			DurationMillis: dur,
			Message:        reason,
		}, fmt.Sprintf("health check %q failed: %s", healthCheckNameDataChecksums, reason)
	}

	normalized := strings.ToLower(strings.TrimSpace(val))
	if normalized != "on" {
		reason := fmt.Sprintf("data_checksums is %q, expected \"on\"", sanitizeShortText(val, 32))
		r.logger().Error("Health check failed",
			"check", healthCheckNameDataChecksums,
			"database", defaultPostgresDB,
			"durationMs", dur,
			"reason", reason,
		)
		return v1alpha1.AssertionResult{
			Name:           healthCheckNameDataChecksums,
			Database:       defaultPostgresDB,
			Passed:         false,
			DurationMillis: dur,
			Message:        reason,
		}, fmt.Sprintf("health check %q failed: %s", healthCheckNameDataChecksums, reason)
	}

	r.logger().Info("Health check passed",
		"check", healthCheckNameDataChecksums,
		"database", defaultPostgresDB,
		"durationMs", dur,
	)
	return v1alpha1.AssertionResult{
		Name:           healthCheckNameDataChecksums,
		Database:       defaultPostgresDB,
		Passed:         true,
		DurationMillis: dur,
	}, ""
}

func (r *Runner) runInvalidIndexesCheck(
	ctx context.Context,
	excludeDatabases []string,
	timeout time.Duration,
) (v1alpha1.AssertionResult, string) {
	listFn := r.ListDatabases
	if listFn == nil {
		listFn = ListPGDatabases
	}
	queryFn := r.InvalidIndexesChecker
	if queryFn == nil {
		queryFn = QueryPGInvalidIndexes
	}

	start := time.Now()
	dbs, err := listFn(ctx, timeout)
	if err != nil {
		dur := max(int64(0), time.Since(start).Milliseconds())
		reason := fmt.Sprintf("list databases failed: %s", sanitizeAssertionReason(err))
		r.logger().Error("Health check failed",
			"check", healthCheckNameInvalidIndexes,
			"database", "*",
			"durationMs", dur,
			"reason", reason,
		)
		return v1alpha1.AssertionResult{
			Name:           healthCheckNameInvalidIndexes,
			Database:       "*",
			Passed:         false,
			DurationMillis: dur,
			Message:        reason,
		}, fmt.Sprintf("health check %q failed: %s", healthCheckNameInvalidIndexes, reason)
	}

	targetDBs := filterExcludedDatabases(dbs, excludeDatabases)
	var found []string
	var queryErrors []string
	capped := false
	for _, db := range targetDBs {
		if ctx.Err() != nil {
			queryErrors = append(queryErrors, sanitizeShortText(ctx.Err().Error(), maxGeneralErrBytes))
			break
		}
		idxs, qErr := queryFn(ctx, db, timeout)
		if qErr != nil {
			queryErrors = append(queryErrors, fmt.Sprintf("%s: %s", sanitizeShortText(db, 64), sanitizeAssertionReason(qErr)))
			continue
		}
		if len(idxs) > maxInvalidIndexQueryLimit {
			capped = true
			idxs = idxs[:maxInvalidIndexQueryLimit]
		}
		for _, idx := range idxs {
			found = append(found, fmt.Sprintf("%s.%s", sanitizeShortText(db, 64), sanitizeShortText(idx, 96)))
		}
	}

	dur := max(int64(0), time.Since(start).Milliseconds())
	if len(queryErrors) > 0 || len(found) > 0 {
		var parts []string
		if len(found) > 0 {
			shown := found
			extra := ""
			if len(shown) > maxReportedInvalidIndexes {
				extra = fmt.Sprintf(" (+%d more)", len(shown)-maxReportedInvalidIndexes)
				shown = shown[:maxReportedInvalidIndexes]
			}
			countLabel := fmt.Sprintf("%d", len(found))
			if capped {
				countLabel += "+"
			}
			parts = append(parts, fmt.Sprintf("found %s invalid index(es): %s%s", countLabel, strings.Join(shown, ", "), extra))
		}
		if len(queryErrors) > 0 {
			parts = append(parts, fmt.Sprintf("query errors: %s", strings.Join(queryErrors, ", ")))
		}
		reason := sanitizeShortText(strings.Join(parts, "; "), maxGeneralErrBytes)
		r.logger().Error("Health check failed",
			"check", healthCheckNameInvalidIndexes,
			"database", "*",
			"databasesChecked", len(targetDBs),
			"invalidIndexes", len(found),
			"durationMs", dur,
			"reason", reason,
		)
		return v1alpha1.AssertionResult{
			Name:           healthCheckNameInvalidIndexes,
			Database:       "*",
			Passed:         false,
			DurationMillis: dur,
			Message:        reason,
		}, fmt.Sprintf("health check %q failed: %s", healthCheckNameInvalidIndexes, reason)
	}

	r.logger().Info("Health check passed",
		"check", healthCheckNameInvalidIndexes,
		"database", "*",
		"databasesChecked", len(targetDBs),
		"durationMs", dur,
	)
	return v1alpha1.AssertionResult{
		Name:           healthCheckNameInvalidIndexes,
		Database:       "*",
		Passed:         true,
		DurationMillis: dur,
	}, ""
}

func (r *Runner) runExpectedExtensionsCheck(
	ctx context.Context,
	spec v1alpha1.ExpectedExtensionSpec,
	timeout time.Duration,
) (v1alpha1.AssertionResult, string) {
	checkName := fmt.Sprintf("%s:%s", healthCheckNameExpectedExtensions, sanitizeShortText(spec.Database, 40))
	expectedNames := make([]string, 0, len(spec.Names))
	seenExpected := make(map[string]struct{}, len(spec.Names))
	for _, rawName := range spec.Names {
		trimmed := strings.TrimSpace(rawName)
		if trimmed == "" {
			continue
		}
		if _, dup := seenExpected[trimmed]; !dup {
			seenExpected[trimmed] = struct{}{}
			expectedNames = append(expectedNames, trimmed)
		}
	}
	if strings.TrimSpace(spec.Database) == "" || len(expectedNames) == 0 {
		reason := "invalid expectedExtensions config"
		return v1alpha1.AssertionResult{
			Name:     checkName,
			Database: spec.Database,
			Passed:   false,
			Message:  reason,
		}, fmt.Sprintf("health check %q failed: %s", checkName, reason)
	}

	fn := r.InstalledExtensionsChecker
	if fn == nil {
		fn = QueryPGInstalledExtensions
	}

	start := time.Now()
	installed, err := fn(ctx, spec.Database, timeout)
	dur := max(int64(0), time.Since(start).Milliseconds())

	if err != nil {
		reason := sanitizeAssertionReason(err)
		r.logger().Error("Health check failed",
			"check", checkName,
			"database", spec.Database,
			"durationMs", dur,
			"reason", reason,
		)
		return v1alpha1.AssertionResult{
			Name:           checkName,
			Database:       spec.Database,
			Passed:         false,
			DurationMillis: dur,
			Message:        reason,
		}, fmt.Sprintf("health check %q failed: %s", checkName, reason)
	}

	installedSet := make(map[string]struct{}, len(installed))
	for _, name := range installed {
		installedSet[name] = struct{}{}
	}

	missing := make([]string, 0)
	for _, want := range expectedNames {
		if _, ok := installedSet[want]; !ok {
			missing = append(missing, sanitizeShortText(want, 64))
		}
	}
	slices.Sort(missing)

	if len(missing) > 0 {
		shown := missing
		extra := ""
		if len(shown) > maxReportedMissingExtensions {
			extra = fmt.Sprintf(" (+%d more)", len(shown)-maxReportedMissingExtensions)
			shown = shown[:maxReportedMissingExtensions]
		}
		reason := sanitizeShortText(fmt.Sprintf("missing extensions: %s%s", strings.Join(shown, ", "), extra), maxGeneralErrBytes)
		r.logger().Error("Health check failed",
			"check", checkName,
			"database", spec.Database,
			"durationMs", dur,
			"reason", reason,
		)
		return v1alpha1.AssertionResult{
			Name:           checkName,
			Database:       spec.Database,
			Passed:         false,
			DurationMillis: dur,
			Message:        reason,
		}, fmt.Sprintf("health check %q failed: %s", checkName, reason)
	}

	r.logger().Info("Health check passed",
		"check", checkName,
		"database", spec.Database,
		"expectedCount", len(spec.Names),
		"durationMs", dur,
	)
	return v1alpha1.AssertionResult{
		Name:           checkName,
		Database:       spec.Database,
		Passed:         true,
		DurationMillis: dur,
	}, ""
}

func filterExcludedDatabases(dbs, excluded []string) []string {
	if len(excluded) == 0 {
		return slices.Clone(dbs)
	}
	exclSet := make(map[string]struct{}, len(excluded))
	for _, db := range excluded {
		if db != "" {
			exclSet[db] = struct{}{}
		}
	}
	out := make([]string, 0, len(dbs))
	for _, db := range dbs {
		if _, skip := exclSet[db]; !skip {
			out = append(out, db)
		}
	}
	return out
}
