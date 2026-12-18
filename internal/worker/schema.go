package worker

import (
	"context"
	"fmt"
	"strings"
	"time"
)

func (r *Runner) runSchemaCheck(ctx context.Context, listTimeout time.Duration) (*bool, *int64, string) {
	cfg := r.Config.SchemaCheck
	if cfg == nil || !cfg.Enabled {
		return nil, nil, ""
	}

	listFn := r.ListDatabases
	if listFn == nil {
		listFn = ListPGDatabases
	}
	execFn := r.Exec
	if execFn == nil {
		execFn = DefaultExec
	}

	start := time.Now()
	dbs, err := listFn(ctx, listTimeout)
	if err != nil {
		dur := max(int64(0), time.Since(start).Milliseconds())
		msg := fmt.Sprintf("schema check failed: list databases: %s", sanitizeAssertionReason(err))
		r.logger().Error("Schema check failed while listing databases",
			"durationMs", dur,
			"reason", msg,
		)
		passed := false
		return &passed, &dur, msg
	}

	targetDBs := filterExcludedDatabases(dbs, cfg.ExcludeDatabases)
	r.logger().Info("Starting pg_dump schema-only verification", "databases", len(targetDBs))

	var failures []string
	for _, db := range targetDBs {
		if ctx.Err() != nil {
			failures = append(failures, fmt.Sprintf("pg_dump --schema-only aborted: %s", sanitizeShortText(ctx.Err().Error(), maxGeneralErrBytes)))
			break
		}
		if hasControlChar(db) {
			failures = append(failures, "pg_dump skipped database with invalid characters")
			continue
		}
		args := []string{
			"--schema-only",
			"--no-owner",
			"--no-privileges",
			fmt.Sprintf("--dbname=dbname='%s'", escapeLibpqConninfoValue(db)),
		}
		stderr, exitCode, execErr := execFn(ctx, "pg_dump", args...)
		if execErr != nil {
			failures = append(failures, sanitizeSchemaCheckError(db, exitCode, stderr, execErr))
		}
	}

	dur := max(int64(0), time.Since(start).Milliseconds())
	if len(failures) > 0 {
		msg := strings.Join(failures, "; ")
		r.logger().Error("Completed pg_dump schema-only verification with errors",
			"databases", len(targetDBs),
			"failedDatabases", len(failures),
			"durationMs", dur,
		)
		passed := false
		return &passed, &dur, msg
	}

	r.logger().Info("Completed pg_dump schema-only verification",
		"databases", len(targetDBs),
		"durationMs", dur,
		"passed", true,
	)
	passed := true
	return &passed, &dur, ""
}

func sanitizeSchemaCheckError(database string, exitCode int, stderr []byte, err error) string {
	dbLabel := sanitizeShortText(database, 64)
	cleaned := stripSensitiveLines(string(stderr))
	cleaned = sanitizeShortText(cleaned, maxAmcheckStderrBytes)

	if exitCode >= 0 {
		if cleaned != "" {
			return fmt.Sprintf("pg_dump --schema-only failed for database %q (exit code %d): %s", dbLabel, exitCode, cleaned)
		}
		return fmt.Sprintf("pg_dump --schema-only failed for database %q (exit code %d)", dbLabel, exitCode)
	}
	if cleaned != "" {
		return fmt.Sprintf("pg_dump --schema-only failed for database %q: %s", dbLabel, cleaned)
	}
	return fmt.Sprintf("pg_dump --schema-only failed for database %q: %s", dbLabel, sanitizeShortText(err.Error(), maxAmcheckStderrBytes))
}

// escapeLibpqConninfoValue escapes backslashes and single quotes for inclusion
// inside a single-quoted libpq conninfo value (e.g. dbname='...').
func escapeLibpqConninfoValue(val string) string {
	var b strings.Builder
	b.Grow(len(val))
	for _, r := range val {
		if r == '\\' || r == '\'' {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
