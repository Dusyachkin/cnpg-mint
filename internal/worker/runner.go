package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/rpo"
)

const (
	// EnvVerifyConfig is the environment variable carrying the JSON-encoded Config.
	EnvVerifyConfig = "MINT_VERIFY_CONFIG"

	// DefaultTerminationLogPath is the standard Kubernetes termination log path.
	DefaultTerminationLogPath = "/dev/termination-log"

	// MaxTerminationLogBytes is the hard upper bound on the serialized Result JSON.
	MaxTerminationLogBytes = 3500

	// DefaultStatementTimeout is used when Config.StatementTimeout is empty.
	DefaultStatementTimeout = 30 * time.Second

	defaultPostgresDB           = "postgres"
	defaultAmcheckJobs    int32 = 2
	maxAmcheckStderrBytes int   = 256
	maxGeneralErrBytes    int   = 200
	minBoundedMsgBudget   int   = 256
)

// Config is the verify-worker input contract passed via MINT_VERIFY_CONFIG.
type Config struct {
	Amcheck          AmcheckConfig              `json:"amcheck"`
	SchemaCheck      *v1alpha1.SchemaCheckSpec  `json:"schemaCheck,omitempty"`
	HealthChecks     *v1alpha1.HealthChecksSpec `json:"healthChecks,omitempty"`
	Assertions       []v1alpha1.SQLAssertion    `json:"assertions,omitempty"`
	StatementTimeout string                     `json:"statementTimeout"`
}

// AmcheckConfig configures pg_amcheck execution.
type AmcheckConfig struct {
	Mode             v1alpha1.AmcheckMode `json:"mode"`
	Jobs             int32                `json:"jobs"`
	ExcludeDatabases []string             `json:"excludeDatabases,omitempty"`
	IncludeSchemas   []string             `json:"includeSchemas,omitempty"`
	ExcludeSchemas   []string             `json:"excludeSchemas,omitempty"`
	IncludeTables    []string             `json:"includeTables,omitempty"`
	ExcludeTables    []string             `json:"excludeTables,omitempty"`
}

// Result is the verify-worker output contract written to /dev/termination-log.
type Result struct {
	Passed                    bool                       `json:"passed"`
	AmcheckPassed             bool                       `json:"amcheckPassed"`
	AssertionsPassed          bool                       `json:"assertionsPassed"`
	AmcheckDurationMillis     *int64                     `json:"amcheckDurationMillis,omitempty"`
	SchemaCheckPassed         *bool                      `json:"schemaCheckPassed,omitempty"`
	SchemaCheckDurationMillis *int64                     `json:"schemaCheckDurationMillis,omitempty"`
	HealthChecksPassed        *bool                      `json:"healthChecksPassed,omitempty"`
	HealthChecks              []v1alpha1.AssertionResult `json:"healthChecks,omitempty"`
	Assertions                []v1alpha1.AssertionResult `json:"assertions,omitempty"`
	BaseBackupTime            *time.Time                 `json:"baseBackupTime,omitempty"`
	Message                   string                     `json:"message"`
}

// ExecFunc executes an external command, returning captured stderr, exit code, and error.
type ExecFunc func(ctx context.Context, name string, args ...string) (stderr []byte, exitCode int, err error)

// AssertionFunc executes a single read-only SQL assertion against PostgreSQL.
type AssertionFunc func(ctx context.Context, assertion v1alpha1.SQLAssertion, statementTimeout time.Duration) error

// BackupLabelFunc reads the base backup timestamp from PostgreSQL's backup_label.old metadata.
type BackupLabelFunc func(ctx context.Context) (*time.Time, error)

// DefaultExec runs a command via os/exec, discarding stdout so raw row data is never captured
// and bounding captured stderr to maxAmcheckCaptureBytes.
func DefaultExec(ctx context.Context, name string, args ...string) ([]byte, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = io.Discard
	stderr := &limitedBuffer{limit: maxAmcheckCaptureBytes}
	cmd.Stderr = stderr

	err := cmd.Run()
	if err == nil {
		return stderr.Bytes(), 0, nil
	}

	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return stderr.Bytes(), exitErr.ExitCode(), err
	}
	return stderr.Bytes(), -1, err
}

// ExecutePGXAssertion connects to assertion.Database using PG* environment variables,
// opens a READ ONLY transaction, sets LOCAL statement_timeout, and enforces the
// fail-closed contract: exactly 1 row, 1 column, non-null bool == true.
func ExecutePGXAssertion(
	ctx context.Context,
	assertion v1alpha1.SQLAssertion,
	statementTimeout time.Duration,
) error {
	connCfg, err := pgx.ParseConfig("")
	if err != nil {
		return fmt.Errorf("parse postgres config: %w", err)
	}
	connCfg.Database = assertion.Database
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

	if statementTimeout < time.Millisecond {
		statementTimeout = DefaultStatementTimeout
	}
	timeoutSQL := fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", statementTimeout.Milliseconds())
	if _, err := tx.Exec(ctx, timeoutSQL); err != nil {
		return err
	}

	rows, err := tx.Query(ctx, assertion.Query)
	if err != nil {
		return err
	}

	return evaluateAssertionRows(rows)
}

// evaluateAssertionRows enforces the fail-closed contract:
// exactly 1 row, exactly 1 column, Go type bool, value true.
// It never includes raw column values in returned errors.
func evaluateAssertionRows(rows pgx.Rows) error {
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return errors.New("expected exactly 1 row, got 0")
	}

	if fds := rows.FieldDescriptions(); len(fds) > 0 && len(fds) != 1 {
		return fmt.Errorf("expected exactly 1 column, got %d", len(fds))
	}

	vals, err := rows.Values()
	if err != nil {
		return err
	}
	if len(vals) != 1 {
		return fmt.Errorf("expected exactly 1 column, got %d", len(vals))
	}

	val, ok := vals[0].(bool)
	if !ok {
		return errors.New("expected non-null boolean column")
	}
	if !val {
		return errors.New("assertion evaluated to false")
	}

	if rows.Next() {
		return errors.New("expected exactly 1 row, got multiple")
	}

	if err := rows.Err(); err != nil {
		return err
	}

	return nil
}

// ReadPGBackupLabelTime connects to the "postgres" database using PG* environment
// variables, opens a READ ONLY transaction with a 5s statement_timeout, and reads
// backup_label.old via pg_read_file(..., missing_ok => true) to extract the base
// backup timestamp. It never includes raw file contents in returned errors.
func ReadPGBackupLabelTime(ctx context.Context) (*time.Time, error) {
	connCfg, err := pgx.ParseConfig("")
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	connCfg.Database = defaultPostgresDB
	if connCfg.ConnectTimeout == 0 {
		connCfg.ConnectTimeout = 10 * time.Second
	}

	conn, err := pgx.ConnectConfig(ctx, connCfg)
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanupCtx)
	}()

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanupCtx)
	}()

	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '5000ms'"); err != nil {
		return nil, err
	}

	var raw *string
	if err := tx.QueryRow(ctx, "SELECT pg_read_file('backup_label.old', 0, 8192, true)").Scan(&raw); err != nil {
		return nil, err
	}
	if raw == nil || *raw == "" {
		return nil, nil
	}

	ts, ok := rpo.ParseBackupLabelTimestamp(*raw)
	if !ok {
		return nil, nil
	}
	utc := ts.UTC()
	return &utc, nil
}

// Runner orchestrates health presets, SQL assertions, optional schema checks,
// and pg_amcheck for a verification job.
type Runner struct {
	Config                     Config
	Exec                       ExecFunc
	AmcheckExec                ExecFunc
	Executor                   AssertionFunc
	WaitReady                  func(ctx context.Context) error
	BackupLabelReader          BackupLabelFunc
	ListDatabases              ListDatabasesFunc
	DataChecksumsChecker       DataChecksumsFunc
	InvalidIndexesChecker      InvalidIndexesFunc
	InstalledExtensionsChecker InstalledExtensionsFunc
	Logger                     *slog.Logger
}

// NewRunner constructs a Runner with default command, pgx, backup_label,
// health-check, structured stdout logging, and readiness wait executors.
func NewRunner(cfg Config) *Runner {
	return &Runner{
		Config:                     cfg,
		Exec:                       DefaultExec,
		AmcheckExec:                DefaultAmcheckExec,
		Executor:                   ExecutePGXAssertion,
		WaitReady:                  DefaultWaitReady,
		BackupLabelReader:          ReadPGBackupLabelTime,
		ListDatabases:              ListPGDatabases,
		DataChecksumsChecker:       QueryPGDataChecksums,
		InvalidIndexesChecker:      QueryPGInvalidIndexes,
		InstalledExtensionsChecker: QueryPGInstalledExtensions,
		Logger:                     NewStdoutLogger(os.Stdout),
	}
}

// DefaultWaitReady waits up to 45s for PostgreSQL to accept TLS connections on PGHOST:PGPORT,
// absorbing brief kube-proxy EndpointSlice propagation or CNPG post-promotion reload races.
func DefaultWaitReady(ctx context.Context) error {
	return waitReady(ctx, 45*time.Second, 2*time.Second, 5*time.Second, 1500*time.Millisecond)
}

func waitReady(
	ctx context.Context,
	totalTimeout, dialTimeout, connectTimeout, retryInterval time.Duration,
) error {
	host := os.Getenv("PGHOST")
	port := os.Getenv("PGPORT")
	if host == "" {
		return nil
	}
	if port == "" {
		port = "5432"
	}
	pgCfg, cfgErr := pgx.ParseConfig("")
	if cfgErr != nil {
		return fmt.Errorf("invalid postgres configuration: %w", cfgErr)
	}
	pgCfg.Database = defaultPostgresDB

	addr := net.JoinHostPort(host, port)
	deadline := time.Now().Add(totalTimeout)
	var lastErr error
	for {
		dialer := net.Dialer{Timeout: dialTimeout}
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
			attemptCtx, cancel := context.WithTimeout(ctx, connectTimeout)
			pgConn, pgErr := pgx.ConnectConfig(attemptCtx, pgCfg)
			if pgErr == nil {
				cancel()
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = pgConn.Close(cleanupCtx)
				cleanupCancel()
				return nil
			}
			cancel()
			lastErr = pgErr
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("postgres not ready at %s: %w", addr, lastErr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}

// Run executes configured health checks, SQL assertions, optional schema checks,
// and pg_amcheck, returning a sanitized Result.
func (r *Runner) Run(ctx context.Context) Result {
	res := Result{
		AmcheckPassed:    true,
		AssertionsPassed: true,
	}

	if r.WaitReady != nil {
		waitStart := time.Now()
		if err := r.WaitReady(ctx); err != nil {
			msg := sanitizeConnectError(err)
			r.logger().Error("PostgreSQL readiness check failed",
				"durationMs", max(int64(0), time.Since(waitStart).Milliseconds()),
				"reason", msg,
			)
			failRes := Result{
				Passed:           false,
				AmcheckPassed:    false,
				AssertionsPassed: false,
				Message:          msg,
			}
			if r.Config.HealthChecks.IsEnabled() {
				failRes.HealthChecksPassed = new(false)
			}
			if r.Config.SchemaCheck.IsEnabled() {
				failRes.SchemaCheckPassed = new(false)
			}
			return failRes
		}
		r.logger().Info("PostgreSQL connection ready",
			"durationMs", max(int64(0), time.Since(waitStart).Milliseconds()),
		)
	}

	if r.BackupLabelReader != nil {
		if ts, err := r.BackupLabelReader(ctx); err == nil && ts != nil && !ts.IsZero() {
			utc := ts.UTC()
			res.BaseBackupTime = &utc
			r.logger().Info("Read base backup timestamp from backup_label.old",
				"baseBackupTime", utc.Format(time.RFC3339),
			)
		}
	}

	defaultTimeout, timeoutErr := validateStatementTimeout(r.Config.StatementTimeout)
	var failures []string

	failures = append(failures, r.runSQLVerificationStages(ctx, &res, defaultTimeout, timeoutErr)...)

	// 4. Run pg_amcheck last since --install-missing may create the amcheck extension in quarantine.
	amcheckDur, errMsg := r.runAmcheck(ctx)
	res.AmcheckDurationMillis = amcheckDur
	if errMsg != "" {
		res.AmcheckPassed = false
		failures = append(failures, errMsg)
	}

	healthOK := res.HealthChecksPassed == nil || *res.HealthChecksPassed
	schemaOK := res.SchemaCheckPassed == nil || *res.SchemaCheckPassed
	res.Passed = res.AmcheckPassed && res.AssertionsPassed && healthOK && schemaOK
	if res.Passed {
		res.Message = "verification passed"
	} else {
		res.Message = strings.Join(failures, "; ")
	}

	r.logger().Info("Completed verification run",
		"passed", res.Passed,
		"amcheckPassed", res.AmcheckPassed,
		"assertionsPassed", res.AssertionsPassed,
		"healthChecks", boolPtrStatus(res.HealthChecksPassed),
		"schemaCheck", boolPtrStatus(res.SchemaCheckPassed),
	)
	return res
}

func (r *Runner) runSQLVerificationStages(
	ctx context.Context,
	res *Result,
	defaultTimeout time.Duration,
	timeoutErr error,
) []string {
	sqlStagesEnabled := r.Config.HealthChecks.IsEnabled() || len(r.Config.Assertions) > 0 || r.Config.SchemaCheck.IsEnabled()
	if timeoutErr != nil && sqlStagesEnabled {
		msg := fmt.Sprintf("invalid statementTimeout: %s", sanitizeShortText(timeoutErr.Error(), maxGeneralErrBytes))
		r.logger().Error("Rejected invalid statementTimeout", "reason", msg)
		if r.Config.HealthChecks.IsEnabled() {
			res.HealthChecksPassed = new(false)
		}
		if len(r.Config.Assertions) > 0 {
			res.AssertionsPassed = false
		}
		if r.Config.SchemaCheck.IsEnabled() {
			res.SchemaCheckPassed = new(false)
		}
		return []string{msg}
	}

	var failures []string
	// 1. Run built-in read-only DB health presets (before pg_amcheck --install-missing).
	failures = append(failures, r.executeConfiguredHealthChecks(ctx, res, defaultTimeout)...)

	// 2. Run read-only SQL assertions (before pg_amcheck --install-missing).
	assertionResults, errMsgs := r.runAssertions(ctx, defaultTimeout)
	res.Assertions = assertionResults
	if len(errMsgs) > 0 {
		res.AssertionsPassed = false
		failures = append(failures, errMsgs...)
	}

	// 3. Run optional pg_dump --schema-only catalog verification.
	failures = append(failures, r.executeConfiguredSchemaCheck(ctx, res, defaultTimeout)...)
	return failures
}

func boolPtrStatus(v *bool) string {
	if v == nil {
		return "skipped"
	}
	if *v {
		return "passed"
	}
	return "failed"
}

func (r *Runner) executeConfiguredHealthChecks(
	ctx context.Context,
	res *Result,
	defaultTimeout time.Duration,
) []string {
	if !r.Config.HealthChecks.IsEnabled() {
		return nil
	}
	hcPassed, hcResults, hcErrs := r.runHealthChecks(ctx, defaultTimeout)
	res.HealthChecksPassed = hcPassed
	res.HealthChecks = hcResults
	return hcErrs
}

func (r *Runner) executeConfiguredSchemaCheck(
	ctx context.Context,
	res *Result,
	defaultTimeout time.Duration,
) []string {
	if !r.Config.SchemaCheck.IsEnabled() {
		return nil
	}
	scPassed, scDur, scErr := r.runSchemaCheck(ctx, defaultTimeout)
	res.SchemaCheckPassed = scPassed
	res.SchemaCheckDurationMillis = scDur
	if scErr != "" {
		return []string{scErr}
	}
	return nil
}

func (r *Runner) runAssertions(ctx context.Context, defaultTimeout time.Duration) ([]v1alpha1.AssertionResult, []string) {
	if len(r.Config.Assertions) == 0 {
		return nil, nil
	}

	executor := r.Executor
	if executor == nil {
		executor = ExecutePGXAssertion
	}

	results := make([]v1alpha1.AssertionResult, 0, len(r.Config.Assertions))
	var failures []string
	for _, assertion := range r.Config.Assertions {
		if assertion.Name == "" || assertion.Database == "" || assertion.Query == "" {
			results = append(results, v1alpha1.AssertionResult{
				Name:           assertion.Name,
				Database:       assertion.Database,
				Passed:         false,
				DurationMillis: 0,
				Message:        "invalid assertion config",
			})
			failures = append(failures, fmt.Sprintf("assertion %q failed: invalid assertion config", assertion.Name))
			r.logger().Error("Assertion failed",
				"assertion", assertion.Name,
				"database", assertion.Database,
				"reason", "invalid assertion config",
			)
			continue
		}

		timeout, tErr := resolveAssertionTimeout(assertion, defaultTimeout)
		if tErr != nil {
			reason := fmt.Sprintf("invalid statementTimeout: %s", sanitizeShortText(tErr.Error(), maxGeneralErrBytes))
			results = append(results, v1alpha1.AssertionResult{
				Name:           assertion.Name,
				Database:       assertion.Database,
				Passed:         false,
				DurationMillis: 0,
				Message:        reason,
			})
			failures = append(failures, fmt.Sprintf("assertion %q failed: %s", assertion.Name, reason))
			r.logger().Error("Assertion failed",
				"assertion", assertion.Name,
				"database", assertion.Database,
				"reason", reason,
			)
			continue
		}

		start := time.Now()
		execErr := executor(ctx, assertion, timeout)
		dur := max(int64(0), time.Since(start).Milliseconds())
		if execErr != nil {
			reason := sanitizeAssertionReason(execErr)
			results = append(results, v1alpha1.AssertionResult{
				Name:           assertion.Name,
				Database:       assertion.Database,
				Passed:         false,
				DurationMillis: dur,
				Message:        reason,
			})
			failures = append(failures, sanitizeAssertionError(assertion.Name, execErr))
			r.logger().Error("Assertion failed",
				"assertion", assertion.Name,
				"database", assertion.Database,
				"durationMs", dur,
				"reason", reason,
			)
			continue
		}
		results = append(results, v1alpha1.AssertionResult{
			Name:           assertion.Name,
			Database:       assertion.Database,
			Passed:         true,
			DurationMillis: dur,
		})
		r.logger().Info("Assertion passed",
			"assertion", assertion.Name,
			"database", assertion.Database,
			"durationMs", dur,
		)
	}
	return results, failures
}

func resolveAssertionTimeout(assertion v1alpha1.SQLAssertion, fallback time.Duration) (time.Duration, error) {
	if assertion.StatementTimeout == nil {
		return fallback, nil
	}
	d := assertion.StatementTimeout.Duration
	if d <= 0 || d.Milliseconds() < 1 {
		return 0, errors.New("must be >= 1ms")
	}
	if d > 24*time.Hour {
		return 0, errors.New("must be <= 24h")
	}
	return d, nil
}

func validateStatementTimeout(raw string) (time.Duration, error) {
	if strings.TrimSpace(raw) == "" {
		return DefaultStatementTimeout, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, errors.New("must be a valid Go duration")
	}
	if d <= 0 || d.Milliseconds() < 1 {
		return 0, errors.New("must be >= 1ms")
	}
	if d > 24*time.Hour {
		return 0, errors.New("must be <= 24h")
	}
	return d, nil
}

// sanitizeConnectError formats WaitReady errors without leaking Postgres Message or Detail.
func sanitizeConnectError(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return fmt.Sprintf("postgres readiness failed (SQLSTATE %s)", pgErr.Code)
	}
	return sanitizeShortText(err.Error(), maxGeneralErrBytes)
}

// sanitizeAssertionReason formats an assertion error reason without leaking PII, Postgres DETAIL, or column values.
// For *pgconn.PgError it records ONLY the SQLSTATE code.
func sanitizeAssertionReason(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return "SQLSTATE " + pgErr.Code
	}
	return sanitizeShortText(err.Error(), maxGeneralErrBytes)
}

// sanitizeAssertionError formats assertion failures without leaking PII, Postgres DETAIL, or column values.
// For *pgconn.PgError it records ONLY the assertion name and SQLSTATE code.
func sanitizeAssertionError(name string, err error) string {
	return fmt.Sprintf("assertion %q failed: %s", name, sanitizeAssertionReason(err))
}

// sanitizeAmcheckError formats pg_amcheck errors with exit code and a short, PII-stripped stderr excerpt.
func sanitizeAmcheckError(exitCode int, stderr []byte, err error) string {
	cleaned := stripSensitiveLines(string(stderr))
	cleaned = sanitizeShortText(cleaned, maxAmcheckStderrBytes)

	if exitCode >= 0 {
		if cleaned != "" {
			return fmt.Sprintf("pg_amcheck failed (exit code %d): %s", exitCode, cleaned)
		}
		return fmt.Sprintf("pg_amcheck failed (exit code %d)", exitCode)
	}

	if cleaned != "" {
		return fmt.Sprintf("pg_amcheck failed: %s", cleaned)
	}
	return fmt.Sprintf("pg_amcheck failed: %s", sanitizeShortText(err.Error(), maxAmcheckStderrBytes))
}

var sensitiveLinePrefixRe = regexp.MustCompile(`^([A-Z0-9_.-]+:\s+)?(DETAIL|CONTEXT|HINT):`)

func stripSensitiveLines(s string) string {
	lines := strings.Split(s, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		upper := strings.ToUpper(trimmed)
		if sensitiveLinePrefixRe.MatchString(upper) || strings.HasPrefix(upper, "LINE ") {
			continue
		}
		kept = append(kept, trimmed)
	}
	return strings.Join(kept, " | ")
}

func sanitizeShortText(s string, maxBytes int) string {
	var b strings.Builder
	prevSpace := false
	for _, r := range s {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteByte(' ')
				prevSpace = true
			}
			continue
		}
		b.WriteRune(r)
		prevSpace = false
	}
	out := strings.TrimSpace(b.String())
	if len(out) <= maxBytes {
		return out
	}
	return naming.TruncateUTF8(out, maxBytes)
}

// WriteTerminationResult serializes res as JSON and writes it to path,
// guaranteeing the output is at most MaxTerminationLogBytes (3500 bytes).
func WriteTerminationResult(path string, res Result) error {
	data, err := marshalBoundedResult(res, MaxTerminationLogBytes)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func marshalBoundedResult(res Result, maxBytes int) ([]byte, error) {
	// Step A & B: try full Result first, then binary-search truncate res.Message.
	if encoded, ok, err := fitMessage(res, res.Message, maxBytes); err != nil || ok {
		return encoded, err
	}

	// Step C: pack failed HealthChecks and failed Assertions first so passed items
	// in one slice never crowd out failed items in the other or wipe res.Message.
	candidate := packBoundedChecks(res, maxBytes)
	if len(candidate.HealthChecks) > 0 || len(candidate.Assertions) > 0 {
		if encoded, ok, err := fitMessage(candidate, res.Message, maxBytes); err != nil || ok {
			return encoded, err
		}
		candidate.Message = ""
		if encoded, err := json.Marshal(candidate); err == nil && len(encoded) <= maxBytes {
			return encoded, nil
		}
	}

	// Final fallback: drop per-check slices and binary-search top-level Message.
	fallback := res
	fallback.Assertions = nil
	fallback.HealthChecks = nil
	if encoded, ok, err := fitMessage(fallback, res.Message, maxBytes); err != nil || ok {
		return encoded, err
	}

	fallback.Message = ""
	return json.Marshal(fallback)
}

func packBoundedChecks(res Result, maxBytes int) Result {
	hcPrio, hcNumFailed := prioritizeFailedAssertions(res.HealthChecks)
	asPrio, asNumFailed := prioritizeFailedAssertions(res.Assertions)
	hcFailed, hcPassed := hcPrio[:hcNumFailed], hcPrio[hcNumFailed:]
	asFailed, asPassed := asPrio[:asNumFailed], asPrio[asNumFailed:]

	minMsg := boundedMessageSeed(res.Message, minBoundedMsgBudget)
	setHC := func(r *Result, items []v1alpha1.AssertionResult) { r.HealthChecks = items }
	setAs := func(r *Result, items []v1alpha1.AssertionResult) { r.Assertions = items }

	candidate := res
	candidate.HealthChecks = nil
	candidate.Assertions = nil

	// Phase 1: fit all failed items from both slices together with minMsg.
	bothFailed := candidate
	bothFailed.HealthChecks = hcFailed
	bothFailed.Assertions = asFailed
	bothFailed.Message = minMsg
	if encoded, err := json.Marshal(bothFailed); err == nil && len(encoded) <= maxBytes {
		candidate.HealthChecks = hcFailed
		candidate.Assertions = asFailed
		// Phase 2: greedily append passed items only while space remains alongside minMsg.
		if len(hcPassed) > 0 {
			combinedHC := slices.Concat(candidate.HealthChecks, hcPassed)
			if k := maxFittingChecks(candidate, combinedHC, setHC, minMsg, maxBytes); k > len(candidate.HealthChecks) {
				candidate.HealthChecks = combinedHC[:k]
			}
		}
		if len(asPassed) > 0 {
			combinedAs := slices.Concat(candidate.Assertions, asPassed)
			if k := maxFittingChecks(candidate, combinedAs, setAs, minMsg, maxBytes); k > len(candidate.Assertions) {
				candidate.Assertions = combinedAs[:k]
			}
		}
		return candidate
	}

	// Phase 1b: failed items exceed maxBytes; split budget fairly when both slices have failures.
	baseForSplit := candidate
	baseForSplit.Message = minMsg
	baseEncoded, _ := json.Marshal(baseForSplit)
	hcBudget := maxBytes
	if len(hcFailed) > 0 && len(asFailed) > 0 {
		remaining := max(0, maxBytes-len(baseEncoded))
		hcBudget = len(baseEncoded) + remaining/2
	}
	if len(hcFailed) > 0 {
		candidate.HealthChecks = selectBoundedChecks(candidate, hcFailed, setHC, hcBudget)
	}
	if len(asFailed) > 0 {
		candidate.Assertions = selectBoundedChecks(candidate, asFailed, setAs, maxBytes)
	}
	return candidate
}

// selectBoundedChecks prioritizes failed items ahead of passed items,
// strips per-item messages on excess failures if needed, and shrinks the slice to fit maxBytes.
func selectBoundedChecks(
	res Result,
	items []v1alpha1.AssertionResult,
	setter func(*Result, []v1alpha1.AssertionResult),
	maxBytes int,
) []v1alpha1.AssertionResult {
	if len(items) == 0 {
		return nil
	}
	prioritized, numFailed := prioritizeFailedAssertions(items)
	minMsg := boundedMessageSeed(res.Message, minBoundedMsgBudget)
	k := maxFittingChecks(res, prioritized, setter, minMsg, maxBytes)
	kept := prioritized[:k]

	if numFailed > 0 && k < numFailed {
		if kNoMsg := maxFittingChecks(res, prioritized[:numFailed], setter, "", maxBytes); kNoMsg > k {
			k = kNoMsg
			kept = prioritized[:k]
		}
	}
	if numFailed > 0 && k < numFailed {
		compact := slices.Clone(prioritized[:numFailed])
		for i := max(1, k/2); i < len(compact); i++ {
			compact[i].Message = ""
		}
		if kCompact := maxFittingChecks(res, compact, setter, "", maxBytes); kCompact > k {
			kept = compact[:kCompact]
		}
	}
	if len(kept) == 0 {
		if kAny := maxFittingChecks(res, prioritized, setter, "", maxBytes); kAny > 0 {
			kept = prioritized[:kAny]
		}
	}
	return kept
}

func prioritizeFailedAssertions(assertions []v1alpha1.AssertionResult) ([]v1alpha1.AssertionResult, int) {
	prioritized := make([]v1alpha1.AssertionResult, 0, len(assertions))
	numFailed := 0
	for _, a := range assertions {
		if !a.Passed {
			prioritized = append(prioritized, a)
			numFailed++
		}
	}
	for _, a := range assertions {
		if a.Passed {
			prioritized = append(prioritized, a)
		}
	}
	return prioritized, numFailed
}

func fitMessage(candidate Result, origMsg string, maxBytes int) ([]byte, bool, error) {
	candidate.Message = origMsg
	full, err := json.Marshal(candidate)
	if err != nil {
		return nil, false, err
	}
	if len(full) <= maxBytes {
		return full, true, nil
	}
	if origMsg == "" {
		return nil, false, nil
	}

	candidate.Message = "..."
	minTrunc, err := json.Marshal(candidate)
	if err != nil {
		return nil, false, err
	}
	if len(minTrunc) > maxBytes {
		return nil, false, nil
	}

	low, high := 0, len(origMsg)-1
	best := minTrunc
	for low <= high {
		mid := low + (high-low)/2
		cut := mid
		for cut > 0 && !utf8.RuneStart(origMsg[cut]) {
			cut--
		}
		candidate.Message = origMsg[:cut] + "..."
		encoded, err := json.Marshal(candidate)
		if err != nil {
			return nil, false, err
		}
		if len(encoded) <= maxBytes {
			best = encoded
			low = mid + 1
		} else {
			high = cut - 1
		}
	}
	return best, true, nil
}

func maxFittingChecks(
	base Result,
	items []v1alpha1.AssertionResult,
	setter func(*Result, []v1alpha1.AssertionResult),
	msgSeed string,
	maxBytes int,
) int {
	low, high := 1, len(items)
	best := 0
	for low <= high {
		mid := low + (high-low)/2
		candidate := base
		setter(&candidate, items[:mid])
		candidate.Message = msgSeed
		encoded, err := json.Marshal(candidate)
		if err != nil {
			return best
		}
		if len(encoded) <= maxBytes {
			best = mid
			low = mid + 1
		} else {
			high = mid - 1
		}
	}
	return best
}

func boundedMessageSeed(msg string, budget int) string {
	if len(msg) <= budget {
		return msg
	}
	if budget <= 3 {
		return naming.TruncateUTF8(msg, budget)
	}
	return naming.TruncateUTF8(msg, budget-3) + "..."
}
