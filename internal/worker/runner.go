package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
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

	defaultAmcheckJobs    int32 = 2
	maxAmcheckStderrBytes int   = 256
	maxGeneralErrBytes    int   = 200
)

// Config is the verify-worker input contract passed via MINT_VERIFY_CONFIG.
type Config struct {
	Amcheck          AmcheckConfig           `json:"amcheck"`
	Assertions       []v1alpha1.SQLAssertion `json:"assertions,omitempty"`
	StatementTimeout string                  `json:"statementTimeout"`
}

// AmcheckConfig configures pg_amcheck execution.
type AmcheckConfig struct {
	Mode             v1alpha1.AmcheckMode `json:"mode"`
	Jobs             int32                `json:"jobs"`
	ExcludeDatabases []string             `json:"excludeDatabases,omitempty"`
}

// Result is the verify-worker output contract written to /dev/termination-log.
type Result struct {
	Passed           bool   `json:"passed"`
	AmcheckPassed    bool   `json:"amcheckPassed"`
	AssertionsPassed bool   `json:"assertionsPassed"`
	Message          string `json:"message"`
}

// ExecFunc executes an external command, returning captured stderr, exit code, and error.
type ExecFunc func(ctx context.Context, name string, args ...string) (stderr []byte, exitCode int, err error)

// AssertionFunc executes a single read-only SQL assertion against PostgreSQL.
type AssertionFunc func(ctx context.Context, assertion v1alpha1.SQLAssertion, statementTimeout time.Duration) error

// DefaultExec runs a command via os/exec, discarding stdout so raw row data is never captured.
func DefaultExec(ctx context.Context, name string, args ...string) ([]byte, int, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = io.Discard
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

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

// Runner orchestrates pg_amcheck and SQL assertions for a verification job.
type Runner struct {
	Config    Config
	Exec      ExecFunc
	Executor  AssertionFunc
	WaitReady func(ctx context.Context) error
}

// NewRunner constructs a Runner with default command, pgx, and readiness wait executors.
func NewRunner(cfg Config) *Runner {
	return &Runner{
		Config:    cfg,
		Exec:      DefaultExec,
		Executor:  ExecutePGXAssertion,
		WaitReady: DefaultWaitReady,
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
	pgCfg.Database = "postgres"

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

// Run executes configured SQL assertions and pg_amcheck, returning a sanitized Result.
func (r *Runner) Run(ctx context.Context) Result {
	res := Result{
		AmcheckPassed:    true,
		AssertionsPassed: true,
	}

	if r.WaitReady != nil {
		if err := r.WaitReady(ctx); err != nil {
			return Result{
				Passed:           false,
				AmcheckPassed:    false,
				AssertionsPassed: false,
				Message:          sanitizeConnectError(err),
			}
		}
	}

	var failures []string

	// 1. Run SQL assertions first for fast feedback on data integrity.
	if errMsgs := r.runAssertions(ctx); len(errMsgs) > 0 {
		res.AssertionsPassed = false
		failures = append(failures, errMsgs...)
	}

	// 2. Run pg_amcheck.
	if errMsg := r.runAmcheck(ctx); errMsg != "" {
		res.AmcheckPassed = false
		failures = append(failures, errMsg)
	}

	res.Passed = res.AmcheckPassed && res.AssertionsPassed
	if res.Passed {
		res.Message = "verification passed"
	} else {
		res.Message = strings.Join(failures, "; ")
	}
	return res
}

func (r *Runner) runAmcheck(ctx context.Context) string {
	mode := r.Config.Amcheck.Mode
	if mode == "" {
		mode = v1alpha1.AmcheckModeBtree
	}
	if mode == v1alpha1.AmcheckModeNone {
		return ""
	}
	if mode != v1alpha1.AmcheckModeBtree && mode != v1alpha1.AmcheckModeHeapAllIndexed {
		return fmt.Sprintf("invalid amcheck mode %q", sanitizeShortText(string(mode), 32))
	}

	args := buildAmcheckArgs(mode, r.Config.Amcheck.Jobs, r.Config.Amcheck.ExcludeDatabases)

	execFn := r.Exec
	if execFn == nil {
		execFn = DefaultExec
	}

	stderr, exitCode, err := execFn(ctx, "pg_amcheck", args...)
	if err != nil {
		return sanitizeAmcheckError(exitCode, stderr, err)
	}
	return ""
}

func buildAmcheckArgs(mode v1alpha1.AmcheckMode, jobs int32, excludeDatabases []string) []string {
	if jobs <= 0 {
		jobs = defaultAmcheckJobs
	}
	args := []string{
		"--install-missing",
		"--all",
		fmt.Sprintf("--jobs=%d", jobs),
	}
	if mode == v1alpha1.AmcheckModeHeapAllIndexed {
		args = append(args, "--heapallindexed")
	}
	for _, db := range excludeDatabases {
		if db == "" {
			continue
		}
		args = append(args, fmt.Sprintf("--exclude-database=%s", db))
	}
	return args
}

func (r *Runner) runAssertions(ctx context.Context) []string {
	if len(r.Config.Assertions) == 0 {
		return nil
	}

	timeout, err := validateStatementTimeout(r.Config.StatementTimeout)
	if err != nil {
		return []string{fmt.Sprintf("invalid statementTimeout: %s", sanitizeShortText(err.Error(), maxGeneralErrBytes))}
	}

	executor := r.Executor
	if executor == nil {
		executor = ExecutePGXAssertion
	}

	var failures []string
	for _, assertion := range r.Config.Assertions {
		if assertion.Name == "" || assertion.Database == "" || assertion.Query == "" {
			failures = append(failures, fmt.Sprintf("assertion %q failed: invalid assertion config", assertion.Name))
			continue
		}
		if err := executor(ctx, assertion, timeout); err != nil {
			failures = append(failures, sanitizeAssertionError(assertion.Name, err))
		}
	}
	return failures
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

// sanitizeAssertionError formats assertion failures without leaking PII, Postgres DETAIL, or column values.
// For *pgconn.PgError it records ONLY the assertion name and SQLSTATE code.
func sanitizeAssertionError(name string, err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return fmt.Sprintf("assertion %q failed: SQLSTATE %s", name, pgErr.Code)
	}
	return fmt.Sprintf("assertion %q failed: %s", name, sanitizeShortText(err.Error(), maxGeneralErrBytes))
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

func stripSensitiveLines(s string) string {
	lines := strings.Split(s, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		upper := strings.ToUpper(trimmed)
		if strings.HasPrefix(upper, "DETAIL:") ||
			strings.HasPrefix(upper, "CONTEXT:") ||
			strings.HasPrefix(upper, "HINT:") ||
			strings.HasPrefix(upper, "LINE ") {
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
	data, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	if len(data) <= maxBytes {
		return data, nil
	}

	// Binary search the longest UTF-8 prefix of res.Message that fits within maxBytes when JSON-encoded.
	orig := res.Message
	low, high := 0, len(orig)
	var best []byte

	for low <= high {
		mid := (low + high) / 2
		cut := mid
		for cut > 0 && !utf8.RuneStart(orig[cut]) {
			cut--
		}
		candidate := res
		if cut < len(orig) {
			candidate.Message = orig[:cut] + "..."
		} else {
			candidate.Message = orig[:cut]
		}
		encoded, err := json.Marshal(candidate)
		if err != nil {
			return nil, err
		}
		if len(encoded) <= maxBytes {
			best = encoded
			low = mid + 1
		} else {
			high = mid - 1
		}
	}

	if best == nil {
		res.Message = ""
		return json.Marshal(res)
	}
	return best, nil
}
