package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

type fakeRows struct {
	pgx.Rows
	rows      [][]any
	fds       []pgconn.FieldDescription
	idx       int
	err       error
	valuesErr error
	closed    bool
}

func (r *fakeRows) Close()                                       { r.closed = true }
func (r *fakeRows) Err() error                                   { return r.err }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return r.fds }
func (r *fakeRows) Next() bool {
	if r.idx < len(r.rows) {
		r.idx++
		return true
	}
	return false
}
func (r *fakeRows) Scan(dest ...any) error { return errors.New("not implemented") }
func (r *fakeRows) Values() ([]any, error) {
	if r.valuesErr != nil {
		return nil, r.valuesErr
	}
	return r.rows[r.idx-1], nil
}
func (r *fakeRows) RawValues() [][]byte { return nil }
func (r *fakeRows) Conn() *pgx.Conn     { return nil }

func TestRunner_AmcheckArgsAndModes(t *testing.T) {
	tests := []struct {
		name         string
		amcheck      AmcheckConfig
		expectCalled bool
		expectArgs   []string
	}{
		{
			name:         "mode none skips pg_amcheck",
			amcheck:      AmcheckConfig{Mode: v1alpha1.AmcheckModeNone, Jobs: 4},
			expectCalled: false,
		},
		{
			name:         "mode btree with defaults",
			amcheck:      AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree},
			expectCalled: true,
			expectArgs:   []string{amcheckInstallFlag, amcheckAllFlag, "--jobs=2"},
		},
		{
			name: "mode heapallindexed with excludes",
			amcheck: AmcheckConfig{
				Mode:             v1alpha1.AmcheckModeHeapAllIndexed,
				Jobs:             4,
				ExcludeDatabases: []string{"template0", "scratch"},
			},
			expectCalled: true,
			expectArgs: []string{
				amcheckInstallFlag,
				amcheckAllFlag,
				"--jobs=4",
				"--heapallindexed",
				"--exclude-database=template0",
				"--exclude-database=scratch",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			var gotName string
			var gotArgs []string

			r := &Runner{
				Config: Config{
					Amcheck: tc.amcheck,
				},
				Exec: func(ctx context.Context, name string, args ...string) ([]byte, int, error) {
					called = true
					gotName = name
					gotArgs = args
					return nil, 0, nil
				},
			}

			res := r.Run(context.Background())
			if !res.Passed || !res.AmcheckPassed || !res.AssertionsPassed {
				t.Fatalf("expected passed result, got %+v", res)
			}
			if called != tc.expectCalled {
				t.Fatalf("expected called=%v, got %v", tc.expectCalled, called)
			}
			if tc.expectCalled {
				if gotName != "pg_amcheck" {
					t.Fatalf("expected command pg_amcheck, got %q", gotName)
				}
				if !reflect.DeepEqual(gotArgs, tc.expectArgs) {
					t.Fatalf("args mismatch:\ngot:  %v\nwant: %v", gotArgs, tc.expectArgs)
				}
			}
		})
	}
}

func TestRunner_AmcheckFailureSanitization(t *testing.T) {
	rawStderr := "pg_amcheck: error: index corruption detected\nDETAIL: Key (ssn)=(123-45-6789) is corrupted\nHINT: REINDEX TABLE users\n"

	r := &Runner{
		Config: Config{
			Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree, Jobs: 2},
		},
		Exec: func(ctx context.Context, name string, args ...string) ([]byte, int, error) {
			return []byte(rawStderr), 2, errors.New("exit status 2")
		},
	}

	res := r.Run(context.Background())
	if res.Passed || res.AmcheckPassed {
		t.Fatalf("expected amcheck failure, got %+v", res)
	}
	if !res.AssertionsPassed {
		t.Fatalf("expected assertionsPassed=true when no assertions configured, got %+v", res)
	}
	if !strings.Contains(res.Message, "exit code 2") {
		t.Fatalf("expected exit code in message, got %q", res.Message)
	}
	if strings.Contains(res.Message, "123-45-6789") || strings.Contains(res.Message, "DETAIL") {
		t.Fatalf("sensitive DETAIL leaked into message: %q", res.Message)
	}
}

func TestRunner_AssertionPgErrorSanitization(t *testing.T) {
	r := &Runner{
		Config: Config{
			Amcheck:          AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
			StatementTimeout: "15s",
			Assertions: []v1alpha1.SQLAssertion{
				{
					Name:     "users_not_empty",
					Database: testAppDB,
					Query:    "SELECT count(*) > 0 FROM users",
				},
			},
		},
		Executor: func(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error {
			if timeout != 15*time.Second {
				t.Fatalf("expected timeout 15s, got %v", timeout)
			}
			return &pgconn.PgError{
				Code:    "42P01",
				Message: `relation "secret_pii_table" does not exist`,
				Detail:  "Key (email)=(alice@example.com) already exists",
			}
		},
	}

	res := r.Run(context.Background())
	if res.Passed || res.AssertionsPassed {
		t.Fatalf("expected assertion failure, got %+v", res)
	}
	if !res.AmcheckPassed {
		t.Fatalf("expected amcheckPassed=true, got %+v", res)
	}
	want := `assertion "users_not_empty" failed: SQLSTATE 42P01`
	if res.Message != want {
		t.Fatalf("expected exact sanitized message %q, got %q", want, res.Message)
	}
	if strings.Contains(res.Message, "alice@example.com") || strings.Contains(res.Message, "secret_pii_table") {
		t.Fatalf("PII or raw message leaked: %q", res.Message)
	}
}

func TestEvaluateAssertionRows_FailClosed(t *testing.T) {
	tests := []struct {
		name    string
		rows    *fakeRows
		wantErr bool
	}{
		{
			name: "1 row 1 col bool true passes",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: [][]any{{true}},
			},
			wantErr: false,
		},
		{
			name: "1 row 1 col bool false fails",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: [][]any{{false}},
			},
			wantErr: true,
		},
		{
			name: "0 rows fails",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: nil,
			},
			wantErr: true,
		},
		{
			name: "2 rows fails",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: [][]any{{true}, {true}},
			},
			wantErr: true,
		},
		{
			name: "2 columns fails",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "a"}, {Name: "b"}},
				rows: [][]any{{true, true}},
			},
			wantErr: true,
		},
		{
			name: "NULL value fails",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: [][]any{{nil}},
			},
			wantErr: true,
		},
		{
			name: "non-bool int fails without leaking value",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: [][]any{{int64(987654321)}},
			},
			wantErr: true,
		},
		{
			name: "non-bool string fails without leaking value",
			rows: &fakeRows{
				fds:  []pgconn.FieldDescription{{Name: "ok"}},
				rows: [][]any{{"secret-pii-value"}},
			},
			wantErr: true,
		},
		{
			name: "rows.Err propagates PgError",
			rows: &fakeRows{
				fds: []pgconn.FieldDescription{{Name: "ok"}},
				err: &pgconn.PgError{Code: "57014", Detail: "sensitive"},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := evaluateAssertionRows(tc.rows)
			if !tc.rows.closed {
				t.Fatalf("expected rows.Close() to be called")
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("wantErr=%v, got err=%v", tc.wantErr, err)
			}
			if err != nil {
				if strings.Contains(err.Error(), "987654321") || strings.Contains(err.Error(), "secret-pii-value") {
					t.Fatalf("column value leaked in error: %v", err)
				}
			}
		})
	}
}

func TestWriteTerminationResult_SizeBound(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "termination-log")

	// Build a message well over 3500 bytes including multi-byte UTF-8 and JSON-escaped quotes.
	hugeMsg := strings.Repeat(`"проверка"-ошибка-`, 500)
	res := Result{
		Passed:           false,
		AmcheckPassed:    false,
		AssertionsPassed: true,
		Message:          hugeMsg,
	}

	if err := WriteTerminationResult(path, res); err != nil {
		t.Fatalf("WriteTerminationResult failed: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read termination log: %v", err)
	}
	if len(raw) > MaxTerminationLogBytes {
		t.Fatalf("expected <= %d bytes, got %d bytes", MaxTerminationLogBytes, len(raw))
	}

	var decoded Result
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("written termination log is not valid JSON: %v", err)
	}
	if decoded.Passed != res.Passed || decoded.AmcheckPassed != res.AmcheckPassed || decoded.AssertionsPassed != res.AssertionsPassed {
		t.Fatalf("boolean fields corrupted: got %+v", decoded)
	}
	if !strings.HasSuffix(decoded.Message, "...") {
		t.Fatalf("expected truncated message to end with '...', got %q", decoded.Message[len(decoded.Message)-10:])
	}
}

func TestRunner_ExecutesAssertionsBeforeAmcheck(t *testing.T) {
	var order []string
	r := &Runner{
		Config: Config{
			Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree, Jobs: 2},
			Assertions: []v1alpha1.SQLAssertion{
				{
					Name:     "users_not_empty",
					Database: testAppDB,
					Query:    "SELECT count(*) > 0 FROM users",
				},
			},
		},
		Executor: func(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error {
			order = append(order, "assertion")
			return errors.New("assertion failed")
		},
		Exec: func(ctx context.Context, name string, args ...string) ([]byte, int, error) {
			order = append(order, "amcheck")
			return []byte("corruption detected"), 2, errors.New("exit status 2")
		},
	}

	res := r.Run(context.Background())
	if !reflect.DeepEqual(order, []string{"assertion", "amcheck"}) {
		t.Fatalf("execution order = %v, want [assertion amcheck]", order)
	}
	if res.Passed {
		t.Fatalf("expected Passed=false, got %+v", res)
	}
	if res.AssertionsPassed {
		t.Fatalf("expected AssertionsPassed=false, got %+v", res)
	}
	if res.AmcheckPassed {
		t.Fatalf("expected AmcheckPassed=false, got %+v", res)
	}
}

func TestDefaultWaitReady_InvalidConfigFailsClosed(t *testing.T) {
	t.Setenv("PGHOST", "127.0.0.1")
	t.Setenv("PGSSLMODE", "invalid-ssl-mode")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	err := DefaultWaitReady(ctx)
	if err == nil {
		t.Fatal("expected error for invalid PGSSLMODE, got nil")
	}
	if !strings.Contains(err.Error(), "invalid postgres configuration") {
		t.Fatalf("expected invalid postgres configuration error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("expected immediate failure, took %v", elapsed)
	}
}

func TestWaitReady_BlackholeTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	var mu sync.Mutex
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})

	host, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	t.Setenv("PGHOST", host)
	t.Setenv("PGPORT", port)
	t.Setenv("PGUSER", "postgres")
	t.Setenv("PGSSLMODE", "disable")
	t.Setenv("PGSSLROOTCERT", "")
	t.Setenv("PGSSLCERT", "")
	t.Setenv("PGSSLKEY", "")

	start := time.Now()
	err = waitReady(
		context.Background(),
		250*time.Millisecond,
		100*time.Millisecond,
		100*time.Millisecond,
		30*time.Millisecond,
	)
	if err == nil {
		t.Fatal("expected timeout error against blackhole listener, got nil")
	}
	if !strings.Contains(err.Error(), "postgres not ready at") {
		t.Fatalf("unexpected error message: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("waitReady hung too long: %v", elapsed)
	}
}

func TestRunner_WaitReadyPgErrorSanitization(t *testing.T) {
	r := &Runner{
		Config: Config{
			Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
		},
		WaitReady: func(ctx context.Context) error {
			return &pgconn.PgError{
				Code:    "28P01",
				Message: "password authentication failed for user secret_alice",
				Detail:  "secret_token=xyz",
			}
		},
	}

	res := r.Run(context.Background())
	if res.Passed || res.AmcheckPassed || res.AssertionsPassed {
		t.Fatalf("expected all pass flags false, got %+v", res)
	}
	want := "postgres readiness failed (SQLSTATE 28P01)"
	if res.Message != want {
		t.Fatalf("res.Message = %q, want %q", res.Message, want)
	}
	if strings.Contains(res.Message, "secret_alice") || strings.Contains(res.Message, "secret_token") {
		t.Fatalf("sensitive PgError fields leaked into message: %q", res.Message)
	}
}

func TestNewRunner_SetsDefaults(t *testing.T) {
	r := NewRunner(Config{Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree}})
	if r.Exec == nil || r.AmcheckExec == nil || r.Executor == nil || r.WaitReady == nil ||
		r.BackupLabelReader == nil || r.ListDatabases == nil || r.DataChecksumsChecker == nil ||
		r.InvalidIndexesChecker == nil || r.InstalledExtensionsChecker == nil || r.Logger == nil {
		t.Fatalf("expected all default callbacks populated on NewRunner, got %+v", r)
	}
}

func TestRunner_PerAssertionResults(t *testing.T) {
	const (
		testAppDB          = "app"
		testDB1            = "db1"
		assertA1           = "a1"
		missingTableAssert = "missing_table"
		rowContractAssert  = "row_contract"
		selectTrueQuery    = "SELECT true"
	)

	tests := []struct {
		name              string
		statementTimeout  string
		assertions        []v1alpha1.SQLAssertion
		errsByName        map[string]error
		wantPassed        bool
		wantAssertionsNil bool
		wantResults       []v1alpha1.AssertionResult
		wantMsgContains   []string
		forbidSubstrings  []string
	}{
		{
			name:             "mixed passed and failed assertions with SQLSTATE and contract sanitization",
			statementTimeout: "10s",
			assertions: []v1alpha1.SQLAssertion{
				{Name: "orders_exist", Database: testAppDB, Query: "SELECT count(*) > 0 FROM orders"},
				{Name: missingTableAssert, Database: testBillingDB, Query: "SELECT true FROM secret_cards"},
				{Name: rowContractAssert, Database: "analytics", Query: "SELECT false"},
			},
			errsByName: map[string]error{
				missingTableAssert: &pgconn.PgError{
					Code:    "42P01",
					Message: `relation "secret_cards" does not exist`,
					Detail:  "Key (card)=(4111-2222-3333-4444)",
				},
				rowContractAssert: errors.New("assertion evaluated to false\n\tcontrol-chars"),
			},
			wantPassed: false,
			wantResults: []v1alpha1.AssertionResult{
				{Name: "orders_exist", Database: testAppDB, Passed: true},
				{Name: missingTableAssert, Database: testBillingDB, Passed: false, Message: testSQLState42P01},
				{Name: rowContractAssert, Database: "analytics", Passed: false, Message: "assertion evaluated to false control-chars"},
			},
			wantMsgContains: []string{
				`assertion "missing_table" failed: SQLSTATE 42P01`,
				`assertion "row_contract" failed: assertion evaluated to false control-chars`,
			},
			forbidSubstrings: []string{"secret_cards", "4111-2222-3333-4444"},
		},
		{
			name:             "all assertions pass",
			statementTimeout: "5s",
			assertions: []v1alpha1.SQLAssertion{
				{Name: assertA1, Database: testDB1, Query: selectTrueQuery},
				{Name: "a2", Database: "db2", Query: selectTrueQuery},
			},
			wantPassed: true,
			wantResults: []v1alpha1.AssertionResult{
				{Name: assertA1, Database: testDB1, Passed: true},
				{Name: "a2", Database: "db2", Passed: true},
			},
			wantMsgContains: []string{"verification passed"},
		},
		{
			name:              "invalid statementTimeout returns nil assertion results",
			statementTimeout:  "not-a-duration",
			assertions:        []v1alpha1.SQLAssertion{{Name: assertA1, Database: testDB1, Query: selectTrueQuery}},
			wantPassed:        false,
			wantAssertionsNil: true,
			wantMsgContains:   []string{"invalid statementTimeout:"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Runner{
				Config: Config{
					Amcheck:          AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
					StatementTimeout: tc.statementTimeout,
					Assertions:       tc.assertions,
				},
				Executor: func(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error {
					time.Sleep(time.Millisecond)
					return tc.errsByName[assertion.Name]
				},
			}

			res := r.Run(context.Background())
			if res.Passed != tc.wantPassed || res.AssertionsPassed != tc.wantPassed {
				t.Fatalf("passed=%v assertionsPassed=%v, want %v (res=%+v)", res.Passed, res.AssertionsPassed, tc.wantPassed, res)
			}
			if tc.wantAssertionsNil {
				if res.Assertions != nil {
					t.Fatalf("expected nil Assertions, got %+v", res.Assertions)
				}
			} else {
				if len(res.Assertions) != len(tc.wantResults) {
					t.Fatalf("len(res.Assertions)=%d, want %d: %+v", len(res.Assertions), len(tc.wantResults), res.Assertions)
				}
				for i, want := range tc.wantResults {
					got := res.Assertions[i]
					if got.Name != want.Name || got.Database != want.Database || got.Passed != want.Passed || got.Message != want.Message {
						t.Fatalf("Assertions[%d] = %+v, want %+v", i, got, want)
					}
					if got.DurationMillis < 0 {
						t.Fatalf("Assertions[%d].DurationMillis = %d, must be >= 0", i, got.DurationMillis)
					}
					for _, forbidden := range tc.forbidSubstrings {
						if strings.Contains(got.Message, forbidden) {
							t.Fatalf("Assertions[%d].Message leaked %q: %q", i, forbidden, got.Message)
						}
					}
				}
			}

			for _, substr := range tc.wantMsgContains {
				if !strings.Contains(res.Message, substr) {
					t.Fatalf("res.Message = %q, missing %q", res.Message, substr)
				}
			}
			for _, forbidden := range tc.forbidSubstrings {
				if strings.Contains(res.Message, forbidden) {
					t.Fatalf("res.Message leaked %q: %q", forbidden, res.Message)
				}
			}
		})
	}
}

func TestRunner_AmcheckDurationMillis(t *testing.T) {
	tests := []struct {
		name        string
		mode        v1alpha1.AmcheckMode
		execErr     error
		wantNonNil  bool
		wantAmcheck bool
	}{
		{
			name:        "mode none leaves AmcheckDurationMillis nil",
			mode:        v1alpha1.AmcheckModeNone,
			wantNonNil:  false,
			wantAmcheck: true,
		},
		{
			name:        "mode btree populates AmcheckDurationMillis on success",
			mode:        v1alpha1.AmcheckModeBtree,
			wantNonNil:  true,
			wantAmcheck: true,
		},
		{
			name:        "mode heapallindexed populates AmcheckDurationMillis on success",
			mode:        v1alpha1.AmcheckModeHeapAllIndexed,
			wantNonNil:  true,
			wantAmcheck: true,
		},
		{
			name:        "mode btree populates AmcheckDurationMillis on failure",
			mode:        v1alpha1.AmcheckModeBtree,
			execErr:     errors.New("exit status 2"),
			wantNonNil:  true,
			wantAmcheck: false,
		},
		{
			name:        "invalid mode leaves AmcheckDurationMillis nil",
			mode:        v1alpha1.AmcheckMode("bogus"),
			wantNonNil:  false,
			wantAmcheck: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Runner{
				Config: Config{
					Amcheck: AmcheckConfig{Mode: tc.mode},
				},
				Exec: func(ctx context.Context, name string, args ...string) ([]byte, int, error) {
					time.Sleep(time.Millisecond)
					if tc.execErr != nil {
						return []byte("corruption"), 2, tc.execErr
					}
					return nil, 0, nil
				},
			}

			res := r.Run(context.Background())
			if res.AmcheckPassed != tc.wantAmcheck {
				t.Fatalf("AmcheckPassed = %v, want %v", res.AmcheckPassed, tc.wantAmcheck)
			}
			if tc.wantNonNil {
				if res.AmcheckDurationMillis == nil {
					t.Fatalf("expected non-nil AmcheckDurationMillis for mode %q", tc.mode)
				}
				if *res.AmcheckDurationMillis < 0 {
					t.Fatalf("AmcheckDurationMillis = %d, want >= 0", *res.AmcheckDurationMillis)
				}
			} else if res.AmcheckDurationMillis != nil {
				t.Fatalf("expected nil AmcheckDurationMillis for mode %q, got %d", tc.mode, *res.AmcheckDurationMillis)
			}
		})
	}
}

func TestRunner_BackupLabelReaderBestEffort(t *testing.T) {
	nonUTCZone := time.FixedZone("UTC-7", -7*3600)
	sampleLocal := time.Date(2026, 12, 16, 19, 0, 4, 0, nonUTCZone)
	wantUTC := time.Date(2026, 12, 17, 2, 0, 4, 0, time.UTC)
	zeroTime := time.Time{}

	tests := []struct {
		name       string
		reader     BackupLabelFunc
		wantTime   *time.Time
		wantPassed bool
	}{
		{
			name: "populates BaseBackupTime normalized to UTC when reader succeeds",
			reader: func(ctx context.Context) (*time.Time, error) {
				ts := sampleLocal
				return &ts, nil
			},
			wantTime:   &wantUTC,
			wantPassed: true,
		},
		{
			name: "ignores BackupLabelReader error without failing verification",
			reader: func(ctx context.Context) (*time.Time, error) {
				return nil, &pgconn.PgError{Code: "42501", Message: "permission denied for function pg_read_file"}
			},
			wantTime:   nil,
			wantPassed: true,
		},
		{
			name: "nil timestamp from missing backup_label.old leaves BaseBackupTime nil",
			reader: func(ctx context.Context) (*time.Time, error) {
				return nil, nil
			},
			wantTime:   nil,
			wantPassed: true,
		},
		{
			name: "zero timestamp leaves BaseBackupTime nil",
			reader: func(ctx context.Context) (*time.Time, error) {
				return &zeroTime, nil
			},
			wantTime:   nil,
			wantPassed: true,
		},
		{
			name:       "nil BackupLabelReader callback is safe",
			reader:     nil,
			wantTime:   nil,
			wantPassed: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Runner{
				Config: Config{
					Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				},
				BackupLabelReader: tc.reader,
			}

			res := r.Run(context.Background())
			if res.Passed != tc.wantPassed {
				t.Fatalf("Passed = %v, want %v (msg=%q)", res.Passed, tc.wantPassed, res.Message)
			}
			if tc.wantTime == nil {
				if res.BaseBackupTime != nil {
					t.Fatalf("BaseBackupTime = %v, want nil", res.BaseBackupTime)
				}
				return
			}
			if res.BaseBackupTime == nil {
				t.Fatalf("expected BaseBackupTime = %v, got nil", *tc.wantTime)
			}
			if !res.BaseBackupTime.Equal(*tc.wantTime) {
				t.Fatalf("BaseBackupTime = %v, want %v", *res.BaseBackupTime, *tc.wantTime)
			}
			if res.BaseBackupTime.Location() != time.UTC {
				t.Fatalf("BaseBackupTime location = %v, want UTC", res.BaseBackupTime.Location())
			}
		})
	}
}

func TestWriteTerminationResult_HundredAssertionsBounded(t *testing.T) {
	baseBackup := time.Date(2026, 12, 17, 2, 0, 4, 0, time.UTC)
	amcheckDur := int64(1842)

	tests := []struct {
		name           string
		buildResult    func() Result
		wantFailedName []string
	}{
		{
			name: "100 mixed assertions and huge UTF-8 message preserves all failed assertions",
			buildResult: func() Result {
				assertions := make([]v1alpha1.AssertionResult, 0, 100)
				failedIdx := map[int]bool{17: true, 53: true, 98: true}
				for i := range 100 {
					name := fmt.Sprintf("assertion_check_integrity_%03d", i)
					ar := v1alpha1.AssertionResult{
						Name:           name,
						Database:       "production_quarantine_db",
						Passed:         !failedIdx[i],
						DurationMillis: int64(10 + i),
					}
					if failedIdx[i] {
						ar.Message = "SQLSTATE 42P01"
					}
					assertions = append(assertions, ar)
				}
				return Result{
					Passed:                false,
					AmcheckPassed:         true,
					AssertionsPassed:      false,
					AmcheckDurationMillis: &amcheckDur,
					Assertions:            assertions,
					BaseBackupTime:        &baseBackup,
					Message:               strings.Repeat(`assertion "assertion_check_integrity" failed: SQLSTATE 42P01 — проверка; `, 80),
				}
			},
			wantFailedName: []string{
				"assertion_check_integrity_017",
				"assertion_check_integrity_053",
				"assertion_check_integrity_098",
			},
		},
		{
			name: "100 all-failed assertions with verbose messages still fits <= 3500 bytes",
			buildResult: func() Result {
				assertions := make([]v1alpha1.AssertionResult, 0, 100)
				for i := range 100 {
					assertions = append(assertions, v1alpha1.AssertionResult{
						Name:           fmt.Sprintf("failed_assertion_with_long_identifier_%03d", i),
						Database:       "primary_application_database",
						Passed:         false,
						DurationMillis: int64(250 + i),
						Message:        "expected exactly 1 row, got 0 (contract violation)",
					})
				}
				return Result{
					Passed:                false,
					AmcheckPassed:         false,
					AssertionsPassed:      false,
					AmcheckDurationMillis: &amcheckDur,
					Assertions:            assertions,
					BaseBackupTime:        &baseBackup,
					Message:               strings.Repeat("assertion failed: expected 1 row; ", 200),
				}
			},
			wantFailedName: []string{
				"failed_assertion_with_long_identifier_000",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "termination-log")
			input := tc.buildResult()

			if err := WriteTerminationResult(path, input); err != nil {
				t.Fatalf("WriteTerminationResult failed: %v", err)
			}

			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if len(raw) > MaxTerminationLogBytes {
				t.Fatalf("termination log size = %d, want <= %d", len(raw), MaxTerminationLogBytes)
			}

			var decoded Result
			if err := json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("invalid JSON in termination log: %v\nraw=%s", err, string(raw))
			}

			if decoded.Passed != input.Passed ||
				decoded.AmcheckPassed != input.AmcheckPassed ||
				decoded.AssertionsPassed != input.AssertionsPassed {
				t.Fatalf("top-level flags mismatch: got %+v, want %+v", decoded, input)
			}
			if decoded.BaseBackupTime == nil || !decoded.BaseBackupTime.Equal(baseBackup) {
				t.Fatalf("BaseBackupTime = %v, want %v", decoded.BaseBackupTime, baseBackup)
			}
			if decoded.AmcheckDurationMillis == nil || *decoded.AmcheckDurationMillis != amcheckDur {
				t.Fatalf("AmcheckDurationMillis = %v, want %d", decoded.AmcheckDurationMillis, amcheckDur)
			}
			if len(decoded.Assertions) == 0 {
				t.Fatalf("expected non-empty Assertions slice in bounded output")
			}

			gotNames := make([]string, 0, len(decoded.Assertions))
			for _, a := range decoded.Assertions {
				gotNames = append(gotNames, a.Name)
			}
			for _, wantFailed := range tc.wantFailedName {
				if !slices.Contains(gotNames, wantFailed) {
					t.Fatalf("expected failed assertion %q preserved in %v", wantFailed, gotNames)
				}
			}
		})
	}
}
