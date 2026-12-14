package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

type fakeExecutor struct {
	fn func(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error
}

func (f *fakeExecutor) ExecuteAssertion(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error {
	return f.fn(ctx, assertion, timeout)
}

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
			expectArgs:   []string{"--install-missing", "--all", "--jobs=2"},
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
				"--install-missing",
				"--all",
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
					Database: "app",
					Query:    "SELECT count(*) > 0 FROM users",
				},
			},
		},
		Executor: &fakeExecutor{
			fn: func(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error {
				if timeout != 15*time.Second {
					t.Fatalf("expected timeout 15s, got %v", timeout)
				}
				return &pgconn.PgError{
					Code:    "42P01",
					Message: `relation "secret_pii_table" does not exist`,
					Detail:  "Key (email)=(alice@example.com) already exists",
				}
			},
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
					Database: "app",
					Query:    "SELECT count(*) > 0 FROM users",
				},
			},
		},
		Executor: &fakeExecutor{
			fn: func(ctx context.Context, assertion v1alpha1.SQLAssertion, timeout time.Duration) error {
				order = append(order, "assertion")
				return errors.New("assertion failed")
			},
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
