package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const (
	testAppDB          = "app"
	testOrdersDB       = "orders"
	testBillingDB      = "billing"
	testPgTrgmExt      = "pg_trgm"
	testUUIDOsspExt    = "uuid-ossp"
	testSQLState42P01  = "SQLSTATE 42P01"
	selectTrueQuery    = "SELECT true"
	amcheckInstallFlag = "--install-missing"
	amcheckAllFlag     = "--all"
)

func TestBuildAmcheckArgs_FiltersAndControlChars(t *testing.T) {
	tests := []struct {
		name     string
		cfg      AmcheckConfig
		wantArgs []string
		wantErr  string
	}{
		{
			name: "all schema and table filters wired in deterministic flag order",
			cfg: AmcheckConfig{
				Mode:             v1alpha1.AmcheckModeHeapAllIndexed,
				Jobs:             4,
				ExcludeDatabases: []string{defaultPostgresDB},
				IncludeSchemas:   []string{"public", testAppDB},
				ExcludeSchemas:   []string{"archive"},
				IncludeTables:    []string{"public.orders*"},
				ExcludeTables:    []string{"public.orders_tmp"},
			},
			wantArgs: []string{
				amcheckInstallFlag,
				amcheckAllFlag,
				"--jobs=4",
				"--heapallindexed",
				"--exclude-database=postgres",
				"--schema=public",
				"--schema=app",
				"--exclude-schema=archive",
				"--table=public.orders*",
				"--exclude-table=public.orders_tmp",
			},
		},
		{
			name: "rejects control characters in includeSchemas",
			cfg: AmcheckConfig{
				Mode:           v1alpha1.AmcheckModeBtree,
				IncludeSchemas: []string{"public\n--evil"},
			},
			wantErr: "--schema contains control characters",
		},
		{
			name: "rejects control characters in excludeTables",
			cfg: AmcheckConfig{
				Mode:          v1alpha1.AmcheckModeBtree,
				ExcludeTables: []string{"public.tbl\x00"},
			},
			wantErr: "--exclude-table contains control characters",
		},
		{
			name: "rejects blank whitespace filter entries",
			cfg: AmcheckConfig{
				Mode:           v1alpha1.AmcheckModeBtree,
				IncludeSchemas: []string{"   "},
			},
			wantErr: "--schema contains blank value",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := buildAmcheckArgs(tc.cfg, tc.cfg.Mode)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.wantArgs) {
				t.Fatalf("args mismatch:\ngot:  %v\nwant: %v", got, tc.wantArgs)
			}
		})
	}
}

func TestSanitizeAmcheckErrorWithRelations(t *testing.T) {
	rawOutput := strings.Join([]string{
		`btree index "orders.public.orders_pkey":`,
		`    ERROR:  item order invariant violated for index "orders_pkey"`,
		`    DETAIL:  Key (email)=(alice@example.com) is out of order.`,
		`    HINT:  REINDEX INDEX orders_pkey.`,
		`heap table "orders.public.orders", block 12, offset 4:`,
		`    ERROR:  heap tuple (12,4) from table "orders" lacks matching index tuple`,
		`btree index "orders.public.orders_pkey":`, // duplicate must be deduplicated
		`btree index "orders.public.idx_1":`,
		`btree index "orders.public.idx_2":`,
		`btree index "orders.public.idx_3":`,
		`btree index "orders.public.idx_4":`,
	}, "\n")

	msg, relations := sanitizeAmcheckErrorWithRelations(2, []byte(rawOutput), errors.New("exit status 2"))
	if !strings.Contains(msg, "exit code 2") {
		t.Fatalf("expected exit code 2 in %q", msg)
	}
	if !strings.Contains(msg, `btree index "orders.public.orders_pkey"`) {
		t.Fatalf("expected btree index relation in %q", msg)
	}
	if !strings.Contains(msg, `heap table "orders.public.orders"`) {
		t.Fatalf("expected heap table relation in %q", msg)
	}
	if !strings.Contains(msg, "(+1 more)") {
		t.Fatalf("expected (+1 more) cap indicator in %q", msg)
	}
	if strings.Contains(msg, "alice@example.com") || strings.Contains(msg, "DETAIL") {
		t.Fatalf("PII or DETAIL leaked into sanitized message: %q", msg)
	}
	if len(relations) != maxReportedRelations {
		t.Fatalf("len(relations) = %d, want %d", len(relations), maxReportedRelations)
	}
}

func TestRunner_PerAssertionStatementTimeout(t *testing.T) {
	var seenTimeouts []time.Duration
	r := &Runner{
		Config: Config{
			Amcheck:          AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
			StatementTimeout: "45s",
			Assertions: []v1alpha1.SQLAssertion{
				{
					Name:     "policy-default",
					Database: testOrdersDB,
					Query:    selectTrueQuery,
				},
				{
					Name:             "custom-override",
					Database:         testOrdersDB,
					Query:            selectTrueQuery,
					StatementTimeout: &metav1.Duration{Duration: 2 * time.Minute},
				},
				{
					Name:             "invalid-override",
					Database:         testOrdersDB,
					Query:            selectTrueQuery,
					StatementTimeout: &metav1.Duration{Duration: 25 * time.Hour},
				},
			},
		},
		Executor: func(_ context.Context, _ v1alpha1.SQLAssertion, timeout time.Duration) error {
			seenTimeouts = append(seenTimeouts, timeout)
			return nil
		},
	}

	res := r.Run(context.Background())
	if res.Passed || res.AssertionsPassed {
		t.Fatalf("expected failure due to invalid override, got %+v", res)
	}
	wantTimeouts := []time.Duration{45 * time.Second, 2 * time.Minute}
	if !reflect.DeepEqual(seenTimeouts, wantTimeouts) {
		t.Fatalf("seenTimeouts = %v, want %v", seenTimeouts, wantTimeouts)
	}
	if len(res.Assertions) != 3 {
		t.Fatalf("len(Assertions) = %d, want 3", len(res.Assertions))
	}
	if !res.Assertions[0].Passed || !res.Assertions[1].Passed || res.Assertions[2].Passed {
		t.Fatalf("unexpected assertion pass flags: %+v", res.Assertions)
	}
	if !strings.Contains(res.Assertions[2].Message, "invalid statementTimeout") {
		t.Fatalf("expected invalid statementTimeout message, got %q", res.Assertions[2].Message)
	}
}

func TestRunner_SchemaCheck(t *testing.T) {
	t.Run("passes across non-excluded databases", func(t *testing.T) {
		var dumpedDBs []string
		r := &Runner{
			Config: Config{
				Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				SchemaCheck: &v1alpha1.SchemaCheckSpec{
					Enabled:          true,
					ExcludeDatabases: []string{defaultPostgresDB},
				},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{defaultPostgresDB, testOrdersDB, testBillingDB}, nil
			},
			Exec: func(_ context.Context, name string, args ...string) ([]byte, int, error) {
				if name != "pg_dump" {
					t.Fatalf("unexpected command %q", name)
				}
				if !slices.Contains(args, "--schema-only") || !slices.Contains(args, "--no-owner") || !slices.Contains(args, "--no-privileges") {
					t.Fatalf("unexpected pg_dump args: %v", args)
				}
				dumpedDBs = append(dumpedDBs, args[len(args)-1])
				return nil, 0, nil
			},
		}

		res := r.Run(context.Background())
		if !res.Passed || res.SchemaCheckPassed == nil || !*res.SchemaCheckPassed {
			t.Fatalf("expected schemaCheck pass, got %+v", res)
		}
		if res.SchemaCheckDurationMillis == nil {
			t.Fatalf("expected SchemaCheckDurationMillis to be populated")
		}
		want := []string{"--dbname=dbname='orders'", "--dbname=dbname='billing'"}
		if !reflect.DeepEqual(dumpedDBs, want) {
			t.Fatalf("dumpedDBs = %v, want %v", dumpedDBs, want)
		}
	})

	t.Run("escapes libpq conninfo metacharacters in database names", func(t *testing.T) {
		var dumpedArgs []string
		r := &Runner{
			Config: Config{
				Amcheck:     AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				SchemaCheck: &v1alpha1.SchemaCheckSpec{Enabled: true},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{"app=v2", `o'reilly\db`, "postgresql://evil/db"}, nil
			},
			Exec: func(_ context.Context, _ string, args ...string) ([]byte, int, error) {
				dumpedArgs = append(dumpedArgs, args[len(args)-1])
				return nil, 0, nil
			},
		}

		res := r.Run(context.Background())
		if !res.Passed {
			t.Fatalf("expected pass, got %+v", res)
		}
		want := []string{
			"--dbname=dbname='app=v2'",
			`--dbname=dbname='o\'reilly\\db'`,
			"--dbname=dbname='postgresql://evil/db'",
		}
		if !reflect.DeepEqual(dumpedArgs, want) {
			t.Fatalf("dumpedArgs = %v, want %v", dumpedArgs, want)
		}
	})
}

func TestRunner_SchemaCheckErrorsAndCancellation(t *testing.T) {
	t.Run("stops promptly on context cancellation and fails closed on ListDatabases error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		execCalls := 0
		r := &Runner{
			Config: Config{
				Amcheck:     AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				SchemaCheck: &v1alpha1.SchemaCheckSpec{Enabled: true},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{testOrdersDB, testBillingDB}, nil
			},
			Exec: func(_ context.Context, _ string, _ ...string) ([]byte, int, error) {
				execCalls++
				cancel()
				return nil, 1, context.Canceled
			},
		}

		res := r.Run(ctx)
		if res.Passed || res.SchemaCheckPassed == nil || *res.SchemaCheckPassed {
			t.Fatalf("expected failure on cancellation, got %+v", res)
		}
		if execCalls != 1 {
			t.Fatalf("expected loop to stop after first cancelled DB, got %d exec calls", execCalls)
		}

		rErr := &Runner{
			Config: Config{
				Amcheck:     AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				SchemaCheck: &v1alpha1.SchemaCheckSpec{Enabled: true},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return nil, &pgconn.PgError{Code: "08006", Message: "connection failed", Detail: "secret-detail"}
			},
		}
		resErr := rErr.Run(context.Background())
		if resErr.Passed || resErr.SchemaCheckPassed == nil || *resErr.SchemaCheckPassed {
			t.Fatalf("expected ListDatabases error to fail closed, got %+v", resErr)
		}
		if !strings.Contains(resErr.Message, "SQLSTATE 08006") || strings.Contains(resErr.Message, "secret-detail") {
			t.Fatalf("unexpected ListDatabases error message: %q", resErr.Message)
		}
	})

	t.Run("fails closed and sanitizes stderr including pg_dump prefixed detail/hint lines", func(t *testing.T) {
		r := &Runner{
			Config: Config{
				Amcheck:     AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				SchemaCheck: &v1alpha1.SchemaCheckSpec{Enabled: true},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{testOrdersDB}, nil
			},
			Exec: func(_ context.Context, _ string, _ ...string) ([]byte, int, error) {
				raw := "pg_dump: error: catalog lookup failed\npg_dump: detail: Query was: SELECT secret_token\npg_dump: hint: Check permissions\nDETAIL: secret-row-value\n"
				return []byte(raw), 1, errors.New("exit status 1")
			},
		}

		res := r.Run(context.Background())
		if res.Passed || res.SchemaCheckPassed == nil || *res.SchemaCheckPassed {
			t.Fatalf("expected schemaCheck failure, got %+v", res)
		}
		if !strings.Contains(res.Message, `pg_dump --schema-only failed for database "orders" (exit code 1)`) {
			t.Fatalf("unexpected failure message: %q", res.Message)
		}
		for _, leaked := range []string{"secret-row-value", "secret_token", "Check permissions", "DETAIL", "detail:"} {
			if strings.Contains(res.Message, leaked) {
				t.Fatalf("sensitive output %q leaked into schemaCheck failure message: %q", leaked, res.Message)
			}
		}
	})
}

func TestRunner_HealthChecksAndExecutionOrder(t *testing.T) {
	t.Run("executes healthChecks -> assertions -> schemaCheck -> pg_amcheck in order", func(t *testing.T) {
		var order []string
		r := &Runner{
			Config: Config{
				Amcheck:     AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree, Jobs: 2},
				SchemaCheck: &v1alpha1.SchemaCheckSpec{Enabled: true, ExcludeDatabases: []string{defaultPostgresDB}},
				HealthChecks: &v1alpha1.HealthChecksSpec{
					DataChecksums:    true,
					InvalidIndexes:   true,
					ExcludeDatabases: []string{defaultPostgresDB},
					ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
						{Database: testOrdersDB, Names: []string{testPgTrgmExt, testUUIDOsspExt}},
					},
				},
				Assertions: []v1alpha1.SQLAssertion{
					{Name: "orders-exists", Database: testOrdersDB, Query: selectTrueQuery},
				},
			},
			DataChecksumsChecker: func(_ context.Context, _ time.Duration) (string, error) {
				order = append(order, "health:data_checksums")
				return "on", nil
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{defaultPostgresDB, testOrdersDB}, nil
			},
			InvalidIndexesChecker: func(_ context.Context, db string, _ time.Duration) ([]string, error) {
				order = append(order, "health:invalid_indexes:"+db)
				return nil, nil
			},
			InstalledExtensionsChecker: func(_ context.Context, db string, _ time.Duration) ([]string, error) {
				order = append(order, "health:extensions:"+db)
				return []string{"plpgsql", testPgTrgmExt, testUUIDOsspExt}, nil
			},
			Executor: func(_ context.Context, a v1alpha1.SQLAssertion, _ time.Duration) error {
				order = append(order, "assertion:"+a.Name)
				return nil
			},
			Exec: func(_ context.Context, name string, _ ...string) ([]byte, int, error) {
				order = append(order, "exec:"+name)
				return nil, 0, nil
			},
			AmcheckExec: func(_ context.Context, name string, _ ...string) ([]byte, int, error) {
				order = append(order, "amcheck:"+name)
				return nil, 0, nil
			},
		}

		res := r.Run(context.Background())
		if !res.Passed {
			t.Fatalf("expected full pass, got %+v", res)
		}
		if res.HealthChecksPassed == nil || !*res.HealthChecksPassed || len(res.HealthChecks) != 3 {
			t.Fatalf("unexpected HealthChecks result: passed=%v items=%+v", res.HealthChecksPassed, res.HealthChecks)
		}
		wantOrder := []string{
			"health:data_checksums",
			"health:invalid_indexes:orders",
			"health:extensions:orders",
			"assertion:orders-exists",
			"exec:pg_dump",
			"amcheck:pg_amcheck",
		}
		if !reflect.DeepEqual(order, wantOrder) {
			t.Fatalf("execution order = %v, want %v", order, wantOrder)
		}
	})

	t.Run("reports failing presets with sanitized diagnostics", func(t *testing.T) {
		r := &Runner{
			Config: Config{
				Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				HealthChecks: &v1alpha1.HealthChecksSpec{
					DataChecksums:  true,
					InvalidIndexes: true,
					ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
						{Database: testOrdersDB, Names: []string{testPgTrgmExt, testUUIDOsspExt, "citext"}},
					},
				},
			},
			DataChecksumsChecker: func(_ context.Context, _ time.Duration) (string, error) {
				return "off", nil
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{testOrdersDB}, nil
			},
			InvalidIndexesChecker: func(_ context.Context, _ string, _ time.Duration) ([]string, error) {
				return []string{"public.idx_broken_1", "public.idx_broken_2"}, nil
			},
			InstalledExtensionsChecker: func(_ context.Context, _ string, _ time.Duration) ([]string, error) {
				return []string{testPgTrgmExt}, nil
			},
		}

		res := r.Run(context.Background())
		if res.Passed || res.HealthChecksPassed == nil || *res.HealthChecksPassed {
			t.Fatalf("expected healthChecks failure, got %+v", res)
		}
		if len(res.HealthChecks) != 3 {
			t.Fatalf("len(HealthChecks) = %d, want 3", len(res.HealthChecks))
		}
		if !strings.Contains(res.HealthChecks[0].Message, `data_checksums is "off"`) {
			t.Fatalf("unexpected data_checksums message: %q", res.HealthChecks[0].Message)
		}
		if !strings.Contains(res.HealthChecks[1].Message, "orders.public.idx_broken_1") {
			t.Fatalf("unexpected invalidIndexes message: %q", res.HealthChecks[1].Message)
		}
		if !strings.Contains(res.HealthChecks[2].Message, "missing extensions: citext, uuid-ossp") {
			t.Fatalf("unexpected expectedExtensions message: %q", res.HealthChecks[2].Message)
		}
	})

	t.Run("sanitizes PgError to SQLSTATE only in healthChecks", func(t *testing.T) {
		r := &Runner{
			Config: Config{
				Amcheck:      AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				HealthChecks: &v1alpha1.HealthChecksSpec{DataChecksums: true},
			},
			DataChecksumsChecker: func(_ context.Context, _ time.Duration) (string, error) {
				return "", &pgconn.PgError{Code: "42501", Message: "permission denied", Detail: "sensitive-user-info"}
			},
		}

		res := r.Run(context.Background())
		if res.Passed || len(res.HealthChecks) != 1 {
			t.Fatalf("expected single failed health check, got %+v", res)
		}
		if res.HealthChecks[0].Message != "SQLSTATE 42501" {
			t.Fatalf("message = %q, want SQLSTATE 42501", res.HealthChecks[0].Message)
		}
		if strings.Contains(res.Message, "sensitive-user-info") {
			t.Fatalf("PgError Detail leaked into message: %q", res.Message)
		}
	})
}

func TestRunner_StructuredStdoutLogging(t *testing.T) {
	var buf bytes.Buffer
	r := &Runner{
		Config: Config{
			Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree, Jobs: 2},
			Assertions: []v1alpha1.SQLAssertion{
				{Name: "orders-exists", Database: testOrdersDB, Query: selectTrueQuery},
			},
		},
		Logger: NewStdoutLogger(&buf),
		Executor: func(_ context.Context, _ v1alpha1.SQLAssertion, _ time.Duration) error {
			return nil
		},
		AmcheckExec: func(_ context.Context, _ string, _ ...string) ([]byte, int, error) {
			return nil, 0, nil
		},
	}

	res := r.Run(context.Background())
	if !res.Passed {
		t.Fatalf("expected pass, got %+v", res)
	}

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) < 3 {
		t.Fatalf("expected at least 3 structured JSON log lines, got %d:\n%s", len(lines), buf.String())
	}
	var messages []string
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("expected valid JSON log line, got error %v for %q", err, line)
		}
		if msg, ok := entry["msg"].(string); ok {
			messages = append(messages, msg)
		}
	}
	if !slices.Contains(messages, "Assertion passed") || !slices.Contains(messages, "Completed verification run") {
		t.Fatalf("expected lifecycle log messages, got %v", messages)
	}
}

func TestWriteTerminationResult_BoundsHealthChecksAndAssertions(t *testing.T) {
	health := make([]v1alpha1.AssertionResult, 0, 40)
	for i := range 40 {
		msg := ""
		if i == 25 {
			msg = "missing extensions: pg_trgm"
		}
		health = append(health, v1alpha1.AssertionResult{
			Name:           fmt.Sprintf("expected-extensions:db_%02d", i),
			Database:       fmt.Sprintf("db_%02d", i),
			Passed:         i != 25,
			DurationMillis: 15,
			Message:        msg,
		})
	}
	assertions := make([]v1alpha1.AssertionResult, 0, 40)
	for i := range 40 {
		msg := ""
		if i == 31 {
			msg = testSQLState42P01
		}
		assertions = append(assertions, v1alpha1.AssertionResult{
			Name:           fmt.Sprintf("assertion_%02d", i),
			Database:       testOrdersDB,
			Passed:         i != 31,
			DurationMillis: 20,
			Message:        msg,
		})
	}

	hcPassed := false
	scPassed := true
	scDur := int64(410)
	input := Result{
		Passed:                    false,
		AmcheckPassed:             true,
		AssertionsPassed:          false,
		SchemaCheckPassed:         &scPassed,
		SchemaCheckDurationMillis: &scDur,
		HealthChecksPassed:        &hcPassed,
		HealthChecks:              health,
		Assertions:                assertions,
		Message:                   strings.Repeat("verification check failed; ", 120),
	}

	path := filepath.Join(t.TempDir(), "termination-log")
	if err := WriteTerminationResult(path, input); err != nil {
		t.Fatalf("WriteTerminationResult: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(raw) > MaxTerminationLogBytes {
		t.Fatalf("size = %d, want <= %d", len(raw), MaxTerminationLogBytes)
	}

	var decoded Result
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if decoded.SchemaCheckPassed == nil || !*decoded.SchemaCheckPassed || decoded.HealthChecksPassed == nil || *decoded.HealthChecksPassed {
		t.Fatalf("flags lost in bounded output: %+v", decoded)
	}
	if len(decoded.HealthChecks) == 0 || decoded.HealthChecks[0].Name != "expected-extensions:db_25" {
		t.Fatalf("expected failed health check prioritized first, got %+v", decoded.HealthChecks)
	}
	if len(decoded.Assertions) == 0 || decoded.Assertions[0].Name != "assertion_31" {
		t.Fatalf("expected failed assertion preserved alongside health checks, got %+v", decoded.Assertions)
	}
	if decoded.Message == "" {
		t.Fatalf("expected top-level Message preserved alongside bounded checks")
	}
}

func TestWriteTerminationResult_AllFailedHealthChecksAndAssertionsBalanced(t *testing.T) {
	health := make([]v1alpha1.AssertionResult, 0, 50)
	assertions := make([]v1alpha1.AssertionResult, 0, 50)
	for i := range 50 {
		health = append(health, v1alpha1.AssertionResult{
			Name:           fmt.Sprintf("expected-extensions:db_%02d", i),
			Database:       fmt.Sprintf("db_%02d", i),
			Passed:         false,
			DurationMillis: 10,
			Message:        "missing extensions: pg_trgm",
		})
		assertions = append(assertions, v1alpha1.AssertionResult{
			Name:           fmt.Sprintf("failed_assertion_%02d", i),
			Database:       testOrdersDB,
			Passed:         false,
			DurationMillis: 15,
			Message:        testSQLState42P01,
		})
	}

	input := Result{
		Passed:             false,
		AmcheckPassed:      true,
		AssertionsPassed:   false,
		HealthChecksPassed: new(false),
		HealthChecks:       health,
		Assertions:         assertions,
		Message:            "multiple checks failed",
	}

	path := filepath.Join(t.TempDir(), "termination-log")
	if err := WriteTerminationResult(path, input); err != nil {
		t.Fatalf("WriteTerminationResult: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(raw) > MaxTerminationLogBytes {
		t.Fatalf("size = %d, want <= %d", len(raw), MaxTerminationLogBytes)
	}
	var decoded Result
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if len(decoded.HealthChecks) == 0 || len(decoded.Assertions) == 0 {
		t.Fatalf("expected balanced failures from both slices, got health=%d assertions=%d",
			len(decoded.HealthChecks), len(decoded.Assertions))
	}
}

func TestRunner_FailClosedEdgeCases(t *testing.T) {
	t.Run("WaitReady failure marks enabled SchemaCheck and HealthChecks as false", func(t *testing.T) {
		r := &Runner{
			Config: Config{
				Amcheck:      AmcheckConfig{Mode: v1alpha1.AmcheckModeBtree},
				SchemaCheck:  &v1alpha1.SchemaCheckSpec{Enabled: true},
				HealthChecks: &v1alpha1.HealthChecksSpec{DataChecksums: true},
			},
			WaitReady: func(_ context.Context) error {
				return errors.New("connection refused")
			},
		}

		res := r.Run(context.Background())
		if res.Passed || res.SchemaCheckPassed == nil || *res.SchemaCheckPassed || res.HealthChecksPassed == nil || *res.HealthChecksPassed {
			t.Fatalf("expected all enabled flags false on WaitReady error, got %+v", res)
		}
	})

	t.Run("invalid statementTimeout fails closed once across all enabled SQL stages", func(t *testing.T) {
		r := &Runner{
			Config: Config{
				Amcheck:          AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				StatementTimeout: "not-a-duration",
				SchemaCheck:      &v1alpha1.SchemaCheckSpec{Enabled: true},
				HealthChecks:     &v1alpha1.HealthChecksSpec{DataChecksums: true},
				Assertions:       []v1alpha1.SQLAssertion{{Name: "a1", Database: testOrdersDB, Query: selectTrueQuery}},
			},
		}

		res := r.Run(context.Background())
		if res.Passed || res.AssertionsPassed || res.SchemaCheckPassed == nil || *res.SchemaCheckPassed || res.HealthChecksPassed == nil || *res.HealthChecksPassed {
			t.Fatalf("expected all SQL stages failed closed on invalid statementTimeout, got %+v", res)
		}
		if strings.Count(res.Message, "invalid statementTimeout") != 1 {
			t.Fatalf("expected single invalid statementTimeout message, got %q", res.Message)
		}
	})

	t.Run("expectedExtensions fails closed on blank-only names", func(t *testing.T) {
		r := &Runner{
			Config: Config{
				Amcheck: AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				HealthChecks: &v1alpha1.HealthChecksSpec{
					ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
						{Database: testOrdersDB, Names: []string{"   ", "\t"}},
					},
				},
			},
		}

		res := r.Run(context.Background())
		if res.Passed || res.HealthChecksPassed == nil || *res.HealthChecksPassed {
			t.Fatalf("expected blank-only expectedExtensions names to fail closed, got %+v", res)
		}
	})
}

func TestRunner_InvalidIndexesCapAndSensitiveLines(t *testing.T) {
	t.Run("invalidIndexes reports 50+ cap and sanitizes ListDatabases error", func(t *testing.T) {
		many := make([]string, maxInvalidIndexQueryLimit+1)
		for i := range many {
			many[i] = fmt.Sprintf("public.idx_%02d", i)
		}
		rCap := &Runner{
			Config: Config{
				Amcheck:      AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				HealthChecks: &v1alpha1.HealthChecksSpec{InvalidIndexes: true},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return []string{testOrdersDB}, nil
			},
			InvalidIndexesChecker: func(_ context.Context, _ string, _ time.Duration) ([]string, error) {
				return many, nil
			},
		}
		resCap := rCap.Run(context.Background())
		if resCap.Passed || !strings.Contains(resCap.Message, "found 50+ invalid index(es)") {
			t.Fatalf("expected 50+ capped count, got %q", resCap.Message)
		}

		rErr := &Runner{
			Config: Config{
				Amcheck:      AmcheckConfig{Mode: v1alpha1.AmcheckModeNone},
				HealthChecks: &v1alpha1.HealthChecksSpec{InvalidIndexes: true},
			},
			ListDatabases: func(_ context.Context, _ time.Duration) ([]string, error) {
				return nil, &pgconn.PgError{Code: "42501", Detail: "secret"}
			},
		}
		resErr := rErr.Run(context.Background())
		if resErr.Passed || !strings.Contains(resErr.Message, "SQLSTATE 42501") || strings.Contains(resErr.Message, "secret") {
			t.Fatalf("unexpected ListDatabases error message: %q", resErr.Message)
		}
	})

	t.Run("stripSensitiveLines strips pg_amcheck prefixed detail and hint lines", func(t *testing.T) {
		raw := "pg_amcheck: error: connection failed\npg_amcheck: detail: password leaked\npg_amcheck: hint: fix pg_hba\n"
		got := stripSensitiveLines(raw)
		if !strings.Contains(got, "connection failed") || strings.Contains(got, "password leaked") || strings.Contains(got, "fix pg_hba") {
			t.Fatalf("stripSensitiveLines = %q", got)
		}
	})
}
