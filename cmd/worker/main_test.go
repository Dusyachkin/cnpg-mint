package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

func TestRun(t *testing.T) {
	validCfgBytes, err := json.Marshal(worker.Config{
		Amcheck: worker.AmcheckConfig{
			Mode: v1alpha1.AmcheckModeNone,
		},
	})
	if err != nil {
		t.Fatalf("marshal valid config: %v", err)
	}
	validCfg := string(validCfgBytes)

	tests := []struct {
		name           string
		verifyCfg      string
		pgHost         string
		useDirTermPath bool
		wantExit       int
		wantResult     bool
		wantPassed     bool
		wantMsgSubstr  string
	}{
		{
			name:          "missing verify config fails closed and writes JSON",
			verifyCfg:     "",
			pgHost:        "",
			wantExit:      1,
			wantResult:    true,
			wantPassed:    false,
			wantMsgSubstr: "missing " + worker.EnvVerifyConfig,
		},
		{
			name:          "invalid JSON verify config fails closed and writes JSON",
			verifyCfg:     "{not-valid-json",
			pgHost:        "",
			wantExit:      1,
			wantResult:    true,
			wantPassed:    false,
			wantMsgSubstr: "invalid " + worker.EnvVerifyConfig,
		},
		{
			name:          "valid mode none config with empty PGHOST exits 0 and writes passed JSON",
			verifyCfg:     validCfg,
			pgHost:        "",
			wantExit:      0,
			wantResult:    true,
			wantPassed:    true,
			wantMsgSubstr: "verification passed",
		},
		{
			name:           "unwritable termination log path fails closed with exit 1",
			verifyCfg:      validCfg,
			pgHost:         "",
			useDirTermPath: true,
			wantExit:       1,
			wantResult:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(worker.EnvVerifyConfig, tc.verifyCfg)
			t.Setenv("PGHOST", tc.pgHost)

			termPath := filepath.Join(t.TempDir(), "termination-log")
			if tc.useDirTermPath {
				termPath = t.TempDir()
			}

			gotExit := run(context.Background(), termPath)
			if gotExit != tc.wantExit {
				t.Fatalf("run() exit = %d, want %d", gotExit, tc.wantExit)
			}

			if !tc.wantResult {
				return
			}

			raw, readErr := os.ReadFile(termPath)
			if readErr != nil {
				t.Fatalf("read termination log: %v", readErr)
			}

			var res worker.Result
			if unmarshalErr := json.Unmarshal(raw, &res); unmarshalErr != nil {
				t.Fatalf("unmarshal termination log JSON: %v", unmarshalErr)
			}
			if res.Passed != tc.wantPassed {
				t.Fatalf("res.Passed = %v, want %v (res=%+v)", res.Passed, tc.wantPassed, res)
			}
			if !tc.wantPassed && (res.AmcheckPassed || res.AssertionsPassed) {
				t.Fatalf("expected AmcheckPassed=false and AssertionsPassed=false on failure, got %+v", res)
			}
			if tc.wantMsgSubstr != "" && !strings.Contains(res.Message, tc.wantMsgSubstr) {
				t.Fatalf("res.Message = %q, want substring %q", res.Message, tc.wantMsgSubstr)
			}
		})
	}
}
