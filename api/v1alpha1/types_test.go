package v1alpha1

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRecoveryRunPhasePredicates(t *testing.T) {
	tests := []struct {
		name          string
		phase         RecoveryRunPhase
		wantSucceeded bool
		wantTerminal  bool
		wantExecuting bool
	}{
		{
			name:          "Succeeded is succeeded and terminal",
			phase:         RecoveryRunPhaseSucceeded,
			wantSucceeded: true,
			wantTerminal:  true,
			wantExecuting: false,
		},
		{
			name:          "DrillOnlySucceeded is succeeded and terminal for upgrade compatibility",
			phase:         RecoveryRunPhaseDrillOnlySucceeded,
			wantSucceeded: true,
			wantTerminal:  true,
			wantExecuting: false,
		},
		{
			name:          "Failed is terminal but not succeeded",
			phase:         RecoveryRunPhaseFailed,
			wantSucceeded: false,
			wantTerminal:  true,
			wantExecuting: false,
		},
		{
			name:          "Restoring is executing",
			phase:         RecoveryRunPhaseRestoring,
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: true,
		},
		{
			name:          "Verifying is executing",
			phase:         RecoveryRunPhaseVerifying,
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: true,
		},
		{
			name:          "CleaningUp is executing",
			phase:         RecoveryRunPhaseCleaningUp,
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: true,
		},
		{
			name:          "empty phase is non-terminal and non-executing",
			phase:         "",
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: false,
		},
		{
			name:          "Pending is non-terminal and non-executing",
			phase:         RecoveryRunPhasePending,
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: false,
		},
		{
			name:          "Queued is non-terminal and non-executing",
			phase:         RecoveryRunPhaseQueued,
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: false,
		},
		{
			name:          "unknown phase is non-terminal and non-executing",
			phase:         RecoveryRunPhase("Unknown"),
			wantSucceeded: false,
			wantTerminal:  false,
			wantExecuting: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.phase.IsSucceeded(); got != tc.wantSucceeded {
				t.Errorf("%q.IsSucceeded() = %v, want %v", tc.phase, got, tc.wantSucceeded)
			}
			if got := tc.phase.IsTerminal(); got != tc.wantTerminal {
				t.Errorf("%q.IsTerminal() = %v, want %v", tc.phase, got, tc.wantTerminal)
			}
			if got := tc.phase.IsExecuting(); got != tc.wantExecuting {
				t.Errorf("%q.IsExecuting() = %v, want %v", tc.phase, got, tc.wantExecuting)
			}
		})
	}
}

func TestVerifySpecHelpers(t *testing.T) {
	t.Run("GetStatementTimeout returns default 30s when unset or non-positive", func(t *testing.T) {
		var unset VerifySpec
		if got := unset.GetStatementTimeout(); got != DefaultStatementTimeout {
			t.Fatalf("unset GetStatementTimeout() = %v, want %v", got, DefaultStatementTimeout)
		}
		zero := VerifySpec{StatementTimeout: &metav1.Duration{Duration: 0}}
		if got := zero.GetStatementTimeout(); got != DefaultStatementTimeout {
			t.Fatalf("zero GetStatementTimeout() = %v, want %v", got, DefaultStatementTimeout)
		}
		custom := VerifySpec{StatementTimeout: &metav1.Duration{Duration: 90 * time.Second}}
		if got := custom.GetStatementTimeout(); got != 90*time.Second {
			t.Fatalf("custom GetStatementTimeout() = %v, want 90s", got)
		}
	})

	t.Run("SchemaCheckSpec.IsEnabled handles nil and boolean values", func(t *testing.T) {
		var nilSpec *SchemaCheckSpec
		if nilSpec.IsEnabled() {
			t.Fatal("nil SchemaCheckSpec should not be enabled")
		}
		if (&SchemaCheckSpec{Enabled: false}).IsEnabled() {
			t.Fatal("disabled SchemaCheckSpec should not be enabled")
		}
		if !(&SchemaCheckSpec{Enabled: true}).IsEnabled() {
			t.Fatal("enabled SchemaCheckSpec should be enabled")
		}
	})

	t.Run("HealthChecksSpec.IsEnabled handles nil and individual presets", func(t *testing.T) {
		var nilSpec *HealthChecksSpec
		if nilSpec.IsEnabled() {
			t.Fatal("nil HealthChecksSpec should not be enabled")
		}
		if (&HealthChecksSpec{}).IsEnabled() {
			t.Fatal("empty HealthChecksSpec should not be enabled")
		}
		if !(&HealthChecksSpec{InvalidIndexes: true}).IsEnabled() {
			t.Fatal("InvalidIndexes should enable HealthChecksSpec")
		}
		if !(&HealthChecksSpec{DataChecksums: true}).IsEnabled() {
			t.Fatal("DataChecksums should enable HealthChecksSpec")
		}
		if !(&HealthChecksSpec{ExpectedExtensions: []ExpectedExtensionSpec{{Database: "app", Names: []string{"pg_trgm"}}}}).IsEnabled() {
			t.Fatal("ExpectedExtensions should enable HealthChecksSpec")
		}
	})
}
