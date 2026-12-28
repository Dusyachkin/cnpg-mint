package v1alpha1

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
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

func TestRecoveryRunSpecHasOverrides(t *testing.T) {
	const testPolicyName = "prod-pg"

	tests := []struct {
		name string
		spec RecoveryRunSpec
		want bool
	}{
		{
			name: "policy-only run has no overrides",
			spec: RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testPolicyName},
			},
			want: false,
		},
		{
			name: "zero keepClusterFor is not an override",
			spec: RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: testPolicyName},
				KeepClusterFor: &metav1.Duration{Duration: 0},
			},
			want: false,
		},
		{
			name: "positive keepClusterFor is an override",
			spec: RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: testPolicyName},
				KeepClusterFor: &metav1.Duration{Duration: 2 * time.Hour},
			},
			want: true,
		},
		{
			name: "static recoveryTarget.targetTime is an override",
			spec: RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testPolicyName},
				RecoveryTarget: &RecoveryTargetSpec{
					TargetTime: "2026-12-28T00:00:00Z",
				},
			},
			want: true,
		},
		{
			name: "rolling recoveryTarget.targetTimeOffset is an override",
			spec: RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testPolicyName},
				RecoveryTarget: &RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
				},
			},
			want: true,
		},
		{
			name: "empty non-nil recoveryTarget is an override",
			spec: RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: testPolicyName},
				RecoveryTarget: &RecoveryTargetSpec{},
			},
			want: true,
		},
		{
			name: "volumeSnapshots with static name is an override",
			spec: RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testPolicyName},
				VolumeSnapshots: &VolumeSnapshotsSource{
					Storage: VolumeSnapshotRef{Name: "pg-snap-001"},
				},
			},
			want: true,
		},
		{
			name: "volumeSnapshots with selector is an override",
			spec: RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testPolicyName},
				VolumeSnapshots: &VolumeSnapshotsSource{
					Storage: VolumeSnapshotRef{
						Selector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"cnpg.io/cluster": testPolicyName},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "skipVerify is an override",
			spec: RecoveryRunSpec{
				PolicyRef:  corev1.LocalObjectReference{Name: testPolicyName},
				SkipVerify: true,
			},
			want: true,
		},
		{
			name: "multiple overrides combined",
			spec: RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testPolicyName},
				RecoveryTarget: &RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: time.Hour},
				},
				VolumeSnapshots: &VolumeSnapshotsSource{
					Storage: VolumeSnapshotRef{Name: "pg-snap-002"},
				},
				SkipVerify:     true,
				KeepClusterFor: &metav1.Duration{Duration: 30 * time.Minute},
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.spec.HasOverrides(); got != tc.want {
				t.Fatalf("HasOverrides() = %v, want %v", got, tc.want)
			}
		})
	}
}
