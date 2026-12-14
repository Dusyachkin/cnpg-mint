package v1alpha1

import "testing"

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
