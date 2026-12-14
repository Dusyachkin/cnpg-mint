package controller

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	testClusterPhaseSettingUp  = "Setting up primary"
	testReasonImagePullBackOff = "ImagePullBackOff"
	testReasonOOMKilled        = "OOMKilled"
	testReasonUnschedulable    = "Unschedulable"
)

func TestFormatFailureDiagnostics(t *testing.T) {
	tests := []struct {
		name            string
		baseMsg         string
		clusterPhase    string
		pods            []corev1.Pod
		wantExact       string
		wantContains    []string
		wantNotContains []string
	}{
		{
			name:         "base message only with no cluster phase and no abnormal pods",
			baseMsg:      recoveryTimeoutMsg,
			clusterPhase: "",
			pods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "normal-running"},
					Status: corev1.PodStatus{
						Phase: corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{
							{
								Name: postgresContainer,
								State: corev1.ContainerState{
									Running: &corev1.ContainerStateRunning{},
								},
							},
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "normal-completed"},
					Status: corev1.PodStatus{
						Phase: corev1.PodSucceeded,
						ContainerStatuses: []corev1.ContainerStatus{
							{
								Name: fullRecoveryJobRole,
								State: corev1.ContainerState{
									Terminated: &corev1.ContainerStateTerminated{
										Reason:   "Completed",
										ExitCode: 0,
										Message:  "sensitive-completed-msg",
									},
								},
							},
						},
					},
				},
			},
			wantExact:       recoveryTimeoutMsg,
			wantNotContains: []string{"sensitive-completed-msg"},
		},
		{
			name:         "cluster phase and waiting reason exclude waiting message",
			baseMsg:      recoveryTimeoutMsg,
			clusterPhase: testClusterPhaseSettingUp,
			pods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "mint-db-1-full-recovery-abc"},
					Status: corev1.PodStatus{
						Phase: corev1.PodPending,
						ContainerStatuses: []corev1.ContainerStatus{
							{
								Name: fullRecoveryJobRole,
								State: corev1.ContainerState{
									Waiting: &corev1.ContainerStateWaiting{
										Reason:  testReasonImagePullBackOff,
										Message: "secret token=xyz failed to pull",
									},
								},
							},
						},
					},
				},
			},
			wantContains: []string{
				recoveryTimeoutMsg,
				"clusterPhase=" + testClusterPhaseSettingUp,
				testReasonImagePullBackOff,
			},
			wantNotContains: []string{"secret", "token=xyz"},
		},
		{
			name:         "initContainer and regular container terminated reasons exclude messages",
			baseMsg:      verifyTimeoutMsg,
			clusterPhase: "",
			pods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "mint-db-verify-xyz"},
					Status: corev1.PodStatus{
						Phase: corev1.PodFailed,
						InitContainerStatuses: []corev1.ContainerStatus{
							{
								Name: "bootstrap",
								State: corev1.ContainerState{
									Terminated: &corev1.ContainerStateTerminated{
										Reason:   "Error",
										ExitCode: 1,
										Message:  "DETAIL: row=(pii)",
									},
								},
							},
						},
						ContainerStatuses: []corev1.ContainerStatus{
							{
								Name: verifyContainerName,
								State: corev1.ContainerState{
									Terminated: &corev1.ContainerStateTerminated{
										Reason:   testReasonOOMKilled,
										ExitCode: 137,
										Message:  "killed with secret payload",
									},
								},
							},
						},
					},
				},
			},
			wantContains: []string{
				verifyTimeoutMsg,
				"Error(exit=1)",
				testReasonOOMKilled + "(exit=137)",
			},
			wantNotContains: []string{"DETAIL", "pii", "secret payload"},
		},
		{
			name:         "unschedulable pod includes condition reason and excludes condition message",
			baseMsg:      recoveryTimeoutMsg,
			clusterPhase: testClusterPhaseSettingUp,
			pods: []corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "mint-db-1"},
					Status: corev1.PodStatus{
						Phase: corev1.PodPending,
						Conditions: []corev1.PodCondition{
							{
								Type:    corev1.PodScheduled,
								Status:  corev1.ConditionFalse,
								Reason:  testReasonUnschedulable,
								Message: "node details: 0/3 nodes are available: insufficient cpu on ip-10-0-0-1",
							},
						},
					},
				},
			},
			wantContains: []string{
				recoveryTimeoutMsg,
				"clusterPhase=" + testClusterPhaseSettingUp,
				testReasonUnschedulable,
			},
			wantNotContains: []string{"node details", "ip-10-0-0-1"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := formatFailureDiagnostics(tc.baseMsg, tc.clusterPhase, tc.pods)
			if tc.wantExact != "" && got != tc.wantExact {
				t.Fatalf("formatFailureDiagnostics() = %q, want %q", got, tc.wantExact)
			}
			for _, sub := range tc.wantContains {
				if !strings.Contains(got, sub) {
					t.Errorf("formatFailureDiagnostics() = %q, want substring %q", got, sub)
				}
			}
			for _, sub := range tc.wantNotContains {
				if strings.Contains(got, sub) {
					t.Errorf("formatFailureDiagnostics() = %q, must NOT contain %q", got, sub)
				}
			}
			if len(got) > maxStatusMsgBytes {
				t.Errorf("formatFailureDiagnostics() length = %d, exceeds maxStatusMsgBytes %d", len(got), maxStatusMsgBytes)
			}
		})
	}
}

func TestFormatFailureDiagnosticsDeterministicAndTruncated(t *testing.T) {
	podA := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-alpha"},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:  postgresContainer,
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				},
			},
		},
	}
	podB := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-beta"},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodScheduled,
					Status: corev1.ConditionFalse,
					Reason: testReasonUnschedulable,
				},
			},
		},
	}
	podC := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-gamma"},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:  verifyContainerName,
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: testReasonOOMKilled, ExitCode: 137}},
				},
			},
		},
	}

	got1 := formatFailureDiagnostics(totalTimeoutMsg, testClusterPhaseSettingUp, []corev1.Pod{podC, podA, podB})
	got2 := formatFailureDiagnostics(totalTimeoutMsg, testClusterPhaseSettingUp, []corev1.Pod{podB, podC, podA})
	if got1 != got2 {
		t.Fatalf("expected deterministic output regardless of input order:\ngot1=%q\ngot2=%q", got1, got2)
	}
	idxA := strings.Index(got1, "pod-alpha")
	idxB := strings.Index(got1, "pod-beta")
	idxC := strings.Index(got1, "pod-gamma")
	if idxA < 0 || idxB < 0 || idxC < 0 || idxA >= idxB || idxB >= idxC {
		t.Fatalf("expected sorted pod order pod-alpha < pod-beta < pod-gamma in %q", got1)
	}

	// Many pods should be truncated safely to maxStatusMsgBytes with valid UTF-8.
	manyPods := make([]corev1.Pod, 0, 120)
	for i := range 120 {
		manyPods = append(manyPods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pod-%03d-very-long-quarantine-pod-name", i)},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  fullRecoveryJobRole,
						State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: testReasonImagePullBackOff}},
					},
				},
			},
		})
	}
	truncated := formatFailureDiagnostics(recoveryTimeoutMsg, testClusterPhaseSettingUp, manyPods)
	if len(truncated) > maxStatusMsgBytes {
		t.Fatalf("len(truncated) = %d, want <= %d", len(truncated), maxStatusMsgBytes)
	}
	if !utf8.ValidString(truncated) {
		t.Fatalf("truncated string is not valid UTF-8")
	}
	if !strings.HasSuffix(truncated, "...") {
		t.Fatalf("expected truncated output to end with ellipsis, got tail %q", truncated[len(truncated)-20:])
	}
}

func TestTruncateUTF8(t *testing.T) {
	if got := naming.TruncateUTF8("short", 10); got != "short" {
		t.Fatalf("naming.TruncateUTF8(short, 10) = %q, want short", got)
	}
	got := naming.TruncateUTF8("hello-мир-world", 11)
	if len(got) > 11 || !utf8.ValidString(got) || !strings.HasSuffix(got, "...") {
		t.Fatalf("naming.TruncateUTF8 multibyte = %q (len=%d)", got, len(got))
	}
}
