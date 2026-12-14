package metrics

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const testMetricsNamespace = "quarantine"

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add v1alpha1 to scheme: %v", err)
	}
	return scheme
}

func TestDrillCollector_CollectAndDeletion(t *testing.T) {
	scheme := newTestScheme(t)

	successTime := metav1.NewTime(time.Unix(1700000000, 0).UTC())
	olderSuccessTime := metav1.NewTime(time.Unix(1699900000, 0).UTC())
	createdTime := metav1.NewTime(time.Unix(1699800000, 0).UTC())

	policyPassed := &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "orders-db",
			Namespace:         testMetricsNamespace,
			CreationTimestamp: createdTime,
		},
		Status: v1alpha1.RecoveryPolicyStatus{
			Conditions: []metav1.Condition{
				{
					Type:   conditionScheduleValid,
					Status: metav1.ConditionTrue,
				},
			},
			LastDrill: &v1alpha1.DrillSummary{
				RunName:       "orders-db-1",
				Passed:        true,
				LastSuccessAt: &successTime,
				RTOSeconds:    new(int64(120)),
				RPOSeconds:    new(int64(15)),
			},
		},
	}

	policyFailed := &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "billing-db",
			Namespace:         testMetricsNamespace,
			CreationTimestamp: createdTime,
		},
		Status: v1alpha1.RecoveryPolicyStatus{
			Conditions: []metav1.Condition{
				{
					Type:   conditionScheduleValid,
					Status: metav1.ConditionTrue,
				},
			},
			LastDrill: &v1alpha1.DrillSummary{
				RunName:       "billing-db-2",
				Passed:        false,
				LastSuccessAt: &olderSuccessTime,
				RTOSeconds:    new(int64(240)),
				// RPOSeconds nil intentionally (e.g., failed before RPO measurement)
			},
		},
	}

	policyNoDrill := &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "fresh-db",
			Namespace:         testMetricsNamespace,
			CreationTimestamp: createdTime,
		},
		Status: v1alpha1.RecoveryPolicyStatus{
			Conditions: []metav1.Condition{
				{
					Type:   conditionScheduleValid,
					Status: metav1.ConditionTrue,
				},
			},
			LastDrill: nil,
		},
	}

	policyBroken := &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "broken-db",
			Namespace:         testMetricsNamespace,
			CreationTimestamp: createdTime,
		},
		Spec: v1alpha1.RecoveryPolicySpec{
			Suspend: true,
		},
		Status: v1alpha1.RecoveryPolicyStatus{
			Conditions: []metav1.Condition{
				{
					Type:   conditionScheduleValid,
					Status: metav1.ConditionFalse,
				},
			},
			LastDrill: nil,
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(policyPassed, policyFailed, policyNoDrill, policyBroken).
		Build()

	reg := prometheus.NewRegistry()
	collector := NewDrillCollector(cl)
	if err := reg.Register(collector); err != nil {
		t.Fatalf("failed to register DrillCollector: %v", err)
	}

	// orders-db emits 4 drill + 3 policy = 7 metrics
	// billing-db emits 3 drill + 3 policy = 6 metrics (rpo is nil)
	// fresh-db emits 0 drill + 3 policy = 3 metrics (LastDrill is nil)
	// broken-db emits 0 drill + 3 policy = 3 metrics (LastDrill is nil)
	if got := testutil.CollectAndCount(collector); got != 19 {
		t.Fatalf("expected 19 metric series, got %d", got)
	}

	expected := `
# HELP cnpg_mint_drill_last_success_timestamp_seconds Unix timestamp in seconds of the last successful DR drill.
# TYPE cnpg_mint_drill_last_success_timestamp_seconds gauge
cnpg_mint_drill_last_success_timestamp_seconds{policy="billing-db",policy_namespace="quarantine"} 1.6999e+09
cnpg_mint_drill_last_success_timestamp_seconds{policy="orders-db",policy_namespace="quarantine"} 1.7e+09
# HELP cnpg_mint_drill_rpo_seconds Measured technical Recovery Point Objective (RPO) in seconds of the latest DR drill.
# TYPE cnpg_mint_drill_rpo_seconds gauge
cnpg_mint_drill_rpo_seconds{policy="orders-db",policy_namespace="quarantine"} 15
# HELP cnpg_mint_drill_rto_seconds Measured Recovery Time Objective (RTO) in seconds of the latest DR drill.
# TYPE cnpg_mint_drill_rto_seconds gauge
cnpg_mint_drill_rto_seconds{policy="billing-db",policy_namespace="quarantine"} 240
cnpg_mint_drill_rto_seconds{policy="orders-db",policy_namespace="quarantine"} 120
# HELP cnpg_mint_drill_status Result of the latest DR drill (1 = passed, 0 = failed).
# TYPE cnpg_mint_drill_status gauge
cnpg_mint_drill_status{policy="billing-db",policy_namespace="quarantine"} 0
cnpg_mint_drill_status{policy="orders-db",policy_namespace="quarantine"} 1
# HELP cnpg_mint_policy_created_timestamp_seconds Unix timestamp in seconds when the RecoveryPolicy was created.
# TYPE cnpg_mint_policy_created_timestamp_seconds gauge
cnpg_mint_policy_created_timestamp_seconds{policy="billing-db",policy_namespace="quarantine"} 1.6998e+09
cnpg_mint_policy_created_timestamp_seconds{policy="broken-db",policy_namespace="quarantine"} 1.6998e+09
cnpg_mint_policy_created_timestamp_seconds{policy="fresh-db",policy_namespace="quarantine"} 1.6998e+09
cnpg_mint_policy_created_timestamp_seconds{policy="orders-db",policy_namespace="quarantine"} 1.6998e+09
# HELP cnpg_mint_policy_schedule_valid Whether the RecoveryPolicy cron schedule is valid (1 = valid, 0 = invalid).
# TYPE cnpg_mint_policy_schedule_valid gauge
cnpg_mint_policy_schedule_valid{policy="billing-db",policy_namespace="quarantine"} 1
cnpg_mint_policy_schedule_valid{policy="broken-db",policy_namespace="quarantine"} 0
cnpg_mint_policy_schedule_valid{policy="fresh-db",policy_namespace="quarantine"} 1
cnpg_mint_policy_schedule_valid{policy="orders-db",policy_namespace="quarantine"} 1
# HELP cnpg_mint_policy_suspended Whether the RecoveryPolicy is suspended (1 = suspended, 0 = active).
# TYPE cnpg_mint_policy_suspended gauge
cnpg_mint_policy_suspended{policy="billing-db",policy_namespace="quarantine"} 0
cnpg_mint_policy_suspended{policy="broken-db",policy_namespace="quarantine"} 1
cnpg_mint_policy_suspended{policy="fresh-db",policy_namespace="quarantine"} 0
cnpg_mint_policy_suspended{policy="orders-db",policy_namespace="quarantine"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected)); err != nil {
		t.Fatalf("metrics mismatch before deletion:\n%v", err)
	}

	// Delete orders-db and broken-db and verify their series disappear immediately on the next scrape.
	if err := cl.Delete(context.Background(), policyPassed); err != nil {
		t.Fatalf("failed to delete policyPassed: %v", err)
	}
	if err := cl.Delete(context.Background(), policyBroken); err != nil {
		t.Fatalf("failed to delete policyBroken: %v", err)
	}

	if got := testutil.CollectAndCount(collector); got != 9 {
		t.Fatalf("expected 9 metric series after deleting orders-db and broken-db, got %d", got)
	}

	expectedAfterDelete := `
# HELP cnpg_mint_drill_last_success_timestamp_seconds Unix timestamp in seconds of the last successful DR drill.
# TYPE cnpg_mint_drill_last_success_timestamp_seconds gauge
cnpg_mint_drill_last_success_timestamp_seconds{policy="billing-db",policy_namespace="quarantine"} 1.6999e+09
# HELP cnpg_mint_drill_rto_seconds Measured Recovery Time Objective (RTO) in seconds of the latest DR drill.
# TYPE cnpg_mint_drill_rto_seconds gauge
cnpg_mint_drill_rto_seconds{policy="billing-db",policy_namespace="quarantine"} 240
# HELP cnpg_mint_drill_status Result of the latest DR drill (1 = passed, 0 = failed).
# TYPE cnpg_mint_drill_status gauge
cnpg_mint_drill_status{policy="billing-db",policy_namespace="quarantine"} 0
# HELP cnpg_mint_policy_created_timestamp_seconds Unix timestamp in seconds when the RecoveryPolicy was created.
# TYPE cnpg_mint_policy_created_timestamp_seconds gauge
cnpg_mint_policy_created_timestamp_seconds{policy="billing-db",policy_namespace="quarantine"} 1.6998e+09
cnpg_mint_policy_created_timestamp_seconds{policy="fresh-db",policy_namespace="quarantine"} 1.6998e+09
# HELP cnpg_mint_policy_schedule_valid Whether the RecoveryPolicy cron schedule is valid (1 = valid, 0 = invalid).
# TYPE cnpg_mint_policy_schedule_valid gauge
cnpg_mint_policy_schedule_valid{policy="billing-db",policy_namespace="quarantine"} 1
cnpg_mint_policy_schedule_valid{policy="fresh-db",policy_namespace="quarantine"} 1
# HELP cnpg_mint_policy_suspended Whether the RecoveryPolicy is suspended (1 = suspended, 0 = active).
# TYPE cnpg_mint_policy_suspended gauge
cnpg_mint_policy_suspended{policy="billing-db",policy_namespace="quarantine"} 0
cnpg_mint_policy_suspended{policy="fresh-db",policy_namespace="quarantine"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expectedAfterDelete)); err != nil {
		t.Fatalf("metrics mismatch after deletion:\n%v", err)
	}
}

func TestDrillCollector_OmitsAbsentConditionAndZeroCreationTimestamp(t *testing.T) {
	scheme := newTestScheme(t)

	policyUnreconciled := &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pending-db",
			Namespace: testMetricsNamespace,
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(policyUnreconciled).
		Build()

	reg := prometheus.NewRegistry()
	collector := NewDrillCollector(cl)
	if err := reg.Register(collector); err != nil {
		t.Fatalf("failed to register DrillCollector: %v", err)
	}

	if got := testutil.CollectAndCount(collector); got != 1 {
		t.Fatalf("expected 1 metric series (suspended only), got %d", got)
	}

	expected := `
# HELP cnpg_mint_policy_suspended Whether the RecoveryPolicy is suspended (1 = suspended, 0 = active).
# TYPE cnpg_mint_policy_suspended gauge
cnpg_mint_policy_suspended{policy="pending-db",policy_namespace="quarantine"} 0
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected)); err != nil {
		t.Fatalf("metrics mismatch for unreconciled policy:\n%v", err)
	}
}

func TestRecordRunResult(t *testing.T) {
	RunsTotal.Reset()
	t.Cleanup(RunsTotal.Reset)

	reg := prometheus.NewRegistry()
	if err := reg.Register(RunsTotal); err != nil {
		t.Fatalf("failed to register RunsTotal: %v", err)
	}

	RecordRunResult("orders-db", testMetricsNamespace, "DrillOnlySucceeded", "succeeded")
	RecordRunResult("orders-db", testMetricsNamespace, "DrillOnlySucceeded", "succeeded")
	RecordRunResult("billing-db", "other-quarantine", "Failed", "failed")

	expected := `
# HELP cnpg_mint_runs_total Total number of RecoveryRun completions partitioned by policy, policy_namespace, phase, and result.
# TYPE cnpg_mint_runs_total counter
cnpg_mint_runs_total{phase="DrillOnlySucceeded",policy="orders-db",policy_namespace="quarantine",result="succeeded"} 2
cnpg_mint_runs_total{phase="Failed",policy="billing-db",policy_namespace="other-quarantine",result="failed"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected)); err != nil {
		t.Fatalf("runs_total metrics mismatch:\n%v", err)
	}
}
