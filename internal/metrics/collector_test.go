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

const (
	testMetricsNamespace = "quarantine"
	testPolicyOrders     = "orders-db"
	testDailySchedule    = "0 5 * * *"
	testMonthlySchedule  = "0 5 1 * *"
)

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

	RecordRunResult(testPolicyOrders, testMetricsNamespace, "DrillOnlySucceeded", "succeeded")
	RecordRunResult(testPolicyOrders, testMetricsNamespace, "DrillOnlySucceeded", "succeeded")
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

func TestDrillCollector_DescribeCount(t *testing.T) {
	scheme := newTestScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	collector := NewDrillCollector(cl)

	ch := make(chan *prometheus.Desc, 16)
	collector.Describe(ch)
	close(ch)

	var count int
	for range ch {
		count++
	}
	if count != 10 {
		t.Fatalf("Describe emitted %d descriptors, want 10", count)
	}
}

func TestDrillCollector_ScheduleMetrics(t *testing.T) {
	createdDec15 := metav1.NewTime(time.Date(2025, time.December, 15, 0, 0, 0, 0, time.UTC))
	createdJan1 := metav1.NewTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	createdJan2Early := metav1.NewTime(time.Date(2026, time.January, 2, 1, 0, 0, 0, time.UTC))

	friJan2At0500 := metav1.NewTime(time.Date(2026, time.January, 2, 5, 0, 0, 0, time.UTC))
	friJan2At0510 := metav1.NewTime(time.Date(2026, time.January, 2, 5, 10, 0, 0, time.UTC))
	satJan3At0500 := metav1.NewTime(time.Date(2026, time.January, 3, 5, 0, 0, 0, time.UTC))
	monJan5At0500 := metav1.NewTime(time.Date(2026, time.January, 5, 5, 0, 0, 0, time.UTC))
	friJan9At0500 := metav1.NewTime(time.Date(2026, time.January, 9, 5, 0, 0, 0, time.UTC))
	resumedJan10At1400 := metav1.NewTime(time.Date(2026, time.January, 10, 14, 0, 0, 0, time.UTC))
	sunJan11At0500 := metav1.NewTime(time.Date(2026, time.January, 11, 5, 0, 0, 0, time.UTC))

	jan1Success := metav1.NewTime(time.Date(2026, time.January, 1, 5, 5, 0, 0, time.UTC))
	feb1Sched := metav1.NewTime(time.Date(2026, time.February, 1, 5, 0, 0, 0, time.UTC))
	feb1Success := metav1.NewTime(time.Date(2026, time.February, 1, 7, 30, 0, 0, time.UTC))
	mar1Sched := metav1.NewTime(time.Date(2026, time.March, 1, 5, 0, 0, 0, time.UTC))

	tests := []struct {
		name              string
		policy            *v1alpha1.RecoveryPolicy
		wantMetrics       ScheduleMetrics
		wantCollectorText string
	}{
		{
			name: "daily schedule emits 86400s interval and next timestamps even without LastDrill",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan2Early,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: testDailySchedule,
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 86400,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(friJan2At0500.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(friJan2At0500.Unix()),
				HasNextDue:              true,
			},
			wantCollectorText: `
# HELP cnpg_mint_policy_expected_interval_seconds Expected interval in seconds between scheduled DR drills for the RecoveryPolicy.
# TYPE cnpg_mint_policy_expected_interval_seconds gauge
cnpg_mint_policy_expected_interval_seconds{policy="orders-db",policy_namespace="quarantine"} 86400
# HELP cnpg_mint_policy_next_due_timestamp_seconds Unix timestamp in seconds when the next successful DR drill is due for an active RecoveryPolicy.
# TYPE cnpg_mint_policy_next_due_timestamp_seconds gauge
cnpg_mint_policy_next_due_timestamp_seconds{policy="orders-db",policy_namespace="quarantine"} 1.76733e+09
# HELP cnpg_mint_policy_next_schedule_timestamp_seconds Unix timestamp in seconds of the next scheduled RecoveryRun for an active RecoveryPolicy.
# TYPE cnpg_mint_policy_next_schedule_timestamp_seconds gauge
cnpg_mint_policy_next_schedule_timestamp_seconds{policy="orders-db",policy_namespace="quarantine"} 1.76733e+09
`,
		},
		{
			name: "weekly schedule emits 604800s interval",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan1,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: "0 5 * * 5",
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &friJan2At0500,
					NextScheduleTime:  &friJan9At0500,
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &friJan2At0510,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 604800,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(friJan9At0500.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(friJan9At0500.Unix()),
				HasNextDue:              true,
			},
		},
		{
			name: "weekday schedule on Friday spans weekend (259200s)",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan1,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: "0 5 * * 1-5",
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &friJan2At0500,
					NextScheduleTime:  &monJan5At0500,
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &friJan2At0510,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 259200,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(monJan5At0500.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(monJan5At0500.Unix()),
				HasNextDue:              true,
			},
		},
		{
			name: "monthly Jan 1 to Feb 1 in-flight drill keeps next_due anchored at Feb 1 05:00",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdDec15,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: testMonthlySchedule,
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &feb1Sched,
					NextScheduleTime:  &mar1Sched,
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &jan1Success,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 28 * 86400,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(mar1Sched.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(feb1Sched.Unix()),
				HasNextDue:              true,
			},
		},
		{
			name: "monthly Feb 1 completed drill advances next_due to Mar 1 05:00",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdDec15,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: testMonthlySchedule,
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &feb1Sched,
					NextScheduleTime:  &mar1Sched,
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &feb1Success,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 28 * 86400,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(mar1Sched.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(mar1Sched.Unix()),
				HasNextDue:              true,
			},
		},
		{
			name: "resumed policy advances next_due past suspension gap via Suspended=False transition",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan1,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: testDailySchedule,
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &friJan2At0500,
					NextScheduleTime:  &sunJan11At0500,
					Conditions: []metav1.Condition{
						{
							Type:               conditionSuspended,
							Status:             metav1.ConditionFalse,
							LastTransitionTime: resumedJan10At1400,
						},
					},
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &friJan2At0510,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 86400,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(sunJan11At0500.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(sunJan11At0500.Unix()),
				HasNextDue:              true,
			},
		},
		{
			name: "fallback next_schedule uses LastScheduledTime when NextScheduleTime is unset",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan1,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: testDailySchedule,
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &friJan2At0500,
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &friJan2At0510,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 86400,
				HasExpectedInterval:     true,
				NextScheduleTimestamp:   float64(satJan3At0500.Unix()),
				HasNextSchedule:         true,
				NextDueTimestamp:        float64(satJan3At0500.Unix()),
				HasNextDue:              true,
			},
		},
		{
			name: "suspended policy emits expected_interval while omitting next_schedule and next_due",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan1,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: testDailySchedule,
					Suspend:  true,
				},
				Status: v1alpha1.RecoveryPolicyStatus{
					LastScheduledTime: &friJan2At0500,
					LastDrill: &v1alpha1.DrillSummary{
						Passed:        true,
						LastSuccessAt: &friJan2At0510,
					},
				},
			},
			wantMetrics: ScheduleMetrics{
				ExpectedIntervalSeconds: 86400,
				HasExpectedInterval:     true,
				HasNextSchedule:         false,
				HasNextDue:              false,
			},
			wantCollectorText: `
# HELP cnpg_mint_policy_expected_interval_seconds Expected interval in seconds between scheduled DR drills for the RecoveryPolicy.
# TYPE cnpg_mint_policy_expected_interval_seconds gauge
cnpg_mint_policy_expected_interval_seconds{policy="orders-db",policy_namespace="quarantine"} 86400
`,
		},
		{
			name: "invalid cron expression omits all three schedule gauges",
			policy: &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:              testPolicyOrders,
					Namespace:         testMetricsNamespace,
					CreationTimestamp: createdJan1,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: "invalid cron expr",
				},
			},
			wantMetrics:       ScheduleMetrics{},
			wantCollectorText: "",
		},
	}

	scheduleMetricNames := []string{
		"cnpg_mint_policy_expected_interval_seconds",
		"cnpg_mint_policy_next_schedule_timestamp_seconds",
		"cnpg_mint_policy_next_due_timestamp_seconds",
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ComputeScheduleMetrics(tc.policy)
			if got != tc.wantMetrics {
				t.Fatalf("ComputeScheduleMetrics() = %+v, want %+v", got, tc.wantMetrics)
			}

			scheme := newTestScheme(t)
			cl := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tc.policy).
				Build()

			reg := prometheus.NewRegistry()
			collector := NewDrillCollector(cl)
			if err := reg.Register(collector); err != nil {
				t.Fatalf("failed to register DrillCollector: %v", err)
			}

			wantSeriesCount := 0
			if tc.wantMetrics.HasExpectedInterval {
				wantSeriesCount++
			}
			if tc.wantMetrics.HasNextSchedule {
				wantSeriesCount++
			}
			if tc.wantMetrics.HasNextDue {
				wantSeriesCount++
			}
			if gotCount := testutil.CollectAndCount(collector, scheduleMetricNames...); gotCount != wantSeriesCount {
				t.Fatalf("schedule metric series count = %d, want %d", gotCount, wantSeriesCount)
			}

			if tc.wantCollectorText != "" || wantSeriesCount == 0 {
				if err := testutil.GatherAndCompare(
					reg,
					strings.NewReader(tc.wantCollectorText),
					scheduleMetricNames...,
				); err != nil {
					t.Fatalf("schedule metrics mismatch:\n%v", err)
				}
			}
		})
	}
}

func TestComputeScheduleMetrics_NilAndZeroTimestamps(t *testing.T) {
	if got := ComputeScheduleMetrics(nil); got != (ScheduleMetrics{}) {
		t.Fatalf("ComputeScheduleMetrics(nil) = %+v, want zero ScheduleMetrics", got)
	}

	// Zero CreationTimestamp and no status timestamps: expected_interval falls back to Unix epoch anchor,
	// while next_schedule and next_due are omitted because no base timestamp exists.
	got := ComputeScheduleMetrics(&v1alpha1.RecoveryPolicy{
		Spec: v1alpha1.RecoveryPolicySpec{
			Schedule: testDailySchedule,
		},
	})
	want := ScheduleMetrics{
		ExpectedIntervalSeconds: 86400,
		HasExpectedInterval:     true,
		HasNextSchedule:         false,
		HasNextDue:              false,
	}
	if got != want {
		t.Fatalf("ComputeScheduleMetrics(zero timestamps) = %+v, want %+v", got, want)
	}
}
