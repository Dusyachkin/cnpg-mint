package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const (
	collectTimeout         = 5 * time.Second
	conditionScheduleValid = "ScheduleValid"
)

// RunsTotal counts completed RecoveryRun transitions by policy, policy_namespace, phase, and result.
var RunsTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "cnpg_mint_runs_total",
		Help: "Total number of RecoveryRun completions partitioned by policy, policy_namespace, phase, and result.",
	},
	[]string{"policy", "policy_namespace", "phase", "result"},
)

// RecordRunResult increments cnpg_mint_runs_total for the given policy, policy_namespace, phase, and result.
func RecordRunResult(policy, policyNamespace, phase, result string) {
	RunsTotal.WithLabelValues(policy, policyNamespace, phase, result).Inc()
}

// DrillCollector is a custom prometheus.Collector that reads RecoveryPolicy objects from
// the controller-runtime informer cache on every scrape so deleted policies leave no stale series.
type DrillCollector struct {
	reader client.Reader

	drillStatusDesc            *prometheus.Desc
	drillLastSuccessDesc       *prometheus.Desc
	drillRTODesc               *prometheus.Desc
	drillRPODesc               *prometheus.Desc
	policyScheduleValidDesc    *prometheus.Desc
	policySuspendedDesc        *prometheus.Desc
	policyCreatedDesc          *prometheus.Desc
	policyExpectedIntervalDesc *prometheus.Desc
	policyNextScheduleDesc     *prometheus.Desc
	policyNextDueDesc          *prometheus.Desc
}

// NewDrillCollector creates a DrillCollector backed by the provided client.Reader.
func NewDrillCollector(reader client.Reader) *DrillCollector {
	labels := []string{"policy", "policy_namespace"}
	return &DrillCollector{
		reader: reader,
		drillStatusDesc: prometheus.NewDesc(
			"cnpg_mint_drill_status",
			"Result of the latest DR drill (1 = passed, 0 = failed).",
			labels,
			nil,
		),
		drillLastSuccessDesc: prometheus.NewDesc(
			"cnpg_mint_drill_last_success_timestamp_seconds",
			"Unix timestamp in seconds of the last successful DR drill.",
			labels,
			nil,
		),
		drillRTODesc: prometheus.NewDesc(
			"cnpg_mint_drill_rto_seconds",
			"Measured Recovery Time Objective (RTO) in seconds of the latest DR drill.",
			labels,
			nil,
		),
		drillRPODesc: prometheus.NewDesc(
			"cnpg_mint_drill_rpo_seconds",
			"Measured technical Recovery Point Objective (RPO) in seconds of the latest DR drill.",
			labels,
			nil,
		),
		policyScheduleValidDesc: prometheus.NewDesc(
			"cnpg_mint_policy_schedule_valid",
			"Whether the RecoveryPolicy cron schedule is valid (1 = valid, 0 = invalid).",
			labels,
			nil,
		),
		policySuspendedDesc: prometheus.NewDesc(
			"cnpg_mint_policy_suspended",
			"Whether the RecoveryPolicy is suspended (1 = suspended, 0 = active).",
			labels,
			nil,
		),
		policyCreatedDesc: prometheus.NewDesc(
			"cnpg_mint_policy_created_timestamp_seconds",
			"Unix timestamp in seconds when the RecoveryPolicy was created.",
			labels,
			nil,
		),
		policyExpectedIntervalDesc: prometheus.NewDesc(
			"cnpg_mint_policy_expected_interval_seconds",
			"Expected interval in seconds between scheduled DR drills for the RecoveryPolicy.",
			labels,
			nil,
		),
		policyNextScheduleDesc: prometheus.NewDesc(
			"cnpg_mint_policy_next_schedule_timestamp_seconds",
			"Unix timestamp in seconds of the next scheduled RecoveryRun for an active RecoveryPolicy.",
			labels,
			nil,
		),
		policyNextDueDesc: prometheus.NewDesc(
			"cnpg_mint_policy_next_due_timestamp_seconds",
			"Unix timestamp in seconds when the next successful DR drill is due for an active RecoveryPolicy.",
			labels,
			nil,
		),
	}
}

// Describe sends all metric descriptors to the provided channel.
func (c *DrillCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.drillStatusDesc
	ch <- c.drillLastSuccessDesc
	ch <- c.drillRTODesc
	ch <- c.drillRPODesc
	ch <- c.policyScheduleValidDesc
	ch <- c.policySuspendedDesc
	ch <- c.policyCreatedDesc
	ch <- c.policyExpectedIntervalDesc
	ch <- c.policyNextScheduleDesc
	ch <- c.policyNextDueDesc
}

// Collect lists all RecoveryPolicy resources from the cache and emits policy-level gauges
// for every policy plus drill gauges for policies that have a non-nil Status.LastDrill.
func (c *DrillCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), collectTimeout)
	defer cancel()

	var policies v1alpha1.RecoveryPolicyList
	if err := c.reader.List(ctx, &policies); err != nil {
		return
	}

	for i := range policies.Items {
		policy := &policies.Items[i]

		if cond := meta.FindStatusCondition(policy.Status.Conditions, conditionScheduleValid); cond != nil {
			scheduleValidVal := 0.0
			if cond.Status == metav1.ConditionTrue {
				scheduleValidVal = 1.0
			}
			ch <- prometheus.MustNewConstMetric(
				c.policyScheduleValidDesc,
				prometheus.GaugeValue,
				scheduleValidVal,
				policy.Name,
				policy.Namespace,
			)
		}

		suspendedVal := 0.0
		if policy.Spec.Suspend {
			suspendedVal = 1.0
		}
		ch <- prometheus.MustNewConstMetric(
			c.policySuspendedDesc,
			prometheus.GaugeValue,
			suspendedVal,
			policy.Name,
			policy.Namespace,
		)

		if !policy.CreationTimestamp.IsZero() {
			ch <- prometheus.MustNewConstMetric(
				c.policyCreatedDesc,
				prometheus.GaugeValue,
				float64(policy.CreationTimestamp.Unix()),
				policy.Name,
				policy.Namespace,
			)
		}

		schedMetrics := ComputeScheduleMetrics(policy)
		if schedMetrics.HasExpectedInterval {
			ch <- prometheus.MustNewConstMetric(
				c.policyExpectedIntervalDesc,
				prometheus.GaugeValue,
				schedMetrics.ExpectedIntervalSeconds,
				policy.Name,
				policy.Namespace,
			)
		}
		if schedMetrics.HasNextSchedule {
			ch <- prometheus.MustNewConstMetric(
				c.policyNextScheduleDesc,
				prometheus.GaugeValue,
				schedMetrics.NextScheduleTimestamp,
				policy.Name,
				policy.Namespace,
			)
		}
		if schedMetrics.HasNextDue {
			ch <- prometheus.MustNewConstMetric(
				c.policyNextDueDesc,
				prometheus.GaugeValue,
				schedMetrics.NextDueTimestamp,
				policy.Name,
				policy.Namespace,
			)
		}

		drill := policy.Status.LastDrill
		if drill == nil {
			continue
		}

		statusVal := 0.0
		if drill.Passed {
			statusVal = 1.0
		}
		ch <- prometheus.MustNewConstMetric(
			c.drillStatusDesc,
			prometheus.GaugeValue,
			statusVal,
			policy.Name,
			policy.Namespace,
		)

		if drill.LastSuccessAt != nil && !drill.LastSuccessAt.IsZero() {
			ch <- prometheus.MustNewConstMetric(
				c.drillLastSuccessDesc,
				prometheus.GaugeValue,
				float64(drill.LastSuccessAt.Unix()),
				policy.Name,
				policy.Namespace,
			)
		}

		if drill.RTOSeconds != nil {
			ch <- prometheus.MustNewConstMetric(
				c.drillRTODesc,
				prometheus.GaugeValue,
				float64(*drill.RTOSeconds),
				policy.Name,
				policy.Namespace,
			)
		}

		if drill.RPOSeconds != nil {
			ch <- prometheus.MustNewConstMetric(
				c.drillRPODesc,
				prometheus.GaugeValue,
				float64(*drill.RPOSeconds),
				policy.Name,
				policy.Namespace,
			)
		}
	}
}
