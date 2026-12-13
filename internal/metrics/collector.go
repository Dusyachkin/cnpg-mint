package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const collectTimeout = 5 * time.Second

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

	drillStatusDesc      *prometheus.Desc
	drillLastSuccessDesc *prometheus.Desc
	drillRTODesc         *prometheus.Desc
	drillRPODesc         *prometheus.Desc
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
	}
}

// Describe sends all metric descriptors to the provided channel.
func (c *DrillCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.drillStatusDesc
	ch <- c.drillLastSuccessDesc
	ch <- c.drillRTODesc
	ch <- c.drillRPODesc
}

// Collect lists all RecoveryPolicy resources from the cache and emits gauge metrics
// for policies that have a non-nil Status.LastDrill.
func (c *DrillCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), collectTimeout)
	defer cancel()

	var policies v1alpha1.RecoveryPolicyList
	if err := c.reader.List(ctx, &policies); err != nil {
		return
	}

	for i := range policies.Items {
		policy := &policies.Items[i]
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
