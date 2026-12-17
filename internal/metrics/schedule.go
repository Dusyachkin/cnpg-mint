package metrics

import (
	"time"

	"github.com/robfig/cron/v3"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const conditionSuspended = "Suspended"

var scheduleParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// ScheduleMetrics holds schedule-derived Prometheus gauge values for a RecoveryPolicy.
type ScheduleMetrics struct {
	ExpectedIntervalSeconds float64
	HasExpectedInterval     bool
	NextScheduleTimestamp   float64
	HasNextSchedule         bool
	NextDueTimestamp        float64
	HasNextDue              bool
}

// ComputeScheduleMetrics computes schedule-derived Prometheus gauge values in UTC for a RecoveryPolicy.
func ComputeScheduleMetrics(policy *v1alpha1.RecoveryPolicy) ScheduleMetrics {
	if policy == nil {
		return ScheduleMetrics{}
	}

	sched, err := scheduleParser.Parse(policy.Spec.Schedule)
	if err != nil {
		return ScheduleMetrics{}
	}

	dueBase := computeDueBase(policy)

	var out ScheduleMetrics
	out.ExpectedIntervalSeconds, out.HasExpectedInterval = computeExpectedInterval(sched, policy, dueBase)

	if policy.Spec.Suspend {
		return out
	}

	out.NextScheduleTimestamp, out.HasNextSchedule = computeNextScheduleTimestamp(sched, policy)
	if !dueBase.IsZero() {
		if nextDue := sched.Next(dueBase).UTC(); !nextDue.IsZero() {
			out.NextDueTimestamp = float64(nextDue.Unix())
			out.HasNextDue = true
		}
	}

	return out
}

func computeDueBase(policy *v1alpha1.RecoveryPolicy) time.Time {
	dueBase := policy.CreationTimestamp.UTC()
	if policy.Status.LastDrill != nil &&
		policy.Status.LastDrill.LastSuccessAt != nil &&
		!policy.Status.LastDrill.LastSuccessAt.IsZero() {
		if t := policy.Status.LastDrill.LastSuccessAt.UTC(); t.After(dueBase) {
			dueBase = t
		}
	}
	if cond := meta.FindStatusCondition(policy.Status.Conditions, conditionSuspended); cond != nil &&
		cond.Status == metav1.ConditionFalse &&
		!cond.LastTransitionTime.IsZero() {
		if t := cond.LastTransitionTime.UTC(); t.After(dueBase) {
			dueBase = t
		}
	}
	return dueBase
}

func computeExpectedInterval(
	sched cron.Schedule,
	policy *v1alpha1.RecoveryPolicy,
	dueBase time.Time,
) (float64, bool) {
	if policy.Status.LastScheduledTime != nil && !policy.Status.LastScheduledTime.IsZero() {
		t0 := policy.Status.LastScheduledTime.UTC()
		t1 := sched.Next(t0).UTC()
		if !t1.IsZero() && t1.After(t0) {
			return t1.Sub(t0).Seconds(), true
		}
		return 0, false
	}

	anchor := dueBase
	if anchor.IsZero() {
		anchor = time.Unix(0, 0).UTC()
	}
	t1 := sched.Next(anchor).UTC()
	if t1.IsZero() {
		return 0, false
	}
	t2 := sched.Next(t1).UTC()
	if !t2.IsZero() && t2.After(t1) {
		return t2.Sub(t1).Seconds(), true
	}
	return 0, false
}

func computeNextScheduleTimestamp(sched cron.Schedule, policy *v1alpha1.RecoveryPolicy) (float64, bool) {
	if policy.Status.NextScheduleTime != nil && !policy.Status.NextScheduleTime.IsZero() {
		return float64(policy.Status.NextScheduleTime.Unix()), true
	}

	schedBase := policy.CreationTimestamp.UTC()
	if policy.Status.LastScheduledTime != nil && !policy.Status.LastScheduledTime.IsZero() {
		schedBase = policy.Status.LastScheduledTime.UTC()
	}
	if schedBase.IsZero() {
		return 0, false
	}
	next := sched.Next(schedBase).UTC()
	if next.IsZero() {
		return 0, false
	}
	return float64(next.Unix()), true
}
