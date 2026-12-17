package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/robfig/cron/v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	conditionScheduleValid   = "ScheduleValid"
	conditionPolicySuspended = "Suspended"
	missedScheduleWindow     = 2 * time.Hour
)

var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// RecoveryPolicyReconciler reconciles a RecoveryPolicy object.
type RecoveryPolicyReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
	Clock    func() time.Time
}

// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoverypolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoverypolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoverypolicies/finalizers,verbs=update
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=events.k8s.io,namespace=cnpg-mint-quarantine,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",namespace=cnpg-mint-quarantine,resources=events,verbs=create;patch

// Reconcile reconciles a RecoveryPolicy resource: validates its cron schedule,
// synchronizes Status.LastDrill from completed RecoveryRuns, prunes old history,
// and schedules new RecoveryRuns when due.
func (r *RecoveryPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var policy v1alpha1.RecoveryPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !policy.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	now := r.now().UTC()
	originalStatus := policy.Status.DeepCopy()
	policy.Status.ObservedGeneration = policy.Generation

	// List all RecoveryRuns in this namespace belonging to this policy.
	var allRuns v1alpha1.RecoveryRunList
	if err := r.List(ctx, &allRuns, client.InNamespace(policy.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	policyRuns, hasActiveRun := filterPolicyRuns(allRuns.Items, policy.Name)

	// Sync and persist Status.LastDrill BEFORE pruning so the latest result is never lost even if historyLimit is 0.
	syncLastDrill(&policy, policyRuns)
	conflicted, err := r.updateStatusIfChanged(ctx, &policy, originalStatus)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflicted {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	originalStatus = policy.Status.DeepCopy()

	// Prune old terminal RecoveryRuns beyond configured history limits.
	earliestRetainExpiry, err := r.pruneHistory(ctx, &policy, policyRuns, now)
	if err != nil {
		log.Error(err, "Failed to prune RecoveryRun history", "policy", policy.Name)
		return ctrl.Result{}, err
	}
	baseResult := resultWithRetainExpiry(ctrl.Result{}, earliestRetainExpiry, now)

	// Parse 5-field UTC cron schedule.
	sched, err := cronParser.Parse(policy.Spec.Schedule)
	if err != nil {
		policy.Status.NextScheduleTime = nil
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionScheduleValid,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: policy.Generation,
			Reason:             "InvalidSchedule",
			Message:            fmt.Sprintf("Invalid cron schedule: %v", err),
		})
		return r.finishStatusUpdate(ctx, &policy, originalStatus, baseResult, nil)
	}

	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type:               conditionScheduleValid,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: policy.Generation,
		Reason:             "ValidSchedule",
		Message:            "Cron schedule is valid",
	})

	if syncSuspendCondition(&policy, now) {
		policy.Status.NextScheduleTime = nil
		return r.finishStatusUpdate(ctx, &policy, originalStatus, baseResult, nil)
	}

	nextScheduled, skippedSlot, err := r.scheduleNextRun(ctx, &policy, sched, now, hasActiveRun)
	if err != nil {
		return ctrl.Result{}, err
	}

	result := baseResult
	if nextScheduled.IsZero() {
		policy.Status.NextScheduleTime = nil
	} else {
		t := nextScheduled.UTC()
		policy.Status.NextScheduleTime = &metav1.Time{Time: t}
		result = minRequeueResult(result, max(nextScheduled.Sub(now), time.Second))
	}
	return r.finishStatusUpdate(ctx, &policy, originalStatus, result, skippedSlot)
}

func filterPolicyRuns(allRuns []v1alpha1.RecoveryRun, policyName string) ([]v1alpha1.RecoveryRun, bool) {
	var policyRuns []v1alpha1.RecoveryRun
	hasActiveRun := false
	for i := range allRuns {
		run := allRuns[i]
		if run.Spec.PolicyRef.Name != policyName {
			continue
		}
		policyRuns = append(policyRuns, run)
		if !run.Status.Phase.IsTerminal() {
			hasActiveRun = true
		}
	}
	return policyRuns, hasActiveRun
}

func resultWithRetainExpiry(res ctrl.Result, earliestExpiry, now time.Time) ctrl.Result {
	if earliestExpiry.IsZero() {
		return res
	}
	return minRequeueResult(res, max(earliestExpiry.Sub(now), time.Second))
}

func minRequeueResult(res ctrl.Result, d time.Duration) ctrl.Result {
	if d <= 0 {
		return res
	}
	if res.RequeueAfter <= 0 || d < res.RequeueAfter {
		res.RequeueAfter = d
	}
	return res
}

func syncSuspendCondition(policy *v1alpha1.RecoveryPolicy, now time.Time) bool {
	wasSuspended := meta.IsStatusConditionTrue(policy.Status.Conditions, conditionPolicySuspended)
	if policy.Spec.Suspend {
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionPolicySuspended,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: policy.Generation,
			Reason:             "PolicySuspended",
			Message:            "Policy scheduling is suspended",
		})
		if !wasSuspended || policy.Status.LastScheduledTime == nil || policy.Status.LastScheduledTime.IsZero() {
			nowSec := now.Truncate(time.Second)
			if policy.Status.LastScheduledTime == nil || policy.Status.LastScheduledTime.IsZero() || policy.Status.LastScheduledTime.UTC().Before(nowSec) {
				policy.Status.LastScheduledTime = &metav1.Time{Time: nowSec}
			}
		}
		return true
	}

	if wasSuspended {
		policy.Status.LastScheduledTime = &metav1.Time{Time: now.Truncate(time.Second)}
	}
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type:               conditionPolicySuspended,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: policy.Generation,
		Reason:             "PolicyActive",
		Message:            "Policy scheduling is active",
	})
	return false
}

func (r *RecoveryPolicyReconciler) scheduleNextRun(
	ctx context.Context,
	policy *v1alpha1.RecoveryPolicy,
	sched cron.Schedule,
	now time.Time,
	hasActiveRun bool,
) (time.Time, *time.Time, error) {
	log := logf.FromContext(ctx)

	// Compute next scheduled slot from LastScheduledTime or CreationTimestamp.
	base := policy.CreationTimestamp.UTC()
	if policy.Status.LastScheduledTime != nil && !policy.Status.LastScheduledTime.IsZero() {
		base = policy.Status.LastScheduledTime.UTC()
	}
	if base.IsZero() {
		base = now
	}

	nextRun := sched.Next(base).UTC()
	if nextRun.IsZero() {
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionScheduleValid,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: policy.Generation,
			Reason:             "UnsatisfiableSchedule",
			Message:            "Cron schedule has no upcoming execution time",
		})
		return time.Time{}, nil, nil
	}

	if nextRun.After(now) {
		return nextRun, nil, nil
	}

	if windowStart := now.Add(-missedScheduleWindow); nextRun.Before(windowStart) {
		candidate := sched.Next(windowStart).UTC()
		if candidate.IsZero() || candidate.After(now) {
			log.Info("Skipped stale missed cron schedule outside schedule window",
				"policy", policy.Name,
				"nextDue", nextRun.Format(time.RFC3339),
				"windowStart", windowStart.Format(time.RFC3339))
			policy.Status.LastScheduledTime = &metav1.Time{Time: now}
			return sched.Next(now).UTC(), nil, nil
		}
		nextRun = candidate
	}

	// Advance to the latest due slot <= now to avoid a catch-up storm after downtime.
	slot := nextRun
	for {
		candidate := sched.Next(slot).UTC()
		if candidate.IsZero() || !candidate.After(slot) || candidate.After(now) {
			break
		}
		slot = candidate
	}

	concPolicy := policy.Spec.ConcurrencyPolicy
	if concPolicy == "" {
		concPolicy = v1alpha1.ForbidConcurrent
	}

	if concPolicy == v1alpha1.ForbidConcurrent && hasActiveRun {
		log.Info("Skipping scheduled RecoveryRun because an active run already exists",
			"policy", policy.Name, "slot", slot.Format(time.RFC3339))
		policy.Status.LastScheduledTime = &metav1.Time{Time: slot}
		skipped := slot
		return sched.Next(slot).UTC(), &skipped, nil
	}

	if err := r.createScheduledRun(ctx, policy, slot); err != nil {
		return time.Time{}, nil, err
	}
	policy.Status.LastScheduledTime = &metav1.Time{Time: slot}
	return sched.Next(slot).UTC(), nil, nil
}

func (r *RecoveryPolicyReconciler) createScheduledRun(
	ctx context.Context,
	policy *v1alpha1.RecoveryPolicy,
	slot time.Time,
) error {
	log := logf.FromContext(ctx)
	runName := naming.CronRunName(policy.Name, slot)
	newRun := &v1alpha1.RecoveryRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:      runName,
			Namespace: policy.Namespace,
			Labels: map[string]string{
				naming.LabelPolicy: policy.Name,
			},
		},
		Spec: v1alpha1.RecoveryRunSpec{
			PolicyRef: corev1.LocalObjectReference{
				Name: policy.Name,
			},
		},
	}
	if err := ctrl.SetControllerReference(policy, newRun, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, newRun); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			log.Error(err, "Failed to create scheduled RecoveryRun", "policy", policy.Name, "run", runName)
			return err
		}
		var existing v1alpha1.RecoveryRun
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: policy.Namespace, Name: runName}, &existing); getErr != nil {
			return getErr
		}
		if existing.Spec.PolicyRef.Name != policy.Name {
			return fmt.Errorf("scheduled RecoveryRun %q already owned by policy %q", runName, existing.Spec.PolicyRef.Name)
		}
		return nil
	}
	log.Info("Created scheduled RecoveryRun", "policy", policy.Name, "run", runName)
	recordEvent(r.Recorder, policy, newRun, corev1.EventTypeNormal, eventReasonRunScheduled, eventActionSchedule,
		"Scheduled RecoveryRun %s for slot %s", runName, slot.UTC().Format(time.RFC3339))
	return nil
}

func (r *RecoveryPolicyReconciler) now() time.Time {
	if r.Clock != nil {
		return r.Clock()
	}
	return time.Now()
}

func (r *RecoveryPolicyReconciler) finishStatusUpdate(
	ctx context.Context,
	policy *v1alpha1.RecoveryPolicy,
	original *v1alpha1.RecoveryPolicyStatus,
	nextResult ctrl.Result,
	skippedSlot *time.Time,
) (ctrl.Result, error) {
	conflicted, err := r.updateStatusIfChanged(ctx, policy, original)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflicted {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	r.emitPolicyEvents(policy, original, skippedSlot)
	return nextResult, nil
}

func (r *RecoveryPolicyReconciler) emitPolicyEvents(
	policy *v1alpha1.RecoveryPolicy,
	original *v1alpha1.RecoveryPolicyStatus,
	skippedSlot *time.Time,
) {
	prevSched := meta.FindStatusCondition(original.Conditions, conditionScheduleValid)
	currSched := meta.FindStatusCondition(policy.Status.Conditions, conditionScheduleValid)
	if currSched != nil && currSched.Status == metav1.ConditionFalse &&
		(prevSched == nil || prevSched.Status != metav1.ConditionFalse ||
			prevSched.Reason != currSched.Reason || prevSched.Message != currSched.Message) {
		recordEvent(r.Recorder, policy, nil, corev1.EventTypeWarning,
			eventReasonInvalidSchedule, eventActionValidateSchedule, "%s", currSched.Message)
	}

	wasSuspended := meta.IsStatusConditionTrue(original.Conditions, conditionPolicySuspended)
	if !wasSuspended && policy.Spec.Suspend && meta.IsStatusConditionTrue(policy.Status.Conditions, conditionPolicySuspended) {
		recordEvent(r.Recorder, policy, nil, corev1.EventTypeNormal,
			eventReasonPolicySuspended, eventActionSuspend, "Policy scheduling is suspended")
	} else if wasSuspended && !policy.Spec.Suspend && meta.IsStatusConditionFalse(policy.Status.Conditions, conditionPolicySuspended) {
		recordEvent(r.Recorder, policy, nil, corev1.EventTypeNormal,
			eventReasonPolicyResumed, eventActionResume, "Policy scheduling resumed")
	}

	if skippedSlot != nil {
		recordEvent(r.Recorder, policy, nil, corev1.EventTypeNormal,
			eventReasonScheduleSkipped, eventActionSkipSchedule,
			"Skipped scheduled slot %s because an active RecoveryRun already exists",
			skippedSlot.UTC().Format(time.RFC3339))
	}
}

func (r *RecoveryPolicyReconciler) updateStatusIfChanged(
	ctx context.Context,
	policy *v1alpha1.RecoveryPolicy,
	original *v1alpha1.RecoveryPolicyStatus,
) (bool, error) {
	if equality.Semantic.DeepEqual(*original, policy.Status) {
		return false, nil
	}
	if err := r.Status().Update(ctx, policy); err != nil {
		if apierrors.IsConflict(err) {
			return true, nil
		}
		return false, err
	}
	return false, nil
}

func syncLastDrill(policy *v1alpha1.RecoveryPolicy, runs []v1alpha1.RecoveryRun) {
	var terminalRuns []v1alpha1.RecoveryRun
	var lastSuccessAt *metav1.Time

	if policy.Status.LastDrill != nil && policy.Status.LastDrill.LastSuccessAt != nil {
		lastSuccessAt = policy.Status.LastDrill.LastSuccessAt.DeepCopy()
	}

	for i := range runs {
		run := runs[i]
		if !run.Status.Phase.IsTerminal() || run.Spec.HasOverrides() {
			continue
		}
		terminalRuns = append(terminalRuns, run)

		if run.Status.Phase.IsSucceeded() {
			completed := runCompletedTime(&run)
			if lastSuccessAt == nil || completed.After(lastSuccessAt.Time) {
				lastSuccessAt = &metav1.Time{Time: completed}
			}
		}
	}

	if len(terminalRuns) == 0 {
		return
	}

	sortRunsNewestFirst(terminalRuns)
	latest := &terminalRuns[0]
	completed := runCompletedTime(latest)
	passed := latest.Status.Phase.IsSucceeded()

	summary := &v1alpha1.DrillSummary{
		RunName:       latest.Name,
		Passed:        passed,
		CompletedAt:   &metav1.Time{Time: completed},
		LastSuccessAt: lastSuccessAt,
		Message:       latest.Status.Message,
	}
	if latest.Status.Drill != nil {
		summary.RPOSource = latest.Status.Drill.RPOSource
		if latest.Status.Drill.RTOSeconds != nil {
			summary.RTOSeconds = new(*latest.Status.Drill.RTOSeconds)
		}
		if latest.Status.Drill.RPOSeconds != nil {
			summary.RPOSeconds = new(*latest.Status.Drill.RPOSeconds)
		}
		if latest.Status.Drill.Message != "" {
			summary.Message = latest.Status.Drill.Message
		}
	}

	policy.Status.LastDrill = summary
}

func (r *RecoveryPolicyReconciler) pruneHistory(
	ctx context.Context,
	policy *v1alpha1.RecoveryPolicy,
	runs []v1alpha1.RecoveryRun,
	now time.Time,
) (time.Time, error) {
	var stdSucceeded, stdFailed []v1alpha1.RecoveryRun
	var overrideSucceeded, overrideFailed []v1alpha1.RecoveryRun
	var earliestRetainExpiry time.Time

	for i := range runs {
		run := runs[i]
		if !run.DeletionTimestamp.IsZero() || !run.Status.Phase.IsTerminal() {
			continue
		}
		if run.Status.RetainUntil != nil && now.Before(run.Status.RetainUntil.Time) {
			expiry := run.Status.RetainUntil.UTC()
			if earliestRetainExpiry.IsZero() || expiry.Before(earliestRetainExpiry) {
				earliestRetainExpiry = expiry
			}
			continue
		}
		switch {
		case run.Status.Phase.IsSucceeded() && run.Spec.HasOverrides():
			overrideSucceeded = append(overrideSucceeded, run)
		case run.Status.Phase.IsSucceeded():
			stdSucceeded = append(stdSucceeded, run)
		case run.Status.Phase == v1alpha1.RecoveryRunPhaseFailed && run.Spec.HasOverrides():
			overrideFailed = append(overrideFailed, run)
		case run.Status.Phase == v1alpha1.RecoveryRunPhaseFailed:
			stdFailed = append(stdFailed, run)
		}
	}

	succLimit := int(policy.Spec.HistoryLimit.GetSuccessfulHistoryLimit())
	failLimit := int(policy.Spec.HistoryLimit.GetFailedHistoryLimit())

	type historyBucket struct {
		items []v1alpha1.RecoveryRun
		limit int
	}
	for _, b := range []historyBucket{
		{items: stdSucceeded, limit: succLimit},
		{items: stdFailed, limit: failLimit},
		{items: overrideSucceeded, limit: succLimit},
		{items: overrideFailed, limit: failLimit},
	} {
		if err := r.deleteExcessRuns(ctx, b.items, b.limit); err != nil {
			return time.Time{}, err
		}
	}
	return earliestRetainExpiry, nil
}

func (r *RecoveryPolicyReconciler) deleteExcessRuns(ctx context.Context, runs []v1alpha1.RecoveryRun, limit int) error {
	if limit < 0 {
		limit = 0
	}
	if len(runs) <= limit {
		return nil
	}
	sortRunsNewestFirst(runs)
	for i := limit; i < len(runs); i++ {
		if err := r.Delete(ctx, &runs[i]); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func runCompletedTime(run *v1alpha1.RecoveryRun) time.Time {
	if run.Status.CompletedAt != nil && !run.Status.CompletedAt.IsZero() {
		return run.Status.CompletedAt.UTC()
	}
	return run.CreationTimestamp.UTC()
}

func sortRunsNewestFirst(runs []v1alpha1.RecoveryRun) {
	slices.SortFunc(runs, func(a, b v1alpha1.RecoveryRun) int {
		if c := runCompletedTime(&b).Compare(runCompletedTime(&a)); c != 0 {
			return c
		}
		if c := b.CreationTimestamp.Compare(a.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(b.Name, a.Name)
	})
}

func mapRecoveryRunToPolicy(_ context.Context, obj client.Object) []reconcile.Request {
	run, ok := obj.(*v1alpha1.RecoveryRun)
	if !ok || run.Spec.PolicyRef.Name == "" {
		return nil
	}
	return []reconcile.Request{
		{
			NamespacedName: types.NamespacedName{
				Namespace: run.Namespace,
				Name:      run.Spec.PolicyRef.Name,
			},
		},
	}
}

// SetupWithManager sets up the controller with the Manager.
func (r *RecoveryPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.RecoveryPolicy{}).
		Watches(&v1alpha1.RecoveryRun{}, handler.EnqueueRequestsFromMapFunc(mapRecoveryRunToPolicy)).
		Named("recoverypolicy").
		Complete(r)
}
