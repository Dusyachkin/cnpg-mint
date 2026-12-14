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
	Scheme *runtime.Scheme
	Clock  func() time.Time
}

// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoverypolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoverypolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoverypolicies/finalizers,verbs=update
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns,verbs=get;list;watch;create;delete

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

	var policyRuns []v1alpha1.RecoveryRun
	hasActiveRun := false
	for i := range allRuns.Items {
		run := allRuns.Items[i]
		if run.Spec.PolicyRef.Name != policy.Name {
			continue
		}
		policyRuns = append(policyRuns, run)
		if !run.Status.Phase.IsTerminal() {
			hasActiveRun = true
		}
	}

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
	if err := r.pruneHistory(ctx, &policy, policyRuns, now); err != nil {
		log.Error(err, "Failed to prune RecoveryRun history", "policy", policy.Name)
		return ctrl.Result{}, err
	}

	// Parse 5-field UTC cron schedule.
	sched, err := cronParser.Parse(policy.Spec.Schedule)
	if err != nil {
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionScheduleValid,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: policy.Generation,
			Reason:             "InvalidSchedule",
			Message:            fmt.Sprintf("Invalid cron schedule: %v", err),
		})
		return r.finishStatusUpdate(ctx, &policy, originalStatus, ctrl.Result{})
	}

	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type:               conditionScheduleValid,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: policy.Generation,
		Reason:             "ValidSchedule",
		Message:            "Cron schedule is valid",
	})

	if syncSuspendCondition(&policy, now) {
		return r.finishStatusUpdate(ctx, &policy, originalStatus, ctrl.Result{})
	}

	nextScheduled, err := r.scheduleNextRun(ctx, &policy, sched, now, hasActiveRun)
	if err != nil {
		return ctrl.Result{}, err
	}

	result := ctrl.Result{}
	if !nextScheduled.IsZero() {
		result.RequeueAfter = max(nextScheduled.Sub(now), time.Second)
	}
	return r.finishStatusUpdate(ctx, &policy, originalStatus, result)
}

func syncSuspendCondition(policy *v1alpha1.RecoveryPolicy, now time.Time) bool {
	prevSuspended := meta.FindStatusCondition(policy.Status.Conditions, conditionPolicySuspended)
	if policy.Spec.Suspend {
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type:               conditionPolicySuspended,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: policy.Generation,
			Reason:             "PolicySuspended",
			Message:            "Policy scheduling is suspended",
		})
		if prevSuspended == nil || prevSuspended.Status != metav1.ConditionTrue ||
			policy.Status.LastScheduledTime == nil || policy.Status.LastScheduledTime.IsZero() {
			nowSec := now.Truncate(time.Second)
			if policy.Status.LastScheduledTime == nil || policy.Status.LastScheduledTime.IsZero() || policy.Status.LastScheduledTime.UTC().Before(nowSec) {
				policy.Status.LastScheduledTime = &metav1.Time{Time: nowSec}
			}
		}
		return true
	}

	if prevSuspended != nil && prevSuspended.Status == metav1.ConditionTrue {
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
) (time.Time, error) {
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
		return time.Time{}, nil
	}

	if nextRun.After(now) {
		return nextRun, nil
	}

	if windowStart := now.Add(-missedScheduleWindow); nextRun.Before(windowStart) {
		candidate := sched.Next(windowStart).UTC()
		if candidate.IsZero() || candidate.After(now) {
			log.Info("Skipped stale missed cron schedule outside schedule window",
				"policy", policy.Name,
				"nextDue", nextRun.Format(time.RFC3339),
				"windowStart", windowStart.Format(time.RFC3339))
			policy.Status.LastScheduledTime = &metav1.Time{Time: now}
			return sched.Next(now).UTC(), nil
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
		return sched.Next(slot).UTC(), nil
	}

	if err := r.createScheduledRun(ctx, policy, slot); err != nil {
		return time.Time{}, err
	}
	policy.Status.LastScheduledTime = &metav1.Time{Time: slot}
	return sched.Next(slot).UTC(), nil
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
) (ctrl.Result, error) {
	conflicted, err := r.updateStatusIfChanged(ctx, policy, original)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflicted {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return nextResult, nil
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
		if !run.Status.Phase.IsTerminal() {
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
) error {
	var succeeded []v1alpha1.RecoveryRun
	var failed []v1alpha1.RecoveryRun

	for i := range runs {
		run := runs[i]
		if !run.DeletionTimestamp.IsZero() {
			continue
		}
		if run.Status.Phase.IsSucceeded() {
			succeeded = append(succeeded, run)
			continue
		}
		if run.Status.Phase == v1alpha1.RecoveryRunPhaseFailed {
			if run.Status.RetainUntil != nil && now.Before(run.Status.RetainUntil.Time) {
				continue
			}
			failed = append(failed, run)
		}
	}

	succLimit := int(policy.Spec.HistoryLimit.GetSuccessfulHistoryLimit())
	failLimit := int(policy.Spec.HistoryLimit.GetFailedHistoryLimit())

	if err := r.deleteExcessRuns(ctx, succeeded, succLimit); err != nil {
		return err
	}
	return r.deleteExcessRuns(ctx, failed, failLimit)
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
