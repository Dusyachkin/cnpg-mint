package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/cnpg"
	"github.com/Dusyachkin/cnpg-mint/internal/metrics"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/rpo"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

const (
	defaultWorkerImage      = "ghcr.io/dusyachkin/cnpg-mint-worker:latest"
	maxStatusMsgBytes       = 3500
	queuePollInterval       = 15 * time.Second
	activePollInterval      = 10 * time.Second
	cleanupPollInterval     = 5 * time.Second
	verifyContainerName     = "verify"
	postgresContainer       = "postgres"
	fullRecoveryJobRole     = "full-recovery"
	cnpgClusterLabel        = "cnpg.io/cluster"
	cnpgJobRoleLabel        = "cnpg.io/jobRole"
	jobNameLabel            = "job-name"
	recoveryTimeoutMsg      = "Recovery timeout exceeded"
	verifyTimeoutMsg        = "Verification timeout exceeded"
	totalTimeoutMsg         = "Total timeout exceeded"
	genericVerifyFailureMsg = "Verification Job failed without structured termination result"
)

// RecoveryRunReconciler reconciles a RecoveryRun object through its full DR drill lifecycle.
type RecoveryRunReconciler struct {
	client.Client
	APIReader      client.Reader
	KubeClient     kubernetes.Interface
	PodLogStreamer func(ctx context.Context, namespace, podName, containerName string) (io.ReadCloser, error)
	Scheme         *runtime.Scheme
	MaxConcurrent  int
	WorkerImage    string
	Clock          func() time.Time
}

// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns/finalizers,verbs=update
// +kubebuilder:rbac:groups=postgresql.cnpg.io,namespace=cnpg-mint-quarantine,resources=clusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,namespace=cnpg-mint-quarantine,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",namespace=cnpg-mint-quarantine,resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",namespace=cnpg-mint-quarantine,resources=pods/log,verbs=get

// Reconcile drives a RecoveryRun through Pending -> Queued -> Restoring -> Verifying -> CleaningUp -> Terminal.
func (r *RecoveryRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var run v1alpha1.RecoveryRun
	if err := r.Get(ctx, req.NamespacedName, &run); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	now := r.now().UTC()

	// Terminal runs need no further work, except removing any lingering finalizer.
	if run.Status.Phase.IsTerminal() {
		conflicted, err := r.removeFinalizer(ctx, &run)
		if err != nil {
			return ctrl.Result{}, err
		}
		if conflicted {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, nil
	}

	// Handle deletion of an active RecoveryRun by driving it through CleaningUp before removing the finalizer.
	if !run.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&run, naming.FinalizerName) {
			return ctrl.Result{}, nil
		}
		if run.Status.Phase != v1alpha1.RecoveryRunPhaseCleaningUp {
			return r.transitionToCleaningUp(ctx, &run, v1alpha1.RecoveryRunPhaseFailed, "RecoveryRun deleted before completion", now)
		}
		return r.reconcileCleaningUp(ctx, &run, now)
	}

	switch run.Status.Phase {
	case "", v1alpha1.RecoveryRunPhasePending:
		return r.reconcilePending(ctx, &run, now)
	case v1alpha1.RecoveryRunPhaseQueued:
		return r.reconcileQueued(ctx, &run, now)
	case v1alpha1.RecoveryRunPhaseRestoring:
		return r.reconcileRestoring(ctx, &run, now)
	case v1alpha1.RecoveryRunPhaseVerifying:
		return r.reconcileVerifying(ctx, &run, now)
	case v1alpha1.RecoveryRunPhaseCleaningUp:
		return r.reconcileCleaningUp(ctx, &run, now)
	case v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, v1alpha1.RecoveryRunPhaseFailed:
		return ctrl.Result{}, nil
	default:
		return r.transitionToCleaningUp(ctx, &run, v1alpha1.RecoveryRunPhaseFailed,
			fmt.Sprintf("Unknown RecoveryRun phase %q", run.Status.Phase), now)
	}
}

func (r *RecoveryRunReconciler) reconcilePending(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var policy v1alpha1.RecoveryPolicy
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			run.Status.ObservedGeneration = run.Generation
			run.Status.Phase = v1alpha1.RecoveryRunPhaseFailed
			run.Status.CompletedAt = &metav1.Time{Time: now}
			run.Status.PhaseStartedAt = &metav1.Time{Time: now}
			run.Status.Message = fmt.Sprintf("RecoveryPolicy %q not found", run.Spec.PolicyRef.Name)
			if err := r.Status().Update(ctx, run); err != nil {
				if apierrors.IsConflict(err) {
					return ctrl.Result{RequeueAfter: time.Second}, nil
				}
				return ctrl.Result{}, err
			}
			metrics.RecordRunResult(run.Spec.PolicyRef.Name, run.Namespace, string(v1alpha1.RecoveryRunPhaseFailed), "failed")
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !controllerutil.ContainsFinalizer(run, naming.FinalizerName) {
		base := run.DeepCopy()
		controllerutil.AddFinalizer(run, naming.FinalizerName)
		if err := r.Patch(ctx, run, client.MergeFrom(base)); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: time.Second}, nil
			}
			return ctrl.Result{}, err
		}
	}

	run.Status.ObservedGeneration = run.Generation
	run.Status.Phase = v1alpha1.RecoveryRunPhaseQueued
	run.Status.QueuedAt = &metav1.Time{Time: now}
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.ConcurrencyGroup = policy.Spec.ConcurrencyGroup
	run.Status.ClusterName = naming.ClusterName(policy.Name, run.Name)
	run.Status.Message = "Queued waiting for execution slot"

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	log.Info("Queued RecoveryRun", "run", run.Name, "policy", policy.Name, "cluster", run.Status.ClusterName)
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

func (r *RecoveryRunReconciler) reconcileQueued(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var policy v1alpha1.RecoveryPolicy
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
				fmt.Sprintf("RecoveryPolicy %q not found", run.Spec.PolicyRef.Name), now)
		}
		return ctrl.Result{}, err
	}

	queuedAt := run.CreationTimestamp.UTC()
	if run.Status.QueuedAt != nil && !run.Status.QueuedAt.IsZero() {
		queuedAt = run.Status.QueuedAt.UTC()
	}
	queueTimeout := policy.Spec.Timeouts.GetQueueTimeout()
	if now.Sub(queuedAt) > queueTimeout {
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed, "Queue timeout exceeded", now)
	}

	// Use uncached APIReader to avoid race conditions when counting executing slots.
	ready, err := r.canStartFromQueue(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		return ctrl.Result{RequeueAfter: queuePollInterval}, nil
	}

	clusterName := run.Status.ClusterName
	if clusterName == "" {
		clusterName = naming.ClusterName(policy.Name, run.Name)
	}

	cluster, err := cnpg.BuildQuarantineCluster(&policy, run, clusterName)
	if err != nil {
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
			fmt.Sprintf("Failed to build quarantine Cluster: %v", err), now)
	}
	if err := ctrl.SetControllerReference(run, cluster, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.Create(ctx, cluster); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			log.Error(err, "Failed to create quarantine Cluster", "cluster", clusterName)
			return ctrl.Result{}, err
		}
	} else {
		log.Info("Created quarantine Cluster", "cluster", clusterName, "run", run.Name)
	}

	run.Status.ObservedGeneration = run.Generation
	run.Status.ClusterName = clusterName
	run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
	run.Status.RecoveryStartedAt = &metav1.Time{Time: now}
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Message = fmt.Sprintf("Restoring quarantine Cluster %s", clusterName)

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: activePollInterval}, nil
}

func (r *RecoveryRunReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *RecoveryRunReconciler) canStartFromQueue(ctx context.Context, run *v1alpha1.RecoveryRun) (bool, error) {
	var runList v1alpha1.RecoveryRunList
	if err := r.reader().List(ctx, &runList, client.InNamespace(run.Namespace)); err != nil {
		return false, err
	}

	executing := 0
	busyGroups := make(map[string]bool)
	var queued []v1alpha1.RecoveryRun
	for i := range runList.Items {
		item := runList.Items[i]
		if item.Status.Phase.IsExecuting() {
			executing++
			if item.Status.ConcurrencyGroup != "" {
				busyGroups[item.Status.ConcurrencyGroup] = true
			}
			continue
		}
		if item.Status.Phase == v1alpha1.RecoveryRunPhaseQueued && item.DeletionTimestamp.IsZero() {
			queued = append(queued, item)
		}
	}

	if executing >= r.maxConcurrent() {
		return false, nil
	}

	eligible := make([]v1alpha1.RecoveryRun, 0, len(queued))
	for i := range queued {
		if queued[i].Status.ConcurrencyGroup == "" || !busyGroups[queued[i].Status.ConcurrencyGroup] {
			eligible = append(eligible, queued[i])
		}
	}

	sortQueuedRuns(eligible)
	return len(eligible) > 0 && eligible[0].Name == run.Name, nil
}

func (r *RecoveryRunReconciler) reconcileRestoring(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var policy v1alpha1.RecoveryPolicy
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
				fmt.Sprintf("RecoveryPolicy %q not found during recovery", run.Spec.PolicyRef.Name), now)
		}
		return ctrl.Result{}, err
	}

	recoveryStart := recoveryStartTime(run)
	if now.Sub(recoveryStart) > policy.Spec.Timeouts.GetRecoveryTimeout() {
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, "")
		msg := formatFailureDiagnostics(recoveryTimeoutMsg, clusterPhase, pods)
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed, msg, now)
	}
	if now.Sub(recoveryStart) > policy.Spec.Timeouts.GetTotalTimeout() {
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, "")
		msg := formatFailureDiagnostics(totalTimeoutMsg, clusterPhase, pods)
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed, msg, now)
	}

	var cluster cnpgv1.Cluster
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Status.ClusterName}, &cluster); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: cleanupPollInterval}, nil
		}
		return ctrl.Result{}, err
	}

	clusterHealthy := cluster.Status.Phase == cnpgv1.PhaseHealthy
	if handled, res, err := r.captureEarlyRecoveryPoint(ctx, run, clusterHealthy); handled {
		return res, err
	}

	if !clusterHealthy {
		return ctrl.Result{RequeueAfter: activePollInterval}, nil
	}

	rtoSeconds := max(int64(0), int64(now.Sub(recoveryStart).Seconds()))
	rpoSeconds := r.resolveRPOSeconds(ctx, run, now)

	run.Status.RecoveryCompletedAt = &metav1.Time{Time: now}
	run.Status.Drill = &v1alpha1.DrillStatus{
		RTOSeconds: new(rtoSeconds),
		RPOSeconds: rpoSeconds,
	}

	if !policy.Spec.Verify.IsEnabled() {
		passed, msg := checkThresholds(policy.Spec.Verify, rtoSeconds, rpoSeconds)
		if passed {
			msg = "Recovery succeeded (verification disabled)"
		}
		msg = truncateUTF8(msg, maxStatusMsgBytes)
		run.Status.Drill.Passed = passed
		run.Status.Drill.Message = msg

		terminalPhase := v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		if !passed {
			terminalPhase = v1alpha1.RecoveryRunPhaseFailed
		}
		return r.transitionToCleaningUp(ctx, run, terminalPhase, msg, now)
	}

	jobName := naming.VerifyJobName(run.Status.ClusterName)
	job, err := cnpg.BuildVerifyJob(&policy, run, run.Status.ClusterName, jobName, r.workerImage())
	if err != nil {
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
			fmt.Sprintf("Failed to build verify Job: %v", err), now)
	}
	if err := ctrl.SetControllerReference(run, job, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.Create(ctx, job); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			log.Error(err, "Failed to create verify Job", "job", jobName)
			return ctrl.Result{}, err
		}
	} else {
		log.Info("Created verify Job", "job", jobName, "run", run.Name)
	}

	run.Status.ObservedGeneration = run.Generation
	run.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Message = fmt.Sprintf("Running verification Job %s", jobName)

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: activePollInterval}, nil
}

func (r *RecoveryRunReconciler) reconcileVerifying(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
	var policy v1alpha1.RecoveryPolicy
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
				fmt.Sprintf("RecoveryPolicy %q not found during verification", run.Spec.PolicyRef.Name), now)
		}
		return ctrl.Result{}, err
	}

	var diagJobName string
	if run.Status.ClusterName != "" {
		diagJobName = naming.VerifyJobName(run.Status.ClusterName)
	}

	verifyStart := phaseStartTime(run)
	if now.Sub(verifyStart) > policy.Spec.Timeouts.GetVerifyTimeout() {
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, diagJobName)
		msg := formatFailureDiagnostics(verifyTimeoutMsg, clusterPhase, pods)
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed, msg, now)
	}
	recoveryStart := recoveryStartTime(run)
	if now.Sub(recoveryStart) > policy.Spec.Timeouts.GetTotalTimeout() {
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, diagJobName)
		msg := formatFailureDiagnostics(totalTimeoutMsg, clusterPhase, pods)
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed, msg, now)
	}

	jobName := naming.VerifyJobName(run.Status.ClusterName)
	var job batchv1.Job
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: jobName}, &job); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: cleanupPollInterval}, nil
		}
		return ctrl.Result{}, err
	}

	jobComplete, jobFailed := jobCompletionState(&job)
	if !jobComplete && !jobFailed {
		return ctrl.Result{RequeueAfter: activePollInterval}, nil
	}

	workerRes := r.readVerifyWorkerResult(ctx, run.Namespace, jobName, run.Name, jobComplete)
	if jobFailed {
		workerRes.Passed = false
		if workerRes.Message == genericVerifyFailureMsg {
			clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, jobName)
			workerRes.Message = formatFailureDiagnostics(workerRes.Message, clusterPhase, pods)
		}
	}

	if run.Status.Drill == nil {
		run.Status.Drill = &v1alpha1.DrillStatus{}
	}
	run.Status.Drill.AmcheckPassed = new(workerRes.AmcheckPassed)
	run.Status.Drill.AssertionsPassed = new(workerRes.AssertionsPassed)

	var rtoSec int64
	if run.Status.Drill.RTOSeconds != nil {
		rtoSec = *run.Status.Drill.RTOSeconds
	}
	threshPassed, threshMsg := checkThresholds(policy.Spec.Verify, rtoSec, run.Status.Drill.RPOSeconds)

	overallPassed := workerRes.Passed && threshPassed
	msg := truncateUTF8(formatVerifyMessage(overallPassed, workerRes, threshPassed, threshMsg), maxStatusMsgBytes)

	run.Status.Drill.Passed = overallPassed
	run.Status.Drill.Message = msg

	terminalPhase := v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
	if !overallPassed {
		terminalPhase = v1alpha1.RecoveryRunPhaseFailed
	}
	return r.transitionToCleaningUp(ctx, run, terminalPhase, msg, now)
}

func formatVerifyMessage(overallPassed bool, workerRes worker.Result, threshPassed bool, threshMsg string) string {
	if overallPassed {
		if workerRes.Message != "" {
			return workerRes.Message
		}
		return "Verification passed"
	}

	var parts []string
	if !workerRes.Passed && workerRes.Message != "" {
		parts = append(parts, workerRes.Message)
	}
	if !threshPassed && threshMsg != "" {
		parts = append(parts, threshMsg)
	}
	if len(parts) == 0 {
		return "Verification failed"
	}
	return strings.Join(parts, "; ")
}

func (r *RecoveryRunReconciler) reconcileCleaningUp(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	terminalPhase := run.Status.TerminalPhase
	if !terminalPhase.IsTerminal() {
		terminalPhase = v1alpha1.RecoveryRunPhaseFailed
	}

	retainFor, err := r.failedRetentionDuration(ctx, run, terminalPhase)
	if err != nil {
		return ctrl.Result{}, err
	}

	if retainFor == 0 {
		jobGone := true
		clusterGone := true

		if run.Status.ClusterName != "" {
			jobGone, err = r.ensureVerifyJobDeleted(ctx, run)
			if err != nil {
				return ctrl.Result{}, err
			}
			clusterGone, err = r.ensureClusterDeleted(ctx, run)
			if err != nil {
				return ctrl.Result{}, err
			}
		}

		if !jobGone || !clusterGone {
			return ctrl.Result{RequeueAfter: cleanupPollInterval}, nil
		}
	}

	run.Status.ObservedGeneration = run.Generation
	run.Status.Phase = terminalPhase
	run.Status.CompletedAt = &metav1.Time{Time: now}
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	if retainFor > 0 {
		run.Status.RetainUntil = &metav1.Time{Time: now.Add(retainFor)}
	}
	if run.Status.Drill != nil && terminalPhase == v1alpha1.RecoveryRunPhaseFailed {
		run.Status.Drill.Passed = false
	}

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	resultLabel := "failed"
	if terminalPhase == v1alpha1.RecoveryRunPhaseDrillOnlySucceeded {
		resultLabel = "succeeded"
	}
	metrics.RecordRunResult(run.Spec.PolicyRef.Name, run.Namespace, string(terminalPhase), resultLabel)

	if run.Status.RetainUntil != nil {
		log.Info("Completed RecoveryRun",
			"run", run.Name,
			"policy", run.Spec.PolicyRef.Name,
			"phase", terminalPhase,
			"retainUntil", run.Status.RetainUntil.UTC().Format(time.RFC3339),
		)
	} else {
		log.Info("Completed RecoveryRun",
			"run", run.Name,
			"policy", run.Spec.PolicyRef.Name,
			"phase", terminalPhase,
		)
	}

	conflicted, err := r.removeFinalizer(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflicted {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	return ctrl.Result{}, nil
}

func (r *RecoveryRunReconciler) failedRetentionDuration(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	terminalPhase v1alpha1.RecoveryRunPhase,
) (time.Duration, error) {
	if terminalPhase != v1alpha1.RecoveryRunPhaseFailed || !run.DeletionTimestamp.IsZero() || run.Status.ClusterName == "" {
		return 0, nil
	}
	var policy v1alpha1.RecoveryPolicy
	if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return 0, err
	}
	return policy.Spec.Recovery.GetRetainFailedFor(), nil
}

func (r *RecoveryRunReconciler) removeFinalizer(ctx context.Context, run *v1alpha1.RecoveryRun) (bool, error) {
	if !controllerutil.ContainsFinalizer(run, naming.FinalizerName) {
		return false, nil
	}
	base := run.DeepCopy()
	controllerutil.RemoveFinalizer(run, naming.FinalizerName)
	if err := r.Patch(ctx, run, client.MergeFrom(base)); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if apierrors.IsConflict(err) {
			return true, nil
		}
		return false, err
	}
	return false, nil
}

func (r *RecoveryRunReconciler) ensureVerifyJobDeleted(ctx context.Context, run *v1alpha1.RecoveryRun) (bool, error) {
	log := logf.FromContext(ctx)
	jobName := naming.VerifyJobName(run.Status.ClusterName)
	var job batchv1.Job
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: jobName}, &job); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	if job.DeletionTimestamp.IsZero() {
		if err := r.Delete(ctx, &job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		log.Info("Deleted verify Job", "job", jobName, "run", run.Name)
	}
	return false, nil
}

func (r *RecoveryRunReconciler) ensureClusterDeleted(ctx context.Context, run *v1alpha1.RecoveryRun) (bool, error) {
	log := logf.FromContext(ctx)
	var cluster cnpgv1.Cluster
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Status.ClusterName}, &cluster); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	if cluster.DeletionTimestamp.IsZero() {
		if err := r.Delete(ctx, &cluster); err != nil {
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}
		log.Info("Deleted quarantine Cluster", "cluster", run.Status.ClusterName, "run", run.Name)
	}
	return false, nil
}

func (r *RecoveryRunReconciler) transitionToCleaningUp(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	terminalPhase v1alpha1.RecoveryRunPhase,
	message string,
	now time.Time,
) (ctrl.Result, error) {
	run.Status.ObservedGeneration = run.Generation
	run.Status.Phase = v1alpha1.RecoveryRunPhaseCleaningUp
	run.Status.TerminalPhase = terminalPhase
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Message = truncateUTF8(message, maxStatusMsgBytes)

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

func (r *RecoveryRunReconciler) captureEarlyRecoveryPoint(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	clusterHealthy bool,
) (bool, ctrl.Result, error) {
	if run.Status.RecoveryPointTime != nil && !run.Status.RecoveryPointTime.IsZero() {
		return false, ctrl.Result{}, nil
	}

	ts, found := r.readFullRecoveryTimestamp(ctx, run.Namespace, run.Status.ClusterName)
	if !found {
		return false, ctrl.Result{}, nil
	}

	tsUTC := ts.UTC()
	run.Status.RecoveryPointTime = &metav1.Time{Time: tsUTC}
	log := logf.FromContext(ctx)
	log.Info("Captured recovery point timestamp from full-recovery Pod",
		"run", run.Name, "cluster", run.Status.ClusterName, "recoveryPointTime", tsUTC.Format(time.RFC3339))

	if clusterHealthy {
		return false, ctrl.Result{}, nil
	}

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return true, ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return true, ctrl.Result{}, err
	}
	return true, ctrl.Result{RequeueAfter: activePollInterval}, nil
}

func (r *RecoveryRunReconciler) resolveRPOSeconds(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) *int64 {
	if run.Status.RecoveryPointTime != nil && !run.Status.RecoveryPointTime.IsZero() {
		rpoSec := max(int64(0), int64(now.Sub(run.Status.RecoveryPointTime.UTC()).Seconds()))
		return &rpoSec
	}

	if ts, found := r.readFallbackRecoveryTimestamp(ctx, run.Namespace, run.Status.ClusterName); found {
		tsUTC := ts.UTC()
		run.Status.RecoveryPointTime = &metav1.Time{Time: tsUTC}
		rpoSec := max(int64(0), int64(now.Sub(tsUTC).Seconds()))
		return &rpoSec
	}
	return nil
}

func (r *RecoveryRunReconciler) readFallbackRecoveryTimestamp(
	ctx context.Context,
	namespace, clusterName string,
) (time.Time, bool) {
	if (r.PodLogStreamer == nil && r.KubeClient == nil) || clusterName == "" {
		return time.Time{}, false
	}

	// 1. Check primary pod logs first.
	if ts, found := r.parsePodRecoveryTimestamp(ctx, namespace, naming.PrimaryPodName(clusterName), postgresContainer); found {
		return ts, true
	}

	// 2. Check CNPG bootstrap full-recovery job pod logs (where archive recovery runs in CNPG).
	return r.readFullRecoveryTimestamp(ctx, namespace, clusterName)
}

func (r *RecoveryRunReconciler) readFullRecoveryTimestamp(
	ctx context.Context,
	namespace, clusterName string,
) (time.Time, bool) {
	if (r.PodLogStreamer == nil && r.KubeClient == nil) || clusterName == "" {
		return time.Time{}, false
	}
	log := logf.FromContext(ctx)

	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
		cnpgClusterLabel: clusterName,
		cnpgJobRoleLabel: fullRecoveryJobRole,
	}); err != nil {
		log.Info("Could not list full-recovery pods for RPO calculation", "cluster", clusterName, "error", err.Error())
		return time.Time{}, false
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodPending {
			continue
		}
		if ts, found := r.parsePodRecoveryTimestamp(ctx, namespace, pod.Name, fullRecoveryJobRole); found {
			return ts, true
		}
	}
	return time.Time{}, false
}

func (r *RecoveryRunReconciler) streamPodLogs(
	ctx context.Context,
	namespace, podName, containerName string,
) (io.ReadCloser, error) {
	if r.PodLogStreamer != nil {
		return r.PodLogStreamer(ctx, namespace, podName, containerName)
	}
	if r.KubeClient == nil {
		return nil, fmt.Errorf("kubernetes client is not configured")
	}
	return r.KubeClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: containerName,
	}).Stream(ctx)
}

func (r *RecoveryRunReconciler) parsePodRecoveryTimestamp(
	ctx context.Context,
	namespace, podName, containerName string,
) (time.Time, bool) {
	log := logf.FromContext(ctx)
	stream, err := r.streamPodLogs(ctx, namespace, podName, containerName)
	if err != nil || stream == nil {
		if err != nil {
			log.Info("Could not stream Pod logs for RPO calculation", "pod", podName, "container", containerName, "error", err.Error())
		}
		return time.Time{}, false
	}
	defer func() {
		_ = stream.Close()
	}()

	lastTxTS, found, err := rpo.ParseRecoveryTimestamp(stream)
	if err != nil {
		log.Info("Could not parse Pod logs for RPO calculation", "pod", podName, "container", containerName, "error", err.Error())
		return time.Time{}, false
	}
	return lastTxTS, found
}

func (r *RecoveryRunReconciler) readVerifyWorkerResult(
	ctx context.Context,
	namespace, jobName, runName string,
	jobComplete bool,
) worker.Result {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{jobNameLabel: jobName}); err == nil && len(pods.Items) == 0 {
		_ = r.reader().List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
			naming.LabelRun: runName,
			cnpg.LabelRole:  "verify",
		})
	}

	var termMsg string
	for i := range pods.Items {
		pod := &pods.Items[i]
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Terminated == nil || cs.State.Terminated.Message == "" {
				continue
			}
			if cs.Name == verifyContainerName {
				termMsg = cs.State.Terminated.Message
				break
			}
			if termMsg == "" {
				termMsg = cs.State.Terminated.Message
			}
		}
		if termMsg != "" {
			break
		}
	}

	if termMsg != "" {
		var res worker.Result
		if err := json.Unmarshal([]byte(termMsg), &res); err == nil {
			return res
		}
	}

	if jobComplete {
		return worker.Result{
			Passed:           true,
			AmcheckPassed:    true,
			AssertionsPassed: true,
			Message:          "Verification Job completed",
		}
	}
	return worker.Result{
		Passed:  false,
		Message: genericVerifyFailureMsg,
	}
}

func (r *RecoveryRunReconciler) now() time.Time {
	if r.Clock != nil {
		return r.Clock()
	}
	return time.Now()
}

func (r *RecoveryRunReconciler) maxConcurrent() int {
	if r.MaxConcurrent <= 0 {
		return 1
	}
	return r.MaxConcurrent
}

func (r *RecoveryRunReconciler) workerImage() string {
	if r.WorkerImage == "" {
		return defaultWorkerImage
	}
	return r.WorkerImage
}

func checkThresholds(verify v1alpha1.VerifySpec, rtoSeconds int64, rpoSeconds *int64) (bool, string) {
	var violations []string
	if verify.RTOThreshold != nil && verify.RTOThreshold.Duration > 0 {
		if time.Duration(rtoSeconds)*time.Second > verify.RTOThreshold.Duration {
			violations = append(violations, fmt.Sprintf("RTO %ds exceeded threshold %s", rtoSeconds, verify.RTOThreshold.Duration))
		}
	}
	if verify.RPOThreshold != nil && verify.RPOThreshold.Duration > 0 && rpoSeconds != nil {
		if time.Duration(*rpoSeconds)*time.Second > verify.RPOThreshold.Duration {
			violations = append(violations, fmt.Sprintf("RPO %ds exceeded threshold %s", *rpoSeconds, verify.RPOThreshold.Duration))
		}
	}
	if len(violations) > 0 {
		return false, strings.Join(violations, "; ")
	}
	return true, ""
}

func jobCompletionState(job *batchv1.Job) (complete bool, failed bool) {
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
			complete = true
		}
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			failed = true
		}
	}
	if job.Status.Succeeded > 0 {
		complete = true
	}
	if job.Status.Failed > 0 {
		failed = true
	}
	return complete, failed
}

func sortQueuedRuns(runs []v1alpha1.RecoveryRun) {
	slices.SortFunc(runs, func(a, b v1alpha1.RecoveryRun) int {
		if c := queuedTime(&a).Compare(queuedTime(&b)); c != 0 {
			return c
		}
		if c := a.CreationTimestamp.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
}

func queuedTime(run *v1alpha1.RecoveryRun) time.Time {
	if run.Status.QueuedAt != nil && !run.Status.QueuedAt.IsZero() {
		return run.Status.QueuedAt.UTC()
	}
	return run.CreationTimestamp.UTC()
}

func recoveryStartTime(run *v1alpha1.RecoveryRun) time.Time {
	if run.Status.RecoveryStartedAt != nil && !run.Status.RecoveryStartedAt.IsZero() {
		return run.Status.RecoveryStartedAt.UTC()
	}
	return phaseStartTime(run)
}

func phaseStartTime(run *v1alpha1.RecoveryRun) time.Time {
	if run.Status.PhaseStartedAt != nil && !run.Status.PhaseStartedAt.IsZero() {
		return run.Status.PhaseStartedAt.UTC()
	}
	return run.CreationTimestamp.UTC()
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 3 {
		return s[:maxBytes]
	}
	limit := maxBytes - 3
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + "..."
}

func (r *RecoveryRunReconciler) enqueueQueuedOnTerminal(ctx context.Context, obj client.Object) []reconcile.Request {
	run, ok := obj.(*v1alpha1.RecoveryRun)
	if !ok || !run.Status.Phase.IsTerminal() {
		return nil
	}

	var list v1alpha1.RecoveryRunList
	if err := r.List(ctx, &list, client.InNamespace(run.Namespace)); err != nil {
		return nil
	}

	var reqs []reconcile.Request
	for i := range list.Items {
		item := &list.Items[i]
		if item.Status.Phase == v1alpha1.RecoveryRunPhaseQueued {
			reqs = append(reqs, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: item.Namespace,
					Name:      item.Name,
				},
			})
		}
	}
	return reqs
}

func isActiveFullRecoveryPod(obj client.Object) bool {
	if obj == nil || !obj.GetDeletionTimestamp().IsZero() {
		return false
	}
	return obj.GetLabels()[cnpgJobRoleLabel] == fullRecoveryJobRole
}

func fullRecoveryPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isActiveFullRecoveryPod(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return isActiveFullRecoveryPod(e.ObjectNew)
		},
		DeleteFunc: func(_ event.DeleteEvent) bool {
			return false
		},
		GenericFunc: func(_ event.GenericEvent) bool {
			return false
		},
	}
}

func (r *RecoveryRunReconciler) mapFullRecoveryPodToRun(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	if pod.Labels[cnpgJobRoleLabel] != fullRecoveryJobRole {
		return nil
	}
	clusterName := pod.Labels[cnpgClusterLabel]
	if clusterName == "" {
		return nil
	}

	var list v1alpha1.RecoveryRunList
	if err := r.List(ctx, &list, client.InNamespace(pod.Namespace)); err != nil {
		return nil
	}

	var reqs []reconcile.Request
	for i := range list.Items {
		item := &list.Items[i]
		if item.Status.Phase != v1alpha1.RecoveryRunPhaseRestoring {
			continue
		}
		if item.Status.ClusterName != clusterName {
			continue
		}
		if item.Status.RecoveryPointTime != nil && !item.Status.RecoveryPointTime.IsZero() {
			continue
		}
		reqs = append(reqs, reconcile.Request{
			NamespacedName: types.NamespacedName{
				Namespace: item.Namespace,
				Name:      item.Name,
			},
		})
	}
	return reqs
}

// SetupWithManager sets up the controller with the Manager.
func (r *RecoveryRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.RecoveryRun{}).
		Owns(&cnpgv1.Cluster{}).
		Owns(&batchv1.Job{}).
		Watches(&v1alpha1.RecoveryRun{}, handler.EnqueueRequestsFromMapFunc(r.enqueueQueuedOnTerminal)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapFullRecoveryPodToRun), builder.WithPredicates(fullRecoveryPodPredicate())).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Named("recoveryrun").
		Complete(r)
}
