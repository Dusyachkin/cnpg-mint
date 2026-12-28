package controller

import (
	"context"
	"fmt"
	"io"
	"slices"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/cnpg"
	"github.com/Dusyachkin/cnpg-mint/internal/metrics"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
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
	queueTimeoutMsg         = "Queue timeout exceeded"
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
	Recorder       events.EventRecorder
	MaxConcurrent  int
	WorkerImage    string
	Clock          func() time.Time
}

// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cnpg-mint.io,namespace=cnpg-mint-quarantine,resources=recoveryruns/finalizers,verbs=update
// +kubebuilder:rbac:groups=postgresql.cnpg.io,namespace=cnpg-mint-quarantine,resources=clusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,namespace=cnpg-mint-quarantine,resources=volumesnapshots,verbs=get;list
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
	case v1alpha1.RecoveryRunPhaseSucceeded, v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, v1alpha1.RecoveryRunPhaseFailed:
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
			recordEvent(r.Recorder, run, nil, corev1.EventTypeWarning, eventReasonDrillFailed, eventActionComplete,
				"%s", run.Status.Message)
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
	recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonQueued, eventActionQueue,
		"Queued waiting for execution slot (cluster %s)", run.Status.ClusterName)
	return ctrl.Result{RequeueAfter: time.Second}, nil
}

func (r *RecoveryRunReconciler) reconcileQueued(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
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
		return r.transitionTimedOutToCleaningUp(ctx, run, queueTimeoutMsg, now)
	}

	// Use uncached APIReader to avoid race conditions when counting executing slots.
	ready, err := r.canStartFromQueue(ctx, run)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ready {
		return ctrl.Result{RequeueAfter: queuePollInterval}, nil
	}

	return r.startRestoreFromQueue(ctx, run, &policy, now)
}

func (r *RecoveryRunReconciler) startRestoreFromQueue(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	policy *v1alpha1.RecoveryPolicy,
	now time.Time,
) (ctrl.Result, error) {
	clusterName := run.Status.ClusterName
	if clusterName == "" {
		clusterName = naming.ClusterName(policy.Name, run.Name)
	}

	prevRecoveryStartedAt := run.Status.RecoveryStartedAt
	prevEffectiveTargetTime := run.Status.EffectiveTargetTime
	prevVolumeSnapshots := run.Status.VolumeSnapshots
	restorePreStartStatus := func() {
		run.Status.RecoveryStartedAt = prevRecoveryStartedAt
		run.Status.EffectiveTargetTime = prevEffectiveTargetTime
		run.Status.VolumeSnapshots = prevVolumeSnapshots
	}

	hadRecoveryStartedAt := run.Status.RecoveryStartedAt != nil && !run.Status.RecoveryStartedAt.IsZero()
	recoveryStartedAt := now.Truncate(time.Second).UTC()
	if hadRecoveryStartedAt {
		recoveryStartedAt = run.Status.RecoveryStartedAt.UTC()
	}
	effTarget := effectiveRecoveryTarget(policy, run)
	effVS := effectiveVolumeSnapshots(policy, run)

	resolveEffectiveTargetTime(run, effTarget, recoveryStartedAt)
	maxSnapshotCreationTime := resolveMaxSnapshotCreationTime(run, effTarget)

	resolvedVS, handled, res, err := r.resolveQueuedVolumeSnapshots(
		ctx, run, clusterName, effTarget, effVS, maxSnapshotCreationTime,
		hadRecoveryStartedAt, recoveryStartedAt, now, restorePreStartStatus,
	)
	if handled || err != nil {
		return res, err
	}

	applyQueuedAnchors(run, effTarget, effVS, resolvedVS, recoveryStartedAt)

	cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
	if err != nil {
		restorePreStartStatus()
		return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
			fmt.Sprintf("Failed to build quarantine Cluster: %v", err), now)
	}
	if err := ctrl.SetControllerReference(run, cluster, r.Scheme); err != nil {
		restorePreStartStatus()
		return ctrl.Result{}, err
	}

	return r.createOrAdoptQuarantineCluster(
		ctx, run, cluster, clusterName, effTarget, effVS, hadRecoveryStartedAt, recoveryStartedAt, now, restorePreStartStatus,
	)
}

func (r *RecoveryRunReconciler) resolveQueuedVolumeSnapshots(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	clusterName string,
	effTarget *v1alpha1.RecoveryTargetSpec,
	effVS *v1alpha1.VolumeSnapshotsSource,
	maxSnapshotCreationTime *time.Time,
	hadRecoveryStartedAt bool,
	recoveryStartedAt, now time.Time,
	restorePreStartStatus func(),
) (*v1alpha1.ResolvedVolumeSnapshots, bool, ctrl.Result, error) {
	if effVS == nil {
		return nil, false, ctrl.Result{}, nil
	}
	resolvedVS, permanentErr, err := r.resolveVolumeSnapshots(ctx, run, effVS, maxSnapshotCreationTime)
	if permanentErr {
		var existingCluster cnpgv1.Cluster
		if getErr := r.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: clusterName}, &existingCluster); getErr == nil {
			recoveryStartedAt = r.applyExistingClusterAnchors(
				ctx, run, &existingCluster, effTarget, effVS, hadRecoveryStartedAt, recoveryStartedAt,
			)
			res, finishErr := r.completeQueuedToRestoring(ctx, run, clusterName, recoveryStartedAt, now)
			return nil, true, res, finishErr
		} else if !apierrors.IsNotFound(getErr) {
			restorePreStartStatus()
			return nil, true, ctrl.Result{}, getErr
		}
		restorePreStartStatus()
		res, failErr := r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
			fmt.Sprintf("Failed to resolve VolumeSnapshots: %v", err), now)
		return nil, true, res, failErr
	}
	if err != nil {
		restorePreStartStatus()
		return nil, true, ctrl.Result{}, err
	}
	return resolvedVS, false, ctrl.Result{}, nil
}

func resolveEffectiveTargetTime(
	run *v1alpha1.RecoveryRun,
	effTarget *v1alpha1.RecoveryTargetSpec,
	recoveryStartedAt time.Time,
) {
	if effTarget != nil && effTarget.TargetTimeOffset != nil && effTarget.TargetTimeOffset.Duration > 0 {
		if run.Status.EffectiveTargetTime == nil || run.Status.EffectiveTargetTime.IsZero() {
			effTime := recoveryStartedAt.Add(-effTarget.TargetTimeOffset.Duration).Truncate(time.Second).UTC()
			run.Status.EffectiveTargetTime = &metav1.Time{Time: effTime}
		}
	}
}

func resolveMaxSnapshotCreationTime(
	run *v1alpha1.RecoveryRun,
	effTarget *v1alpha1.RecoveryTargetSpec,
) *time.Time {
	if run.Status.EffectiveTargetTime != nil && !run.Status.EffectiveTargetTime.IsZero() {
		t := run.Status.EffectiveTargetTime.UTC()
		return &t
	}
	if effTarget != nil && effTarget.TargetTime != "" {
		if t, ok := parseRecoveryTargetTimestamp(effTarget.TargetTime); ok {
			return &t
		}
	}
	return nil
}

func applyQueuedAnchors(
	run *v1alpha1.RecoveryRun,
	effTarget *v1alpha1.RecoveryTargetSpec,
	effVS *v1alpha1.VolumeSnapshotsSource,
	resolvedVS *v1alpha1.ResolvedVolumeSnapshots,
	recoveryStartedAt time.Time,
) {
	run.Status.RecoveryStartedAt = &metav1.Time{Time: recoveryStartedAt}
	resolveEffectiveTargetTime(run, effTarget, recoveryStartedAt)
	if effVS != nil {
		run.Status.VolumeSnapshots = resolvedVS
	}
}

func (r *RecoveryRunReconciler) createOrAdoptQuarantineCluster(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	cluster *cnpgv1.Cluster,
	clusterName string,
	effTarget *v1alpha1.RecoveryTargetSpec,
	effVS *v1alpha1.VolumeSnapshotsSource,
	hadRecoveryStartedAt bool,
	recoveryStartedAt, now time.Time,
	restorePreStartStatus func(),
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	if err := r.Create(ctx, cluster); err != nil {
		switch {
		case apierrors.IsAlreadyExists(err):
			var existingCluster cnpgv1.Cluster
			if getErr := r.reader().Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: clusterName}, &existingCluster); getErr != nil {
				restorePreStartStatus()
				return ctrl.Result{}, getErr
			}
			recoveryStartedAt = r.applyExistingClusterAnchors(
				ctx, run, &existingCluster, effTarget, effVS, hadRecoveryStartedAt, recoveryStartedAt,
			)
		case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
			log.Error(err, "Quarantine Cluster rejected by API server", "cluster", clusterName, "run", run.Name)
			restorePreStartStatus()
			return r.transitionToCleaningUp(ctx, run, v1alpha1.RecoveryRunPhaseFailed,
				fmt.Sprintf("Quarantine Cluster rejected by API server (%s)", apierrors.ReasonForError(err)), now)
		default:
			log.Error(err, "Failed to create quarantine Cluster", "cluster", clusterName)
			restorePreStartStatus()
			return ctrl.Result{}, err
		}
	} else {
		log.Info("Created quarantine Cluster", "cluster", clusterName, "run", run.Name)
	}

	return r.completeQueuedToRestoring(ctx, run, clusterName, recoveryStartedAt, now)
}

func (r *RecoveryRunReconciler) completeQueuedToRestoring(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	clusterName string,
	recoveryStartedAt, now time.Time,
) (ctrl.Result, error) {
	run.Status.ObservedGeneration = run.Generation
	run.Status.ClusterName = clusterName
	run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
	run.Status.RecoveryStartedAt = &metav1.Time{Time: recoveryStartedAt}
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Message = fmt.Sprintf("Restoring quarantine Cluster %s", clusterName)

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonRecoveryStarted, eventActionRestore,
		"Created quarantine Cluster %s and started recovery", clusterName)
	return ctrl.Result{RequeueAfter: activePollInterval}, nil
}

func (r *RecoveryRunReconciler) applyExistingClusterAnchors(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	existing *cnpgv1.Cluster,
	effTarget *v1alpha1.RecoveryTargetSpec,
	effVS *v1alpha1.VolumeSnapshotsSource,
	hadRecoveryStartedAt bool,
	recoveryStartedAt time.Time,
) time.Time {
	recoveredAnchorFromTarget := false
	if effTarget != nil && effTarget.TargetTimeOffset != nil && effTarget.TargetTimeOffset.Duration > 0 &&
		existing.Spec.Bootstrap != nil && existing.Spec.Bootstrap.Recovery != nil &&
		existing.Spec.Bootstrap.Recovery.RecoveryTarget != nil {
		if parsedTarget, parseErr := time.Parse(time.RFC3339, existing.Spec.Bootstrap.Recovery.RecoveryTarget.TargetTime); parseErr == nil {
			pt := parsedTarget.UTC()
			run.Status.EffectiveTargetTime = &metav1.Time{Time: pt}
			if !hadRecoveryStartedAt {
				recoveryStartedAt = pt.Add(effTarget.TargetTimeOffset.Duration).Truncate(time.Second).UTC()
			}
			recoveredAnchorFromTarget = true
		}
	}
	if !recoveredAnchorFromTarget && !hadRecoveryStartedAt && !existing.CreationTimestamp.IsZero() {
		recoveryStartedAt = existing.CreationTimestamp.UTC()
	}
	if effVS != nil {
		r.syncVolumeSnapshotsFromExistingCluster(ctx, run, existing)
	}
	return recoveryStartedAt
}

func effectiveRecoveryTarget(policy *v1alpha1.RecoveryPolicy, run *v1alpha1.RecoveryRun) *v1alpha1.RecoveryTargetSpec {
	if run != nil && run.Spec.RecoveryTarget != nil {
		return run.Spec.RecoveryTarget
	}
	if policy != nil {
		return policy.Spec.Source.RecoveryTarget
	}
	return nil
}

func effectiveVolumeSnapshots(policy *v1alpha1.RecoveryPolicy, run *v1alpha1.RecoveryRun) *v1alpha1.VolumeSnapshotsSource {
	if run != nil && run.Spec.VolumeSnapshots != nil {
		return run.Spec.VolumeSnapshots
	}
	if policy != nil {
		return policy.Spec.Source.VolumeSnapshots
	}
	return nil
}

func (r *RecoveryRunReconciler) reconcileRestoring(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	now time.Time,
) (ctrl.Result, error) {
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
		return r.transitionTimedOutToCleaningUp(ctx, run, msg, now)
	}
	if now.Sub(recoveryStart) > policy.Spec.Timeouts.GetTotalTimeout() {
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, "")
		msg := formatFailureDiagnostics(totalTimeoutMsg, clusterPhase, pods)
		return r.transitionTimedOutToCleaningUp(ctx, run, msg, now)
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

	return r.finishRestoringHealthyCluster(ctx, run, &policy, recoveryStart, now)
}

func (r *RecoveryRunReconciler) finishRestoringHealthyCluster(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	policy *v1alpha1.RecoveryPolicy,
	recoveryStart, now time.Time,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	rtoSeconds := max(int64(0), int64(now.Sub(recoveryStart).Seconds()))
	rpoAnchor := rpoAnchorTime(run, recoveryStart)
	rpoSeconds, rpoLogReadFailed := r.resolveRPOSeconds(ctx, run, rpoAnchor)
	setRPOLogReadCondition(run, rpoLogReadFailed)

	run.Status.RecoveryCompletedAt = &metav1.Time{Time: now}
	run.Status.Drill = &v1alpha1.DrillStatus{
		RTOSeconds: new(rtoSeconds),
		RPOSeconds: rpoSeconds,
	}
	if rpoSeconds != nil {
		run.Status.Drill.RPOSource = v1alpha1.RPOSourceTransaction
	}

	if run.Spec.SkipVerify {
		applyVolumeSnapshotRPOFallback(run, rpoAnchor)
		msg := "Recovery succeeded (verification skipped)"
		run.Status.Drill.Passed = true
		run.Status.Drill.Message = msg
		updated, res, err := r.updateCleaningUpStatus(ctx, run, v1alpha1.RecoveryRunPhaseSucceeded, msg, now)
		if updated {
			r.emitRecoveryCompleted(run, rtoSeconds)
		}
		return res, err
	}

	if !policy.Spec.Verify.IsEnabled() {
		applyVolumeSnapshotRPOFallback(run, rpoAnchor)
		skipRPOThreshold := run.Spec.RecoveryTarget != nil || run.Spec.VolumeSnapshots != nil
		passed, msg := checkThresholds(policy.Spec.Verify, rtoSeconds, run.Status.Drill.RPOSeconds, rpoLogReadFailed, skipRPOThreshold)
		if passed {
			msg = "Recovery succeeded (verification disabled)"
		}
		msg = naming.TruncateUTF8(msg, maxStatusMsgBytes)
		run.Status.Drill.Passed = passed
		run.Status.Drill.Message = msg

		terminalPhase := v1alpha1.RecoveryRunPhaseSucceeded
		if !passed {
			terminalPhase = v1alpha1.RecoveryRunPhaseFailed
		}
		updated, res, err := r.updateCleaningUpStatus(ctx, run, terminalPhase, msg, now)
		if updated {
			r.emitRecoveryCompleted(run, rtoSeconds)
		}
		return res, err
	}

	jobName := naming.VerifyJobName(run.Status.ClusterName)
	job, err := cnpg.BuildVerifyJob(policy, run, run.Status.ClusterName, jobName, r.workerImage())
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
	run.Status.VerifyStartedAt = &metav1.Time{Time: now}
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Message = fmt.Sprintf("Running verification Job %s", jobName)

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	r.emitRecoveryCompleted(run, rtoSeconds)
	recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonVerificationStarted, eventActionVerify,
		"Started verification Job %s", jobName)
	return ctrl.Result{RequeueAfter: activePollInterval}, nil
}

func (r *RecoveryRunReconciler) emitRecoveryCompleted(run *v1alpha1.RecoveryRun, rtoSeconds int64) {
	recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonRecoveryCompleted, eventActionRestore,
		"Quarantine Cluster %s became healthy in %ds", run.Status.ClusterName, rtoSeconds)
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
		return r.transitionTimedOutToCleaningUp(ctx, run, msg, now)
	}
	recoveryStart := recoveryStartTime(run)
	if now.Sub(recoveryStart) > policy.Spec.Timeouts.GetTotalTimeout() {
		clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, diagJobName)
		msg := formatFailureDiagnostics(totalTimeoutMsg, clusterPhase, pods)
		return r.transitionTimedOutToCleaningUp(ctx, run, msg, now)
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

	workerRes, err := r.readVerifyWorkerResult(ctx, run.Namespace, jobName, run.Name, jobComplete)
	if err != nil {
		return ctrl.Result{}, err
	}
	if jobFailed {
		workerRes.Passed = false
		if workerRes.Message == genericVerifyFailureMsg {
			clusterPhase, pods := collectFailureDiagnostics(ctx, r.reader(), run.Namespace, run.Status.ClusterName, jobName)
			workerRes.Message = formatFailureDiagnostics(workerRes.Message, clusterPhase, pods)
		}
	}

	run.Status.VerifyCompletedAt = &metav1.Time{Time: now}
	if run.Status.Drill == nil {
		run.Status.Drill = &v1alpha1.DrillStatus{}
	}
	rpoAnchor := rpoAnchorTime(run, recoveryStart)
	applyBaseBackupRPOFallback(run, workerRes.BaseBackupTime, rpoAnchor)
	applyVolumeSnapshotRPOFallback(run, rpoAnchor)
	run.Status.Drill.AmcheckPassed = new(workerRes.AmcheckPassed)
	run.Status.Drill.AmcheckDurationMillis = workerRes.AmcheckDurationMillis
	run.Status.Drill.SchemaCheckPassed = workerRes.SchemaCheckPassed
	run.Status.Drill.SchemaCheckDurationMillis = workerRes.SchemaCheckDurationMillis
	run.Status.Drill.HealthChecksPassed = workerRes.HealthChecksPassed
	run.Status.Drill.HealthChecks = slices.Clone(workerRes.HealthChecks)
	run.Status.Drill.AssertionsPassed = new(workerRes.AssertionsPassed)
	run.Status.Drill.Assertions = slices.Clone(workerRes.Assertions)

	var rtoSec int64
	if run.Status.Drill.RTOSeconds != nil {
		rtoSec = *run.Status.Drill.RTOSeconds
	}
	rpoLogReadFailed := meta.IsStatusConditionFalse(run.Status.Conditions, conditionRPOLogRead)
	skipRPOThreshold := run.Spec.RecoveryTarget != nil || run.Spec.VolumeSnapshots != nil
	threshPassed, threshMsg := checkThresholds(policy.Spec.Verify, rtoSec, run.Status.Drill.RPOSeconds, rpoLogReadFailed, skipRPOThreshold)

	overallPassed := workerRes.Passed && threshPassed
	msg := naming.TruncateUTF8(formatVerifyMessage(overallPassed, workerRes, threshPassed, threshMsg), maxStatusMsgBytes)

	run.Status.Drill.Passed = overallPassed
	run.Status.Drill.Message = msg

	terminalPhase := v1alpha1.RecoveryRunPhaseSucceeded
	if !overallPassed {
		terminalPhase = v1alpha1.RecoveryRunPhaseFailed
	}
	return r.transitionToCleaningUp(ctx, run, terminalPhase, msg, now)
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

	retainFor, err := r.effectiveRetentionDuration(ctx, run, terminalPhase)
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

	cleanupStart := phaseStartTime(run)
	run.Status.ObservedGeneration = run.Generation
	run.Status.Phase = terminalPhase
	run.Status.CompletedAt = &metav1.Time{Time: now}
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Timings = computePhaseTimings(run, cleanupStart, now)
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
	if terminalPhase.IsSucceeded() {
		resultLabel = "succeeded"
	}
	metrics.RecordRunResult(run.Spec.PolicyRef.Name, run.Namespace, string(terminalPhase), resultLabel)
	r.emitTerminalRunEvent(run, terminalPhase)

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

func (r *RecoveryRunReconciler) emitTerminalRunEvent(
	run *v1alpha1.RecoveryRun,
	terminalPhase v1alpha1.RecoveryRunPhase,
) {
	msg := run.Status.Message
	if terminalPhase.IsSucceeded() {
		if msg == "" {
			msg = "Recovery drill succeeded"
		}
		if run.Status.RetainUntil != nil {
			recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonDrillSucceeded, eventActionComplete,
				"%s (retained until %s)", msg, run.Status.RetainUntil.UTC().Format(time.RFC3339))
			return
		}
		recordEvent(r.Recorder, run, nil, corev1.EventTypeNormal, eventReasonDrillSucceeded, eventActionComplete,
			"%s", msg)
		return
	}
	if msg == "" {
		msg = "Recovery drill failed"
	}
	recordEvent(r.Recorder, run, nil, corev1.EventTypeWarning, eventReasonDrillFailed, eventActionComplete,
		"%s", msg)
}

func (r *RecoveryRunReconciler) transitionToCleaningUp(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	terminalPhase v1alpha1.RecoveryRunPhase,
	message string,
	now time.Time,
) (ctrl.Result, error) {
	_, res, err := r.updateCleaningUpStatus(ctx, run, terminalPhase, message, now)
	return res, err
}

func (r *RecoveryRunReconciler) transitionTimedOutToCleaningUp(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	message string,
	now time.Time,
) (ctrl.Result, error) {
	updated, res, err := r.updateCleaningUpStatus(ctx, run, v1alpha1.RecoveryRunPhaseFailed, message, now)
	if updated {
		recordEvent(r.Recorder, run, nil, corev1.EventTypeWarning, eventReasonRunTimedOut, eventActionTimeout,
			"%s", run.Status.Message)
	}
	return res, err
}

func (r *RecoveryRunReconciler) updateCleaningUpStatus(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	terminalPhase v1alpha1.RecoveryRunPhase,
	message string,
	now time.Time,
) (bool, ctrl.Result, error) {
	run.Status.ObservedGeneration = run.Generation
	run.Status.Phase = v1alpha1.RecoveryRunPhaseCleaningUp
	run.Status.TerminalPhase = terminalPhase
	run.Status.PhaseStartedAt = &metav1.Time{Time: now}
	run.Status.Message = naming.TruncateUTF8(message, maxStatusMsgBytes)

	if err := r.Status().Update(ctx, run); err != nil {
		if apierrors.IsConflict(err) {
			return false, ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return false, ctrl.Result{}, err
	}
	return true, ctrl.Result{RequeueAfter: time.Second}, nil
}

func (r *RecoveryRunReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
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
