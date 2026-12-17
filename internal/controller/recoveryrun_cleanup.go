package controller

import (
	"context"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

func (r *RecoveryRunReconciler) effectiveRetentionDuration(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	terminalPhase v1alpha1.RecoveryRunPhase,
) (time.Duration, error) {
	if !run.DeletionTimestamp.IsZero() || run.Status.ClusterName == "" {
		return 0, nil
	}
	retainFor := run.Spec.GetKeepClusterFor()
	if terminalPhase == v1alpha1.RecoveryRunPhaseFailed {
		var policy v1alpha1.RecoveryPolicy
		if err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: run.Spec.PolicyRef.Name}, &policy); err != nil {
			if !apierrors.IsNotFound(err) {
				return 0, err
			}
		} else {
			retainFor = max(retainFor, policy.Spec.Recovery.GetRetainFailedFor())
		}
	}
	return retainFor, nil
}

func computePhaseTimings(run *v1alpha1.RecoveryRun, cleanupStart, now time.Time) *v1alpha1.PhaseTimings {
	cleanupSec := max(int64(0), int64(now.Sub(cleanupStart).Seconds()))
	timings := &v1alpha1.PhaseTimings{
		CleanupSeconds: new(cleanupSec),
	}

	hasRecoveryStart := run.Status.RecoveryStartedAt != nil && !run.Status.RecoveryStartedAt.IsZero()
	if run.Status.QueuedAt != nil && !run.Status.QueuedAt.IsZero() && hasRecoveryStart {
		queueSec := max(int64(0), int64(run.Status.RecoveryStartedAt.UTC().Sub(run.Status.QueuedAt.UTC()).Seconds()))
		timings.QueueSeconds = new(queueSec)
	}
	if hasRecoveryStart && run.Status.RecoveryCompletedAt != nil && !run.Status.RecoveryCompletedAt.IsZero() {
		restoreSec := max(int64(0), int64(run.Status.RecoveryCompletedAt.UTC().Sub(run.Status.RecoveryStartedAt.UTC()).Seconds()))
		timings.RestoreSeconds = new(restoreSec)
	}
	if run.Status.VerifyStartedAt != nil && !run.Status.VerifyStartedAt.IsZero() &&
		run.Status.VerifyCompletedAt != nil && !run.Status.VerifyCompletedAt.IsZero() {
		verifySec := max(int64(0), int64(run.Status.VerifyCompletedAt.UTC().Sub(run.Status.VerifyStartedAt.UTC()).Seconds()))
		timings.VerifySeconds = new(verifySec)
	}
	if hasRecoveryStart {
		totalSec := max(int64(0), int64(now.Sub(run.Status.RecoveryStartedAt.UTC()).Seconds()))
		timings.TotalSeconds = new(totalSec)
	}
	return timings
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
