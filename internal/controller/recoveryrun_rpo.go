package controller

import (
	"context"
	"fmt"
	"io"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/rpo"
)

const (
	conditionRPOLogRead       = "RPOLogRead"
	rpoLogTailLines     int64 = 5000
	rpoLogLimitBytes    int64 = 4 * 1024 * 1024
)

func (r *RecoveryRunReconciler) captureEarlyRecoveryPoint(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	clusterHealthy bool,
) (bool, ctrl.Result, error) {
	if (run.Status.RecoveryPointTime != nil && !run.Status.RecoveryPointTime.IsZero()) ||
		meta.IsStatusConditionTrue(run.Status.Conditions, conditionRPOLogRead) {
		return false, ctrl.Result{}, nil
	}

	ts, found, attempted, readOK := r.readFullRecoveryTimestamp(ctx, run.Namespace, run.Status.ClusterName)
	if !attempted {
		return false, ctrl.Result{}, nil
	}

	switch {
	case found:
		tsUTC := ts.UTC()
		run.Status.RecoveryPointTime = &metav1.Time{Time: tsUTC}
		setRPOLogReadCondition(run, false)
		log := logf.FromContext(ctx)
		log.Info("Captured recovery point timestamp from full-recovery Pod",
			"run", run.Name, "cluster", run.Status.ClusterName, "recoveryPointTime", tsUTC.Format(time.RFC3339))
	case readOK:
		setRPOLogReadCondition(run, false)
	default:
		alreadyFalse := meta.IsStatusConditionFalse(run.Status.Conditions, conditionRPOLogRead)
		setRPOLogReadCondition(run, true)
		if alreadyFalse {
			return false, ctrl.Result{}, nil
		}
	}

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

func rpoAnchorTime(run *v1alpha1.RecoveryRun, recoveryStart time.Time) time.Time {
	if run != nil && run.Status.EffectiveTargetTime != nil && !run.Status.EffectiveTargetTime.IsZero() {
		return run.Status.EffectiveTargetTime.UTC()
	}
	return recoveryStart
}

func (r *RecoveryRunReconciler) resolveRPOSeconds(
	ctx context.Context,
	run *v1alpha1.RecoveryRun,
	rpoAnchor time.Time,
) (*int64, bool) {
	wasEarlyFalse := meta.IsStatusConditionFalse(run.Status.Conditions, conditionRPOLogRead)
	wasEarlyTrue := meta.IsStatusConditionTrue(run.Status.Conditions, conditionRPOLogRead)

	if run.Status.RecoveryPointTime != nil && !run.Status.RecoveryPointTime.IsZero() {
		rpoSec := max(int64(0), int64(rpoAnchor.Sub(run.Status.RecoveryPointTime.UTC()).Seconds()))
		return &rpoSec, false
	}

	if (r.PodLogStreamer == nil && r.KubeClient == nil) || run.Status.ClusterName == "" {
		return nil, false
	}

	// 1. Check primary pod logs first.
	ts, found, primaryReadOK := r.parsePodRecoveryTimestamp(ctx, run.Namespace, naming.PrimaryPodName(run.Status.ClusterName), postgresContainer)
	if found {
		tsUTC := ts.UTC()
		run.Status.RecoveryPointTime = &metav1.Time{Time: tsUTC}
		rpoSec := max(int64(0), int64(rpoAnchor.Sub(tsUTC).Seconds()))
		return &rpoSec, false
	}

	// 2. Check CNPG bootstrap full-recovery job pod logs (where archive recovery runs in CNPG).
	ts, found, attemptedFull, fullReadOK := r.readFullRecoveryTimestamp(ctx, run.Namespace, run.Status.ClusterName)
	if found {
		tsUTC := ts.UTC()
		run.Status.RecoveryPointTime = &metav1.Time{Time: tsUTC}
		rpoSec := max(int64(0), int64(rpoAnchor.Sub(tsUTC).Seconds()))
		return &rpoSec, false
	}
	if attemptedFull {
		return nil, !fullReadOK
	}

	// No terminated full-recovery pods remain at PhaseHealthy; preserve the early read outcome.
	if wasEarlyFalse {
		return nil, true
	}
	if wasEarlyTrue {
		return nil, false
	}
	return nil, !primaryReadOK
}

func setRPOLogReadCondition(run *v1alpha1.RecoveryRun, logReadFailed bool) {
	if logReadFailed {
		meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
			Type:               conditionRPOLogRead,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: run.Generation,
			Reason:             "LogReadFailed",
			Message:            "Failed to read PostgreSQL recovery logs for RPO calculation",
		})
		return
	}
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type:               conditionRPOLogRead,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: run.Generation,
		Reason:             "LogReadSucceeded",
		Message:            "Recovery logs read cleanly or RPO not applicable",
	})
}

func (r *RecoveryRunReconciler) readFullRecoveryTimestamp(
	ctx context.Context,
	namespace, clusterName string,
) (time.Time, bool, bool, bool) {
	if (r.PodLogStreamer == nil && r.KubeClient == nil) || clusterName == "" {
		return time.Time{}, false, false, false
	}
	log := logf.FromContext(ctx)

	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{
		cnpgClusterLabel: clusterName,
		cnpgJobRoleLabel: fullRecoveryJobRole,
	}); err != nil {
		log.Info("Could not list full-recovery pods for RPO calculation", "cluster", clusterName, "error", err.Error())
		return time.Time{}, false, true, false
	}
	attempted := false
	anyReadOK := false
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !isFullRecoveryPodTerminated(pod) {
			continue
		}
		attempted = true
		ts, found, readOK := r.parsePodRecoveryTimestamp(ctx, namespace, pod.Name, fullRecoveryJobRole)
		if readOK {
			anyReadOK = true
		}
		if found {
			return ts, true, true, true
		}
	}
	return time.Time{}, false, attempted, anyReadOK
}

func isFullRecoveryPodTerminated(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == fullRecoveryJobRole && cs.State.Terminated != nil {
			return true
		}
	}
	return false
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
		Container:  containerName,
		TailLines:  new(rpoLogTailLines),
		LimitBytes: new(rpoLogLimitBytes),
	}).Stream(ctx)
}

func (r *RecoveryRunReconciler) parsePodRecoveryTimestamp(
	ctx context.Context,
	namespace, podName, containerName string,
) (time.Time, bool, bool) {
	log := logf.FromContext(ctx)
	stream, err := r.streamPodLogs(ctx, namespace, podName, containerName)
	if err != nil || stream == nil {
		if err != nil {
			log.Info("Could not stream Pod logs for RPO calculation", "pod", podName, "container", containerName, "error", err.Error())
		}
		return time.Time{}, false, false
	}
	defer func() {
		_ = stream.Close()
	}()

	lastTxTS, found, err := rpo.ParseRecoveryTimestamp(stream)
	if err != nil {
		log.Info("Could not parse Pod logs for RPO calculation", "pod", podName, "container", containerName, "error", err.Error())
		return time.Time{}, false, false
	}
	return lastTxTS, found, true
}

func isActiveFullRecoveryPod(obj client.Object) bool {
	if obj == nil || !obj.GetDeletionTimestamp().IsZero() {
		return false
	}
	return obj.GetLabels()[cnpgJobRoleLabel] == fullRecoveryJobRole
}

func isTerminatedActiveFullRecoveryPod(obj client.Object) bool {
	if !isActiveFullRecoveryPod(obj) {
		return false
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return false
	}
	return isFullRecoveryPodTerminated(pod)
}

func fullRecoveryPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return isTerminatedActiveFullRecoveryPod(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !isTerminatedActiveFullRecoveryPod(e.ObjectOld) && isTerminatedActiveFullRecoveryPod(e.ObjectNew)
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
		if meta.IsStatusConditionTrue(item.Status.Conditions, conditionRPOLogRead) {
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
