package controller

import (
	"context"
	"fmt"
	"io"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
