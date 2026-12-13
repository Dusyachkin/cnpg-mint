package controller

import (
	"cmp"
	"context"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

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
