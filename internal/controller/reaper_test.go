package controller

import (
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const testWorkerImage = "ghcr.io/dusyachkin/cnpg-mint-worker:test"

func newMinimalCluster(namespace, name, runName string) *cnpgv1.Cluster {
	return &cnpgv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				naming.LabelRun: runName,
			},
		},
		Spec: cnpgv1.ClusterSpec{
			Instances: 1,
		},
	}
}

func newMinimalJob(namespace, name, runName string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				naming.LabelRun: runName,
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:  "verify",
							Image: testWorkerImage,
						},
					},
				},
			},
		},
	}
}

var _ = Describe("Reaper", func() {
	It("transitions a timed-out active RecoveryRun to CleaningUp (TerminalPhase=Failed) without directly deleting its Cluster", func() {
		ns := createTestNamespace("reaper-timeout")
		policy := newTestPolicy(ns, "timeout-db", "0 3 * * *")
		policy.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 5 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 7, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "timed-out-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: t0}
		run.Status.PhaseStartedAt = &metav1.Time{Time: t0}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster := newMinimalCluster(ns, clusterName, run.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())

		reaper := &Reaper{
			Client:    k8sClient,
			APIReader: k8sClient,
			Namespace: ns,
			Clock:     func() time.Time { return t0.Add(10 * time.Minute) },
		}

		Expect(reaper.ReapOnce(ctx)).To(Succeed())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Message).To(Equal("Recovery timeout exceeded"))

		// Cluster must NOT be deleted directly by Reaper because the run is now CleaningUp, not terminal.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, &cnpgv1.Cluster{})).To(Succeed())
	})

	It("deletes orphaned Clusters and Jobs (missing or terminal RecoveryRun) and leaves active RecoveryRun resources untouched", func() {
		ns := createTestNamespace("reaper-orphans")
		policy := newTestPolicy(ns, "orphan-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC)

		// 1. Orphans referencing a non-existent RecoveryRun.
		orphanMissingCluster := newMinimalCluster(ns, "mint-orphan-missing", "nonexistent-run")
		orphanMissingJob := newMinimalJob(ns, "mint-orphan-missing-verify", "nonexistent-run")
		Expect(k8sClient.Create(ctx, orphanMissingCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, orphanMissingJob)).To(Succeed())

		// 2. Orphans referencing a terminal (DrillOnlySucceeded) RecoveryRun.
		doneRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "done-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, doneRun)).To(Succeed())
		doneRun.Status.Phase = v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		Expect(k8sClient.Status().Update(ctx, doneRun)).To(Succeed())

		orphanDoneCluster := newMinimalCluster(ns, "mint-orphan-done", doneRun.Name)
		orphanDoneJob := newMinimalJob(ns, "mint-orphan-done-verify", doneRun.Name)
		Expect(k8sClient.Create(ctx, orphanDoneCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, orphanDoneJob)).To(Succeed())

		// 3. Resources belonging to an active (Verifying) RecoveryRun within timeouts.
		activeRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "active-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, activeRun)).To(Succeed())
		activeRun.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
		activeRun.Status.RecoveryStartedAt = &metav1.Time{Time: t0}
		activeRun.Status.PhaseStartedAt = &metav1.Time{Time: t0}
		Expect(k8sClient.Status().Update(ctx, activeRun)).To(Succeed())

		activeCluster := newMinimalCluster(ns, "mint-active", activeRun.Name)
		activeJob := newMinimalJob(ns, "mint-active-verify", activeRun.Name)
		Expect(k8sClient.Create(ctx, activeCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, activeJob)).To(Succeed())

		reaper := &Reaper{
			Client:    k8sClient,
			APIReader: k8sClient,
			Namespace: ns,
			Clock:     func() time.Time { return t0.Add(time.Minute) },
		}

		Expect(reaper.ReapOnce(ctx)).To(Succeed())

		// Orphans must be deleted.
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: orphanMissingCluster.Name}, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: orphanMissingJob.Name}, &batchv1.Job{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: orphanDoneCluster.Name}, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: orphanDoneJob.Name}, &batchv1.Job{}))).To(BeTrue())

		// Active RecoveryRun's Cluster and Job must remain untouched.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: activeCluster.Name}, &cnpgv1.Cluster{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: activeJob.Name}, &batchv1.Job{})).To(Succeed())
	})
})
