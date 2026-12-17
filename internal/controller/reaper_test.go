package controller

import (
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	testWorkerImage   = "ghcr.io/dusyachkin/cnpg-mint-worker:test"
	testPostgresImage = "ghcr.io/cloudnative-pg/postgresql:17.2"
)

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
							Name:  verifyContainerName,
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
		Expect(run.Status.Message).To(Equal(recoveryTimeoutMsg))

		// Cluster must NOT be deleted directly by Reaper because the run is now CleaningUp, not terminal.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, &cnpgv1.Cluster{})).To(Succeed())
	})

	It("enriches timed-out RecoveryRun failure message with sanitized diagnostics", func() {
		ns := createTestNamespace("reaper-diag")
		policy := newTestPolicy(ns, "reaper-diag-db", "0 3 * * *")
		policy.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 5 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 7, 30, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "reaper-diag-run",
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
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  postgresContainer,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		pod.Status.Conditions = []corev1.PodCondition{
			{
				Type:    corev1.PodScheduled,
				Status:  corev1.ConditionFalse,
				Reason:  testReasonUnschedulable,
				Message: "secret-node-topology-leak",
			},
		}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		reaper := &Reaper{
			Client:    k8sClient,
			APIReader: k8sClient,
			Namespace: ns,
			Clock:     func() time.Time { return t0.Add(10 * time.Minute) },
		}

		Expect(reaper.ReapOnce(ctx)).To(Succeed())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.Message).To(ContainSubstring(recoveryTimeoutMsg))
		Expect(run.Status.Message).To(ContainSubstring(testClusterPhaseSettingUp))
		Expect(run.Status.Message).To(ContainSubstring(testReasonUnschedulable))
		Expect(run.Status.Message).NotTo(ContainSubstring("secret-node-topology-leak"))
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

		// 2. Orphans referencing terminal (Succeeded and legacy DrillOnlySucceeded) RecoveryRuns.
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
		doneRun.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
		Expect(k8sClient.Status().Update(ctx, doneRun)).To(Succeed())

		orphanDoneCluster := newMinimalCluster(ns, "mint-orphan-done", doneRun.Name)
		orphanDoneJob := newMinimalJob(ns, "mint-orphan-done-verify", doneRun.Name)
		Expect(k8sClient.Create(ctx, orphanDoneCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, orphanDoneJob)).To(Succeed())

		legacyDoneRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "legacy-done-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, legacyDoneRun)).To(Succeed())
		legacyDoneRun.Status.Phase = v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		Expect(k8sClient.Status().Update(ctx, legacyDoneRun)).To(Succeed())

		orphanLegacyCluster := newMinimalCluster(ns, "mint-orphan-legacy-done", legacyDoneRun.Name)
		orphanLegacyJob := newMinimalJob(ns, "mint-orphan-legacy-done-verify", legacyDoneRun.Name)
		Expect(k8sClient.Create(ctx, orphanLegacyCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, orphanLegacyJob)).To(Succeed())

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
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: orphanLegacyCluster.Name}, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: orphanLegacyJob.Name}, &batchv1.Job{}))).To(BeTrue())

		// Active RecoveryRun's Cluster and Job must remain untouched.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: activeCluster.Name}, &cnpgv1.Cluster{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: activeJob.Name}, &batchv1.Job{})).To(Succeed())
	})

	It("preserves failed Cluster and Job before retainUntil and deletes them after retainUntil expires", func() {
		ns := createTestNamespace("reaper-retain")
		policy := newTestPolicy(ns, "reaper-retain-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
		retainUntil := t0.Add(time.Hour)

		// 1. Retained terminal Failed run (no DeletionTimestamp).
		retainedRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "retained-failed-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, retainedRun)).To(Succeed())
		retainedRun.Status.Phase = v1alpha1.RecoveryRunPhaseFailed
		retainedRun.Status.RetainUntil = &metav1.Time{Time: retainUntil}
		Expect(k8sClient.Status().Update(ctx, retainedRun)).To(Succeed())

		retainedCluster := newMinimalCluster(ns, "mint-retained", retainedRun.Name)
		retainedJob := newMinimalJob(ns, "mint-retained-verify", retainedRun.Name)
		Expect(k8sClient.Create(ctx, retainedCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, retainedJob)).To(Succeed())

		// 2. Terminal Failed run with RetainUntil in the future, but manually deleted (DeletionTimestamp set).
		deletingRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "deleting-retained-run",
				Namespace:  ns,
				Finalizers: []string{"test.cnpg-mint.io/hold"},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, deletingRun)).To(Succeed())
		deletingRun.Status.Phase = v1alpha1.RecoveryRunPhaseFailed
		deletingRun.Status.RetainUntil = &metav1.Time{Time: retainUntil}
		Expect(k8sClient.Status().Update(ctx, deletingRun)).To(Succeed())
		Expect(k8sClient.Delete(ctx, deletingRun)).To(Succeed())
		DeferCleanup(func() {
			var latest v1alpha1.RecoveryRun
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: deletingRun.Name}, &latest); err == nil {
				latest.Finalizers = nil
				_ = k8sClient.Update(ctx, &latest)
			}
		})

		deletingCluster := newMinimalCluster(ns, "mint-deleting-retained", deletingRun.Name)
		deletingJob := newMinimalJob(ns, "mint-deleting-retained-verify", deletingRun.Name)
		Expect(k8sClient.Create(ctx, deletingCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, deletingJob)).To(Succeed())

		now := t0.Add(30 * time.Minute)
		reaper := &Reaper{
			Client:    k8sClient,
			APIReader: k8sClient,
			Namespace: ns,
			Clock:     func() time.Time { return now },
		}

		By("preserving retained Cluster and Job at t0+30m while cleaning up manually deleted run immediately")
		Expect(reaper.ReapOnce(ctx)).To(Succeed())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: retainedCluster.Name}, &cnpgv1.Cluster{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: retainedJob.Name}, &batchv1.Job{})).To(Succeed())

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: deletingCluster.Name}, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: deletingJob.Name}, &batchv1.Job{}))).To(BeTrue())

		By("deleting retained Cluster and Job once clock passes retainUntil at t0+61m")
		now = t0.Add(61 * time.Minute)
		Expect(reaper.ReapOnce(ctx)).To(Succeed())

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: retainedCluster.Name}, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: retainedJob.Name}, &batchv1.Job{}))).To(BeTrue())
	})

	It("does not log orphan deletion when Delete returns NotFound", func() {
		ns := createTestNamespace("reaper-notfound-log")
		orphanCluster := newMinimalCluster(ns, "mint-notfound-orphan", "missing-run")
		orphanJob := newMinimalJob(ns, "mint-notfound-orphan-verify", "missing-run")
		Expect(k8sClient.Create(ctx, orphanCluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, orphanJob)).To(Succeed())

		notFoundClient := &staleCleanupClient{
			Client:         k8sClient,
			deleteNotFound: true,
		}
		reaper := &Reaper{
			Client:    notFoundClient,
			APIReader: k8sClient,
			Namespace: ns,
			Clock:     func() time.Time { return time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC) },
		}

		var logs []string
		logger := funcr.New(func(_, args string) {
			logs = append(logs, args)
		}, funcr.Options{})
		logCtx := logf.IntoContext(ctx, logger)

		Expect(reaper.ReapOnce(logCtx)).To(Succeed())
		Expect(logs).To(BeEmpty())
	})

	It("emits RunTimedOut and RetentionExpired Events when enforcing timeouts and cleaning up expired retained Clusters", func() {
		ns := createTestNamespace("reaper-events")
		policy := newTestPolicy(ns, "reaper-ev-db", "0 3 * * *")
		policy.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 5 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 2, 10, 0, 0, 0, time.UTC)

		// 1. Timed-out active Restoring run.
		timedRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "reaper-ev-timeout",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, timedRun)).To(Succeed())
		timedRun.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		timedRun.Status.ClusterName = naming.ClusterName(policy.Name, timedRun.Name)
		timedRun.Status.RecoveryStartedAt = &metav1.Time{Time: t0}
		timedRun.Status.PhaseStartedAt = &metav1.Time{Time: t0}
		Expect(k8sClient.Status().Update(ctx, timedRun)).To(Succeed())

		// 2. Succeeded forensic run with RetainUntil at t0+2h.
		retainUntil := t0.Add(2 * time.Hour)
		forensicRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "reaper-ev-forensic",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: policy.Name},
				KeepClusterFor: &metav1.Duration{Duration: 2 * time.Hour},
			},
		}
		Expect(k8sClient.Create(ctx, forensicRun)).To(Succeed())
		forensicClusterName := naming.ClusterName(policy.Name, forensicRun.Name)
		forensicRun.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
		forensicRun.Status.ClusterName = forensicClusterName
		forensicRun.Status.RetainUntil = &metav1.Time{Time: retainUntil}
		Expect(k8sClient.Status().Update(ctx, forensicRun)).To(Succeed())

		forensicCluster := newMinimalCluster(ns, forensicClusterName, forensicRun.Name)
		Expect(k8sClient.Create(ctx, forensicCluster)).To(Succeed())

		rec := events.NewFakeRecorder(16)
		now := t0.Add(10 * time.Minute)
		reaper := &Reaper{
			Client:    k8sClient,
			APIReader: k8sClient,
			Recorder:  rec,
			Namespace: ns,
			Clock:     func() time.Time { return now },
		}

		By("emitting Warning RunTimedOut while preserving unexpired retained forensic Cluster")
		Expect(reaper.ReapOnce(ctx)).To(Succeed())
		evs := drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Warning RunTimedOut " + recoveryTimeoutMsg))
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicClusterName}, &cnpgv1.Cluster{})).To(Succeed())

		By("deleting expired retained forensic Cluster and emitting Normal RetentionExpired after RetainUntil")
		now = retainUntil.Add(time.Minute)
		Expect(reaper.ReapOnce(ctx)).To(Succeed())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Normal RetentionExpired"))
		Expect(evs[0]).To(ContainSubstring(forensicClusterName))
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicClusterName}, &cnpgv1.Cluster{}))).To(BeTrue())
	})
})
