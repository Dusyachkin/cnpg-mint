package controller

import (
	"encoding/json"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/cnpg"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

var _ = Describe("RecoveryRun Controller", func() {
	It("drives a full happy path Pending -> Queued -> Restoring -> Verifying -> CleaningUp -> DrillOnlySucceeded", func() {
		ns := createTestNamespace("run-happy")
		policy := newTestPolicy(ns, "payments-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = ptr.To(true)
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "payments-db-202606010300",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		now := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   "ghcr.io/dusyachkin/cnpg-mint-worker:test",
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("transitioning Pending -> Queued and adding finalizer")
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeTrue())
		Expect(run.Status.ClusterName).NotTo(BeEmpty())

		By("transitioning Queued -> Restoring and creating quarantine CNPG Cluster")
		now = now.Add(10 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		var cluster cnpgv1.Cluster
		clusterKey := types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}
		Expect(k8sClient.Get(ctx, clusterKey, &cluster)).To(Succeed())
		Expect(cluster.Spec.Instances).To(Equal(1))
		Expect(cluster.Spec.EnablePDB).NotTo(BeNil())
		Expect(*cluster.Spec.EnablePDB).To(BeFalse())
		Expect(cluster.Spec.EnableSuperuserAccess).NotTo(BeNil())
		Expect(*cluster.Spec.EnableSuperuserAccess).To(BeTrue())
		Expect(cluster.Spec.ExternalClusters).To(HaveLen(1))
		Expect(cluster.Spec.ExternalClusters[0].PluginConfiguration).NotTo(BeNil())
		Expect(cluster.Spec.ExternalClusters[0].PluginConfiguration.Name).To(Equal(cnpg.BarmanCloudPluginName))

		By("simulating Cluster Healthy -> transitioning Restoring -> Verifying and creating PSS restricted Job")
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &cluster)).To(Succeed())

		now = now.Add(42 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseVerifying))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RTOSeconds).NotTo(BeNil())
		Expect(*run.Status.Drill.RTOSeconds).To(Equal(int64(42)))

		jobName := naming.VerifyJobName(run.Status.ClusterName)
		jobKey := types.NamespacedName{Namespace: ns, Name: jobName}
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, jobKey, &job)).To(Succeed())
		podSpec := job.Spec.Template.Spec
		Expect(podSpec.AutomountServiceAccountToken).To(Equal(ptr.To(false)))
		Expect(podSpec.SecurityContext).NotTo(BeNil())
		Expect(podSpec.SecurityContext.RunAsNonRoot).To(Equal(ptr.To(true)))
		Expect(podSpec.SecurityContext.SeccompProfile).NotTo(BeNil())
		Expect(podSpec.SecurityContext.SeccompProfile.Type).To(Equal(corev1.SeccompProfileTypeRuntimeDefault))
		Expect(podSpec.Containers).To(HaveLen(1))
		cSec := podSpec.Containers[0].SecurityContext
		Expect(cSec).NotTo(BeNil())
		Expect(cSec.AllowPrivilegeEscalation).To(Equal(ptr.To(false)))
		Expect(cSec.ReadOnlyRootFilesystem).To(Equal(ptr.To(true)))
		Expect(cSec.Capabilities).NotTo(BeNil())
		Expect(cSec.Capabilities.Drop).To(ContainElement(corev1.Capability("ALL")))

		By("simulating verify Pod termination log JSON and Job Succeeded -> CleaningUp")
		workerPayload, err := json.Marshal(worker.Result{
			Passed:           true,
			AmcheckPassed:    true,
			AssertionsPassed: true,
			Message:          "All checks passed",
		})
		Expect(err).NotTo(HaveOccurred())

		verifyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-pod",
				Namespace: ns,
				Labels: map[string]string{
					"job-name":      jobName,
					naming.LabelRun: run.Name,
					cnpg.LabelRole:  "verify",
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  verifyContainerName,
						Image: "ghcr.io/dusyachkin/cnpg-mint-worker:test",
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, verifyPod)).To(Succeed())
		verifyPod.Status.Phase = corev1.PodSucceeded
		verifyPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: verifyContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0,
						Message:  string(workerPayload),
					},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, verifyPod)).To(Succeed())

		job.Status.Succeeded = 1
		Expect(k8sClient.Status().Update(ctx, &job)).To(Succeed())

		now = now.Add(15 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseDrillOnlySucceeded))
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.AmcheckPassed).To(Equal(ptr.To(true)))
		Expect(run.Status.Drill.AssertionsPassed).To(Equal(ptr.To(true)))
		Expect(run.Status.Drill.Message).To(Equal("All checks passed"))

		By("reconciling CleaningUp -> deletes Cluster and Job, reaches DrillOnlySucceeded, and removes finalizer")
		// Pass 1 issues Delete on Job and Cluster.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Pass 2 observes both deleted, transitions to terminal phase, and removes finalizer.
		now = now.Add(5 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseDrillOnlySucceeded))
		Expect(run.Status.CompletedAt).NotTo(BeNil())
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeFalse())

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, clusterKey, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, jobKey, &batchv1.Job{}))).To(BeTrue())
	})

	It("serializes queued RecoveryRuns FIFO when max-concurrent is 1", func() {
		ns := createTestNamespace("run-queue")
		policy := newTestPolicy(ns, "ledger-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 4, 0, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return t0.Add(2 * time.Minute) },
		}

		makeQueuedRun := func(name string, queuedAt time.Time) *v1alpha1.RecoveryRun {
			r := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:       name,
					Namespace:  ns,
					Finalizers: []string{naming.FinalizerName},
				},
				Spec: v1alpha1.RecoveryRunSpec{
					PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				},
			}
			Expect(k8sClient.Create(ctx, r)).To(Succeed())
			r.Status.Phase = v1alpha1.RecoveryRunPhaseQueued
			r.Status.QueuedAt = &metav1.Time{Time: queuedAt}
			r.Status.PhaseStartedAt = &metav1.Time{Time: queuedAt}
			r.Status.ClusterName = naming.ClusterName(policy.Name, r.Name)
			Expect(k8sClient.Status().Update(ctx, r)).To(Succeed())
			return r
		}

		run1 := makeQueuedRun("run-first", t0)
		run2 := makeQueuedRun("run-second", t0.Add(time.Minute))

		req1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run1.Name}}
		req2 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run2.Name}}

		// Reconciling run2 first must keep it Queued because run1 has an earlier QueuedAt.
		_, err := reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		// Reconciling run1 acquires the sole slot and transitions to Restoring.
		_, err = reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req1.NamespacedName, run1)).To(Succeed())
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		// While run1 is executing, run2 must remain Queued.
		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		// Once run1 finishes (reaches terminal phase), run2 acquires the slot and transitions to Restoring.
		run1.Status.Phase = v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		Expect(k8sClient.Status().Update(ctx, run1)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
	})

	It("separates timeouts.queue from timeouts.total so long queue wait does not trigger total timeout", func() {
		ns := createTestNamespace("run-timeouts")
		policy := newTestPolicy(ns, "analytics-db", "0 3 * * *")
		policy.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Queue:    &metav1.Duration{Duration: 2 * time.Hour},
			Recovery: &metav1.Duration{Duration: 10 * time.Minute},
			Total:    &metav1.Duration{Duration: 10 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 5, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "run-long-queue",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		run.Status.Phase = v1alpha1.RecoveryRunPhaseQueued
		run.Status.QueuedAt = &metav1.Time{Time: t0}
		run.Status.PhaseStartedAt = &metav1.Time{Time: t0}
		run.Status.ClusterName = naming.ClusterName(policy.Name, run.Name)
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		// 30m in queue: longer than timeouts.total (10m), but well within timeouts.queue (2h).
		now := t0.Add(30 * time.Minute)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.RecoveryStartedAt).NotTo(BeNil())
		Expect(run.Status.RecoveryStartedAt.UTC()).To(Equal(now))

		// 5m into recovery (35m since QueuedAt): must stay Restoring and NOT fail with total timeout.
		now = now.Add(5 * time.Minute)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
	})

	It("cleans up quarantine Cluster and removes finalizer when an active RecoveryRun is deleted", func() {
		ns := createTestNamespace("run-delete")
		policy := newTestPolicy(ns, "crm-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "crm-db-delete-test",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		now := time.Date(2026, 6, 1, 6, 0, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		// Pending -> Queued -> Restoring (with finalizer and Cluster created).
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		clusterKey := types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}
		Expect(k8sClient.Get(ctx, clusterKey, &cnpgv1.Cluster{})).To(Succeed())

		// Delete the active RecoveryRun; finalizer keeps it alive until cleanup completes.
		Expect(k8sClient.Delete(ctx, run)).To(Succeed())
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.DeletionTimestamp.IsZero()).To(BeFalse())

		// Pass 1: transitions deleted active run to CleaningUp.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))

		// Pass 2: deletes Cluster.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, clusterKey, &cnpgv1.Cluster{}))).To(BeTrue())

		// Pass 3: observes Cluster gone, removes finalizer, and RecoveryRun disappears from API server.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &v1alpha1.RecoveryRun{}))).To(BeTrue())
	})
})
