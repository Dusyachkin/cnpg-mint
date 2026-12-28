package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/cnpg"
	"github.com/Dusyachkin/cnpg-mint/internal/metrics"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

const (
	testAllChecksPassedMsg = "All checks passed"
	testProdLedgerCluster  = "prod-ledger"
)

type stalePodListClient struct {
	client.Client
}

func (c *stalePodListClient) List(
	callCtx context.Context,
	list client.ObjectList,
	opts ...client.ListOption,
) error {
	if _, isPodList := list.(*corev1.PodList); isPodList {
		return nil
	}
	return c.Client.List(callCtx, list, opts...)
}

type staleCleanupClient struct {
	client.Client
	staleCluster   *cnpgv1.Cluster
	staleJob       *batchv1.Job
	clusterDeletes int
	jobDeletes     int
	deleteNotFound bool
}

func (c *staleCleanupClient) Get(
	callCtx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	switch target := obj.(type) {
	case *cnpgv1.Cluster:
		if c.staleCluster != nil && key.Namespace == c.staleCluster.Namespace && key.Name == c.staleCluster.Name {
			c.staleCluster.DeepCopyInto(target)
			return nil
		}
	case *batchv1.Job:
		if c.staleJob != nil && key.Namespace == c.staleJob.Namespace && key.Name == c.staleJob.Name {
			c.staleJob.DeepCopyInto(target)
			return nil
		}
	}
	return c.Client.Get(callCtx, key, obj, opts...)
}

func (c *staleCleanupClient) Delete(
	callCtx context.Context,
	obj client.Object,
	opts ...client.DeleteOption,
) error {
	switch obj.(type) {
	case *cnpgv1.Cluster:
		c.clusterDeletes++
		if c.deleteNotFound {
			return apierrors.NewNotFound(schema.GroupResource{Group: "postgresql.cnpg.io", Resource: "clusters"}, obj.GetName())
		}
	case *batchv1.Job:
		c.jobDeletes++
		if c.deleteNotFound {
			return apierrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, obj.GetName())
		}
	}
	return c.Client.Delete(callCtx, obj, opts...)
}

type conflictInjectingClient struct {
	client.Client
	statusUpdateConflicts int
	patchConflicts        int
}

func (c *conflictInjectingClient) Status() client.SubResourceWriter {
	return &conflictInjectingStatusWriter{
		SubResourceWriter: c.Client.Status(),
		parent:            c,
	}
}

func (c *conflictInjectingClient) Patch(
	callCtx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.PatchOption,
) error {
	if c.patchConflicts > 0 {
		c.patchConflicts--
		return apierrors.NewConflict(
			v1alpha1.GroupVersion.WithResource("recoveryruns").GroupResource(),
			obj.GetName(),
			errors.New("injected patch conflict"),
		)
	}
	return c.Client.Patch(callCtx, obj, patch, opts...)
}

type conflictInjectingStatusWriter struct {
	client.SubResourceWriter
	parent *conflictInjectingClient
}

func (w *conflictInjectingStatusWriter) Update(
	callCtx context.Context,
	obj client.Object,
	opts ...client.SubResourceUpdateOption,
) error {
	if w.parent.statusUpdateConflicts > 0 {
		w.parent.statusUpdateConflicts--
		return apierrors.NewConflict(
			v1alpha1.GroupVersion.WithResource("recoveryruns").GroupResource(),
			obj.GetName(),
			errors.New("injected status update conflict"),
		)
	}
	return w.SubResourceWriter.Update(callCtx, obj, opts...)
}

type clusterCreateErrorClient struct {
	client.Client
	targetClusterName string
	err               error
}

func (c *clusterCreateErrorClient) Create(
	callCtx context.Context,
	obj client.Object,
	opts ...client.CreateOption,
) error {
	if cluster, ok := obj.(*cnpgv1.Cluster); ok &&
		(c.targetClusterName == "" || cluster.Name == c.targetClusterName) &&
		c.err != nil {
		return c.err
	}
	return c.Client.Create(callCtx, obj, opts...)
}

var _ = Describe("RecoveryRun Controller", func() {
	It("drives a full happy path Pending -> Queued -> Restoring -> Verifying -> CleaningUp -> Succeeded", func() {
		ns := createTestNamespace("run-happy")
		policy := newTestPolicy(ns, "payments-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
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
			WorkerImage:   testWorkerImage,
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
		Expect(podSpec.AutomountServiceAccountToken).To(Equal(new(false)))
		Expect(podSpec.SecurityContext).NotTo(BeNil())
		Expect(podSpec.SecurityContext.RunAsNonRoot).To(Equal(new(true)))
		Expect(podSpec.SecurityContext.SeccompProfile).NotTo(BeNil())
		Expect(podSpec.SecurityContext.SeccompProfile.Type).To(Equal(corev1.SeccompProfileTypeRuntimeDefault))
		Expect(podSpec.Containers).To(HaveLen(1))
		cSec := podSpec.Containers[0].SecurityContext
		Expect(cSec).NotTo(BeNil())
		Expect(cSec.AllowPrivilegeEscalation).To(Equal(new(false)))
		Expect(cSec.ReadOnlyRootFilesystem).To(Equal(new(true)))
		Expect(cSec.Capabilities).NotTo(BeNil())
		Expect(cSec.Capabilities.Drop).To(ContainElement(corev1.Capability("ALL")))

		By("simulating verify Pod termination log JSON and Job Succeeded -> CleaningUp")
		workerPayload, err := json.Marshal(worker.Result{
			Passed:           true,
			AmcheckPassed:    true,
			AssertionsPassed: true,
			Message:          testAllChecksPassedMsg,
		})
		Expect(err).NotTo(HaveOccurred())

		verifyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-pod",
				Namespace: ns,
				Labels: map[string]string{
					jobNameLabel:     jobName,
					naming.LabelRun:  run.Name,
					naming.LabelRole: verifyContainerName,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  verifyContainerName,
						Image: testWorkerImage,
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
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.AmcheckPassed).To(Equal(new(true)))
		Expect(run.Status.Drill.AssertionsPassed).To(Equal(new(true)))
		Expect(run.Status.Drill.Message).To(Equal(testAllChecksPassedMsg))

		By("reconciling CleaningUp -> deletes Cluster and Job, reaches Succeeded, and removes finalizer")
		// Pass 1 issues Delete on Job and Cluster.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Pass 2 observes both deleted, transitions to terminal phase, and removes finalizer.
		now = now.Add(5 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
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
		run1.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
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
			Verify:   &metav1.Duration{Duration: 5 * time.Minute},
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

	It("allows ungrouped RecoveryRuns to execute in parallel up to max-concurrent", func() {
		ns := createTestNamespace("run-ungrouped")
		policy1 := newTestPolicy(ns, "orders-db", "0 3 * * *")
		policy2 := newTestPolicy(ns, "billing-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy1)).To(Succeed())
		Expect(k8sClient.Create(ctx, policy2)).To(Succeed())

		run1 := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orders-db-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy1.Name},
			},
		}
		run2 := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "billing-db-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy2.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run1)).To(Succeed())
		Expect(k8sClient.Create(ctx, run2)).To(Succeed())

		now := time.Date(2026, 6, 1, 7, 0, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 2,
			Clock:         func() time.Time { return now },
		}
		req1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run1.Name}}
		req2 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run2.Name}}

		// Pending -> Queued for both runs; empty concurrencyGroup must remain empty (not coerced to "default").
		_, err := reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())
		now = now.Add(time.Minute)
		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req1.NamespacedName, run1)).To(Succeed())
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))
		Expect(run1.Status.ConcurrencyGroup).To(BeEmpty())

		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))
		Expect(run2.Status.ConcurrencyGroup).To(BeEmpty())

		// Queued -> Restoring concurrently for both ungrouped runs.
		now = now.Add(10 * time.Second)
		_, err = reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req1.NamespacedName, run1)).To(Succeed())
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
	})

	It("serializes runs sharing a non-empty concurrencyGroup while letting other eligible runs proceed", func() {
		ns := createTestNamespace("run-conc-group")
		policyA1 := newTestPolicy(ns, "heavy-a1", "0 3 * * *")
		policyA1.Spec.ConcurrencyGroup = "heavy"
		policyA2 := newTestPolicy(ns, "heavy-a2", "0 3 * * *")
		policyA2.Spec.ConcurrencyGroup = "heavy"
		policyB1 := newTestPolicy(ns, "ungrouped-b1", "0 3 * * *")
		policyC1 := newTestPolicy(ns, "light-c1", "0 3 * * *")
		policyC1.Spec.ConcurrencyGroup = "light"
		Expect(k8sClient.Create(ctx, policyA1)).To(Succeed())
		Expect(k8sClient.Create(ctx, policyA2)).To(Succeed())
		Expect(k8sClient.Create(ctx, policyB1)).To(Succeed())
		Expect(k8sClient.Create(ctx, policyC1)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 2,
			Clock:         func() time.Time { return t0.Add(5 * time.Minute) },
		}

		makeQueuedRun := func(name string, policy *v1alpha1.RecoveryPolicy, queuedAt time.Time) *v1alpha1.RecoveryRun {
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
			r.Status.ConcurrencyGroup = policy.Spec.ConcurrencyGroup
			r.Status.ClusterName = naming.ClusterName(policy.Name, r.Name)
			Expect(k8sClient.Status().Update(ctx, r)).To(Succeed())
			return r
		}

		runA1 := makeQueuedRun("run-a1", policyA1, t0)
		runA2 := makeQueuedRun("run-a2", policyA2, t0.Add(time.Minute))
		runB1 := makeQueuedRun("run-b1", policyB1, t0.Add(2*time.Minute))
		runC1 := makeQueuedRun("run-c1", policyC1, t0.Add(3*time.Minute))

		reqA1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: runA1.Name}}
		reqA2 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: runA2.Name}}
		reqB1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: runB1.Name}}
		reqC1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: runC1.Name}}

		// runA1 starts (Restoring).
		_, err := reconciler.Reconcile(ctx, reqA1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, reqA1.NamespacedName, runA1)).To(Succeed())
		Expect(runA1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		// runA2 stays Queued because group "heavy" is busy even though executing (1) < maxConcurrent (2).
		_, err = reconciler.Reconcile(ctx, reqA2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, reqA2.NamespacedName, runA2)).To(Succeed())
		Expect(runA2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		// runB1 (ungrouped) skips ahead of blocked runA2 and starts (Restoring).
		_, err = reconciler.Reconcile(ctx, reqB1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, reqB1.NamespacedName, runB1)).To(Succeed())
		Expect(runB1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		// runC1 stays Queued because executing (2) == maxConcurrent (2).
		_, err = reconciler.Reconcile(ctx, reqC1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, reqC1.NamespacedName, runC1)).To(Succeed())
		Expect(runC1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		// Mark runA1 terminal (Succeeded) -> frees both global slot and "heavy" group.
		runA1.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
		Expect(k8sClient.Status().Update(ctx, runA1)).To(Succeed())

		// runC1 still waits behind runA2 in FIFO order now that "heavy" is free.
		_, err = reconciler.Reconcile(ctx, reqC1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, reqC1.NamespacedName, runC1)).To(Succeed())
		Expect(runC1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		// runA2 starts (Restoring), FIFO ahead of runC1.
		_, err = reconciler.Reconcile(ctx, reqA2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, reqA2.NamespacedName, runA2)).To(Succeed())
		Expect(runA2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
	})

	It("handles 409 Conflict quietly during CleaningUp without error or double-counting metrics", func() {
		ns := createTestNamespace("run-conflict-cleanup")
		policy := newTestPolicy(ns, "conflict-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		metrics.RunsTotal.Reset()
		DeferCleanup(metrics.RunsTotal.Reset)

		now := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "conflict-db-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		run.Status.Phase = v1alpha1.RecoveryRunPhaseCleaningUp
		run.Status.TerminalPhase = v1alpha1.RecoveryRunPhaseSucceeded
		run.Status.ClusterName = naming.ClusterName(policy.Name, run.Name)
		run.Status.PhaseStartedAt = &metav1.Time{Time: now}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		conflictClient := &conflictInjectingClient{
			Client: k8sClient,
		}
		reconciler := &RecoveryRunReconciler{
			Client:        conflictClient,
			APIReader:     conflictClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}
		counter := func() float64 {
			return testutil.ToFloat64(metrics.RunsTotal.WithLabelValues(
				policy.Name,
				ns,
				string(v1alpha1.RecoveryRunPhaseSucceeded),
				"succeeded",
			))
		}

		By("Pass 1: 409 Conflict on Status().Update requeues quietly without incrementing RunsTotal")
		conflictClient.statusUpdateConflicts = 1
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.statusUpdateConflicts).To(Equal(0))
		Expect(counter()).To(Equal(0.0))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeTrue())

		By("Pass 2: Status update succeeds, 409 Conflict on finalizer Patch requeues quietly with RunsTotal == 1")
		conflictClient.patchConflicts = 1
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.patchConflicts).To(Equal(0))
		Expect(counter()).To(Equal(1.0))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeTrue())

		By("Pass 3: terminal branch removes finalizer via Patch without double-counting RunsTotal")
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())
		Expect(counter()).To(Equal(1.0))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeFalse())
	})

	It("handles 409 Conflict quietly in transitionToCleaningUp and terminal finalizer removal", func() {
		ns := createTestNamespace("run-conflict-transition")
		policy := newTestPolicy(ns, "transition-conflict-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		metrics.RunsTotal.Reset()
		DeferCleanup(metrics.RunsTotal.Reset)

		now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "transition-conflict-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = naming.ClusterName(policy.Name, run.Name)
		run.Status.RecoveryStartedAt = &metav1.Time{Time: now.Add(-2 * time.Hour)}
		run.Status.PhaseStartedAt = &metav1.Time{Time: now.Add(-2 * time.Hour)}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		conflictClient := &conflictInjectingClient{
			Client: k8sClient,
		}
		reconciler := &RecoveryRunReconciler{
			Client:        conflictClient,
			APIReader:     conflictClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("requeuing quietly on 409 Conflict inside transitionToCleaningUp")
		conflictClient.statusUpdateConflicts = 1
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.statusUpdateConflicts).To(Equal(0))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		By("requeuing quietly on 409 Conflict during terminal-branch finalizer removal")
		run.Status.Phase = v1alpha1.RecoveryRunPhaseFailed
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		conflictClient.patchConflicts = 1
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.patchConflicts).To(Equal(0))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeTrue())

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeZero())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeFalse())
	})

	It("captures recoveryPointTime from full-recovery pod during Restoring and preserves RPO after CNPG deletes the pod", func() {
		ns := createTestNamespace("run-early-rpo")
		policy := newTestPolicy(ns, "rpo-early-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(false)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 5 * time.Minute}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 2, 59, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-early-db-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-abcde",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodSucceeded
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		now := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		podDeleted := false
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				if podDeleted {
					return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
				}
				if podName == recoveryPod.Name && containerName == fullRecoveryJobRole {
					logLine := `{"record":{"message":"last completed transaction was at log time 2026-06-01 02:50:00.000000+00"}}` + "\n"
					return io.NopCloser(strings.NewReader(logLine)), nil
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("capturing recoveryPointTime while Cluster is still Setting up primary")
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))

		expectedRPT := time.Date(2026, 6, 1, 2, 50, 0, 0, time.UTC)
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(expectedRPT))

		By("deleting the full-recovery Pod to simulate CNPG 1.30+ cleanup race and transitioning Cluster to PhaseHealthy")
		Expect(k8sClient.Delete(ctx, recoveryPod)).To(Succeed())
		podDeleted = true

		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		now = time.Date(2026, 6, 1, 3, 1, 0, 0, time.UTC)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(expectedRPT))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RPOSeconds).NotTo(BeNil())
		Expect(*run.Status.Drill.RPOSeconds).To(Equal(int64(540)))
		Expect(run.Status.Drill.Passed).To(BeFalse())
		Expect(run.Status.Drill.Message).To(ContainSubstring("RPO 540s exceeded threshold 5m0s"))
	})

	It("skips Pending full-recovery pods and falls back to primary pod logs at PhaseHealthy", func() {
		ns := createTestNamespace("run-rpo-fallback")
		policy := newTestPolicy(ns, "rpo-fallback-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(false)
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 2, 59, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-fallback-db-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		pendingPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-pend1",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pendingPod)).To(Succeed())
		pendingPod.Status.Phase = corev1.PodPending
		Expect(k8sClient.Status().Update(ctx, pendingPod)).To(Succeed())

		now := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		var streamCalls []string
		primaryPod := naming.PrimaryPodName(clusterName)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				streamCalls = append(streamCalls, podName+"/"+containerName)
				if podName == primaryPod && containerName == postgresContainer {
					logLine := `{"record":{"message":"last completed transaction was at log time 2026-06-01 02:58:00.000000+00"}}` + "\n"
					return io.NopCloser(strings.NewReader(logLine)), nil
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("skipping Pending full-recovery pod without calling PodLogStreamer")
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(BeEmpty())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.RecoveryPointTime).To(BeNil())

		By("falling back to primary pod postgres logs at PhaseHealthy when recoveryPointTime is nil")
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		now = time.Date(2026, 6, 1, 3, 1, 0, 0, time.UTC)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(streamCalls).To(Equal([]string{primaryPod + "/" + postgresContainer}))

		expectedRPT := time.Date(2026, 6, 1, 2, 58, 0, 0, time.UTC)
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(expectedRPT))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RPOSeconds).NotTo(BeNil())
		Expect(*run.Status.Drill.RPOSeconds).To(Equal(int64(60)))
		Expect(run.Status.Drill.Passed).To(BeTrue())
	})

	It("enqueues matching Restoring RecoveryRun from full-recovery pod watch events", func() {
		By("filtering pod events with fullRecoveryPodPredicate")
		pred := fullRecoveryPodPredicate()
		now := metav1.NewTime(time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC))
		const (
			predNS      = "quarantine"
			predCluster = "cluster-a"
		)

		basePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cluster-a-1-full-recovery-abcde",
				Namespace: predNS,
				Labels: map[string]string{
					cnpgClusterLabel: predCluster,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
		}
		pendingPod := basePod.DeepCopy()
		pendingPod.Status.Phase = corev1.PodPending
		runningPod := basePod.DeepCopy()
		runningPod.Status.Phase = corev1.PodRunning
		runningPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: fullRecoveryJobRole,
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{StartedAt: now},
				},
			},
		}
		succeededPod := basePod.DeepCopy()
		succeededPod.Status.Phase = corev1.PodSucceeded
		failedPod := basePod.DeepCopy()
		failedPod.Status.Phase = corev1.PodFailed
		containerTerminatedPod := basePod.DeepCopy()
		containerTerminatedPod.Status.Phase = corev1.PodRunning
		containerTerminatedPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: fullRecoveryJobRole,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 0},
				},
			},
		}
		unrelatedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cluster-a-1",
				Namespace: predNS,
				Labels: map[string]string{
					cnpgClusterLabel: predCluster,
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		otherRolePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cluster-a-1-initdb-abcde",
				Namespace: predNS,
				Labels: map[string]string{
					cnpgClusterLabel: predCluster,
					cnpgJobRoleLabel: "initdb",
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		deletingPod := succeededPod.DeepCopy()
		deletingPod.DeletionTimestamp = &now

		// Non-terminated full-recovery pods (Pending / Running) are ignored.
		Expect(pred.Create(event.CreateEvent{Object: basePod})).To(BeFalse())
		Expect(pred.Create(event.CreateEvent{Object: pendingPod})).To(BeFalse())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: pendingPod, ObjectNew: runningPod})).To(BeFalse())
		Expect(pred.Create(event.CreateEvent{Object: runningPod})).To(BeFalse())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: runningPod, ObjectNew: runningPod})).To(BeFalse())

		// Terminated full-recovery pods (Succeeded / Failed / terminated container) pass Create and transition Update.
		Expect(pred.Create(event.CreateEvent{Object: succeededPod})).To(BeTrue())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: runningPod, ObjectNew: succeededPod})).To(BeTrue())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: succeededPod, ObjectNew: succeededPod})).To(BeFalse())
		Expect(pred.Create(event.CreateEvent{Object: failedPod})).To(BeTrue())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: runningPod, ObjectNew: failedPod})).To(BeTrue())
		Expect(pred.Create(event.CreateEvent{Object: containerTerminatedPod})).To(BeTrue())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: runningPod, ObjectNew: containerTerminatedPod})).To(BeTrue())

		Expect(pred.Delete(event.DeleteEvent{Object: succeededPod})).To(BeFalse())
		Expect(pred.Generic(event.GenericEvent{Object: succeededPod})).To(BeFalse())

		Expect(pred.Create(event.CreateEvent{Object: unrelatedPod})).To(BeFalse())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: unrelatedPod, ObjectNew: unrelatedPod})).To(BeFalse())
		Expect(pred.Create(event.CreateEvent{Object: otherRolePod})).To(BeFalse())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: otherRolePod, ObjectNew: otherRolePod})).To(BeFalse())
		Expect(pred.Create(event.CreateEvent{Object: deletingPod})).To(BeFalse())
		Expect(pred.Update(event.UpdateEvent{ObjectOld: succeededPod, ObjectNew: deletingPod})).To(BeFalse())

		By("mapping full-recovery pods only to matching Restoring runs without recoveryPointTime")
		ns := createTestNamespace("run-pod-watch")
		policy := newTestPolicy(ns, "watch-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		makeRun := func(name string, phase v1alpha1.RecoveryRunPhase, clusterName string, rpt *metav1.Time) *v1alpha1.RecoveryRun {
			r := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
				},
				Spec: v1alpha1.RecoveryRunSpec{
					PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				},
			}
			Expect(k8sClient.Create(ctx, r)).To(Succeed())
			r.Status.Phase = phase
			r.Status.ClusterName = clusterName
			r.Status.RecoveryPointTime = rpt
			Expect(k8sClient.Status().Update(ctx, r)).To(Succeed())
			return r
		}

		restoringRun := makeRun("run-restoring", v1alpha1.RecoveryRunPhaseRestoring, "mint-watch-11111111", nil)
		_ = makeRun("run-verifying", v1alpha1.RecoveryRunPhaseVerifying, "mint-watch-22222222", nil)

		reconciler := &RecoveryRunReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
		}

		podForRestoring := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mint-watch-11111111-1-full-recovery-xyz12",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: "mint-watch-11111111",
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
		}
		podForVerifying := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mint-watch-22222222-1-full-recovery-xyz12",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: "mint-watch-22222222",
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
		}
		podNoCluster := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orphan-full-recovery-xyz12",
				Namespace: ns,
				Labels: map[string]string{
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
		}

		Expect(reconciler.mapFullRecoveryPodToRun(ctx, podForRestoring)).To(Equal([]reconcile.Request{
			{NamespacedName: types.NamespacedName{Namespace: ns, Name: restoringRun.Name}},
		}))
		Expect(reconciler.mapFullRecoveryPodToRun(ctx, podForVerifying)).To(BeEmpty())
		Expect(reconciler.mapFullRecoveryPodToRun(ctx, podNoCluster)).To(BeEmpty())

		restoringRun.Status.RecoveryPointTime = &now
		Expect(k8sClient.Status().Update(ctx, restoringRun)).To(Succeed())
		Expect(reconciler.mapFullRecoveryPodToRun(ctx, podForRestoring)).To(BeEmpty())

		quietRun := makeRun("run-quiet-rpo-read", v1alpha1.RecoveryRunPhaseRestoring, "mint-watch-11111111", nil)
		Expect(reconciler.mapFullRecoveryPodToRun(ctx, podForRestoring)).To(Equal([]reconcile.Request{
			{NamespacedName: types.NamespacedName{Namespace: ns, Name: quietRun.Name}},
		}))
		setRPOLogReadCondition(quietRun, false)
		Expect(k8sClient.Status().Update(ctx, quietRun)).To(Succeed())
		Expect(reconciler.mapFullRecoveryPodToRun(ctx, podForRestoring)).To(BeEmpty())
	})

	It("enriches failure message with sanitized cluster phase and pod container reasons on recovery timeout", func() {
		ns := createTestNamespace("run-diag-timeout")
		policy := newTestPolicy(ns, "diag-db", "0 3 * * *")
		policy.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 5 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 11, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "diag-db-timeout-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-pull1",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodPending
		recoveryPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: fullRecoveryJobRole,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason:  testReasonImagePullBackOff,
						Message: "secret registry-token=super-sensitive-value denied",
					},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		now := startTime.Add(10 * time.Minute)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Message).To(ContainSubstring(recoveryTimeoutMsg))
		Expect(run.Status.Message).To(ContainSubstring(testClusterPhaseSettingUp))
		Expect(run.Status.Message).To(ContainSubstring(testReasonImagePullBackOff))
		Expect(run.Status.Message).NotTo(ContainSubstring("super-sensitive-value"))
		Expect(run.Status.Message).NotTo(ContainSubstring("registry-token"))
	})

	It("enriches generic verification Job failure message with sanitized pod diagnostics", func() {
		ns := createTestNamespace("run-diag-verify")
		policy := newTestPolicy(ns, "diag-verify-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 11, 30, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "diag-verify-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		jobName := naming.VerifyJobName(clusterName)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		job := newMinimalJob(ns, jobName, run.Name)
		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		job.Status.Failed = 1
		Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())

		verifyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-pod",
				Namespace: ns,
				Labels: map[string]string{
					jobNameLabel:     jobName,
					naming.LabelRun:  run.Name,
					naming.LabelRole: verifyContainerName,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  verifyContainerName,
						Image: testWorkerImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, verifyPod)).To(Succeed())
		verifyPod.Status.Phase = corev1.PodFailed
		verifyPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: verifyContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						Reason:   testReasonOOMKilled,
						ExitCode: 137,
						Message:  "non-json crash detail with pii=123",
					},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, verifyPod)).To(Succeed())

		now := startTime.Add(time.Minute)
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
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Message).To(ContainSubstring(genericVerifyFailureMsg))
		Expect(run.Status.Message).To(ContainSubstring(testReasonOOMKilled + "(exit=137)"))
		Expect(run.Status.Message).NotTo(ContainSubstring("pii=123"))
	})

	It("retains failed Cluster and Job until retainUntil when retainFailedFor is set, freeing slot and finalizer", func() {
		ns := createTestNamespace("run-retain-failed")
		policy := newTestPolicy(ns, "retain-db", "0 3 * * *")
		policy.Spec.Recovery.RetainFailedFor = &metav1.Duration{Duration: time.Hour}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		metrics.RunsTotal.Reset()
		DeferCleanup(metrics.RunsTotal.Reset)

		now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "retain-db-failed-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		jobName := naming.VerifyJobName(clusterName)

		cluster := newMinimalCluster(ns, clusterName, run.Name)
		job := newMinimalJob(ns, jobName, run.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, job)).To(Succeed())

		run.Status.Phase = v1alpha1.RecoveryRunPhaseCleaningUp
		run.Status.TerminalPhase = v1alpha1.RecoveryRunPhaseFailed
		run.Status.ClusterName = clusterName
		run.Status.PhaseStartedAt = &metav1.Time{Time: now}
		run.Status.Message = recoveryTimeoutMsg
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Phase.IsExecuting()).To(BeFalse())
		Expect(run.Status.RetainUntil).NotTo(BeNil())
		Expect(run.Status.RetainUntil.UTC()).To(Equal(now.Add(time.Hour)))
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeFalse())

		Expect(testutil.ToFloat64(metrics.RunsTotal.WithLabelValues(
			policy.Name,
			ns,
			string(v1alpha1.RecoveryRunPhaseFailed),
			"failed",
		))).To(Equal(1.0))

		// Both Cluster and verify Job must remain alive for post-mortem debugging.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, &cnpgv1.Cluster{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &batchv1.Job{})).To(Succeed())
	})

	It("deletes Cluster and Job immediately when a failed RecoveryRun is manually deleted despite retainFailedFor", func() {
		ns := createTestNamespace("run-retain-delete")
		policy := newTestPolicy(ns, "retain-del-db", "0 3 * * *")
		policy.Spec.Recovery.RetainFailedFor = &metav1.Duration{Duration: time.Hour}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		now := time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "retain-del-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		jobName := naming.VerifyJobName(clusterName)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: now}
		run.Status.PhaseStartedAt = &metav1.Time{Time: now}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster := newMinimalCluster(ns, clusterName, run.Name)
		job := newMinimalJob(ns, jobName, run.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, job)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		// Manually delete the active RecoveryRun; finalizer keeps it alive until cleanup finishes.
		Expect(k8sClient.Delete(ctx, run)).To(Succeed())
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.DeletionTimestamp.IsZero()).To(BeFalse())

		// Pass 1: transitions deleted run to CleaningUp (TerminalPhase=Failed).
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.RetainUntil).To(BeNil())

		// Pass 2: deletes Cluster and Job immediately instead of retaining them.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, &cnpgv1.Cluster{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &batchv1.Job{}))).To(BeTrue())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.RetainUntil).To(BeNil())

		// Pass 3: observes both gone, removes finalizer, and RecoveryRun disappears from API server.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, req.NamespacedName, &v1alpha1.RecoveryRun{}))).To(BeTrue())
	})

	It("enqueues only same-namespace Queued RecoveryRuns in enqueueQueuedOnTerminal", func() {
		ns1 := createTestNamespace("run-enqueue-1")
		ns2 := createTestNamespace("run-enqueue-2")

		createRunWithPhase := func(ns, name string, phase v1alpha1.RecoveryRunPhase) *v1alpha1.RecoveryRun {
			r := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
				},
				Spec: v1alpha1.RecoveryRunSpec{
					PolicyRef: corev1.LocalObjectReference{Name: "some-policy"},
				},
			}
			Expect(k8sClient.Create(ctx, r)).To(Succeed())
			r.Status.Phase = phase
			Expect(k8sClient.Status().Update(ctx, r)).To(Succeed())
			return r
		}

		queuedInNS1 := createRunWithPhase(ns1, "queued-ns1", v1alpha1.RecoveryRunPhaseQueued)
		restoringInNS1 := createRunWithPhase(ns1, "restoring-ns1", v1alpha1.RecoveryRunPhaseRestoring)
		terminalInNS1 := createRunWithPhase(ns1, "done-ns1", v1alpha1.RecoveryRunPhaseSucceeded)
		_ = createRunWithPhase(ns2, "queued-ns2", v1alpha1.RecoveryRunPhaseQueued)

		reconciler := &RecoveryRunReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
		}

		// Non-terminal trigger produces no requests.
		Expect(reconciler.enqueueQueuedOnTerminal(ctx, restoringInNS1)).To(BeNil())

		// Terminal trigger enqueues only the Queued run in ns1.
		reqs := reconciler.enqueueQueuedOnTerminal(ctx, terminalInNS1)
		Expect(reqs).To(ConsistOf(reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns1, Name: queuedInNS1.Name},
		}))
	})

	It("reads verify worker termination result via uncached APIReader when cached Pod list lags", func() {
		ns := createTestNamespace("run-verify-cache-lag")
		jobName := "mint-lag-verify-job"
		runName := "lag-verify-run"

		expectedRes := worker.Result{
			Passed:           false,
			AmcheckPassed:    true,
			AssertionsPassed: false,
			Message:          `assertion "row_count" failed: assertion evaluated to false`,
		}
		termJSON, err := json.Marshal(expectedRes)
		Expect(err).NotTo(HaveOccurred())

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-abcde",
				Namespace: ns,
				Labels: map[string]string{
					jobNameLabel:     jobName,
					naming.LabelRun:  runName,
					naming.LabelRole: "verify",
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{Name: verifyContainerName, Image: testWorkerImage},
				},
			},
		}
		Expect(k8sClient.Create(ctx, pod)).To(Succeed())
		pod.Status.Phase = corev1.PodFailed
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: verifyContainerName,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 1,
						Message:  string(termJSON),
					},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:    &stalePodListClient{Client: k8sClient},
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
		}

		got, err := reconciler.readVerifyWorkerResult(ctx, ns, jobName, runName, false)
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(Equal(expectedRes))
	})

	It("handles 409 Conflict quietly in Pending, Queued, and Restoring phases and patches finalizer", func() {
		ns := createTestNamespace("run-conflict-active-phases")
		policy := newTestPolicy(ns, "active-conflict-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		now := time.Date(2026, 6, 1, 14, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "active-conflict-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		conflictClient := &conflictInjectingClient{Client: k8sClient}
		reconciler := &RecoveryRunReconciler{
			Client:        conflictClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("Pending: 409 on finalizer Patch requeues quietly")
		conflictClient.patchConflicts = 1
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.patchConflicts).To(Equal(0))

		By("Pending: 409 on Status().Update requeues quietly after adding finalizer")
		conflictClient.statusUpdateConflicts = 1
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.statusUpdateConflicts).To(Equal(0))

		By("Pending -> Queued succeeds")
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		By("Queued: 409 on Status().Update requeues quietly")
		conflictClient.statusUpdateConflicts = 1
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.statusUpdateConflicts).To(Equal(0))

		By("Queued -> Restoring succeeds")
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		By("Restoring: mark Cluster healthy and inject 409 on Status().Update")
		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &cluster)).To(Succeed())

		conflictClient.statusUpdateConflicts = 1
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.statusUpdateConflicts).To(Equal(0))
	})

	It("avoids duplicate Cluster and verify Job deletes and logs when informer cache lags behind APIReader", func() {
		ns := createTestNamespace("run-cleanup-cache-lag")
		clusterName := "mint-cache-lag-cluster"
		jobName := naming.VerifyJobName(clusterName)

		cluster := newMinimalCluster(ns, clusterName, "lag-run")
		// Attach a finalizer so the Cluster stays in Terminating with DeletionTimestamp set after Delete.
		cluster.Finalizers = []string{"test.cnpg-mint.io/hold-termination"}
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		DeferCleanup(func() {
			var cur cnpgv1.Cluster
			if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, &cur); err == nil {
				cur.Finalizers = nil
				_ = k8sClient.Update(ctx, &cur)
				_ = k8sClient.Delete(ctx, &cur)
			}
		})

		job := newMinimalJob(ns, jobName, "lag-run")
		Expect(k8sClient.Create(ctx, job)).To(Succeed())

		staleClient := &staleCleanupClient{
			Client:       k8sClient,
			staleCluster: cluster.DeepCopy(),
			staleJob:     job.DeepCopy(),
		}
		reconciler := &RecoveryRunReconciler{
			Client:    staleClient,
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
		}

		var logs []string
		logger := funcr.New(func(_, args string) {
			logs = append(logs, args)
		}, funcr.Options{})
		logCtx := logf.IntoContext(ctx, logger)

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lag-run",
				Namespace: ns,
			},
			Status: v1alpha1.RecoveryRunStatus{
				ClusterName: clusterName,
			},
		}

		// Pass 1: issues Delete once for each resource and logs once.
		gone, err := reconciler.ensureClusterDeleted(logCtx, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(gone).To(BeFalse())
		Expect(staleClient.clusterDeletes).To(Equal(1))

		gone, err = reconciler.ensureVerifyJobDeleted(logCtx, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(gone).To(BeFalse())
		Expect(staleClient.jobDeletes).To(Equal(1))

		// Pass 2: staleClient.Get still returns pre-delete snapshots with empty DeletionTimestamp,
		// but APIReader sees live Termination / NotFound so neither Delete nor Info log repeats.
		gone, err = reconciler.ensureClusterDeleted(logCtx, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(gone).To(BeFalse())
		Expect(staleClient.clusterDeletes).To(Equal(1))

		gone, err = reconciler.ensureVerifyJobDeleted(logCtx, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(gone).To(BeTrue())
		Expect(staleClient.jobDeletes).To(Equal(1))

		clusterLogCount := 0
		jobLogCount := 0
		for _, entry := range logs {
			if strings.Contains(entry, "Deleted quarantine Cluster") {
				clusterLogCount++
			}
			if strings.Contains(entry, "Deleted verify Job") {
				jobLogCount++
			}
		}
		Expect(clusterLogCount).To(Equal(1))
		Expect(jobLogCount).To(Equal(1))
	})

	It("treats NotFound during Cluster and verify Job Delete as gone without logging deletion", func() {
		ns := createTestNamespace("run-cleanup-delete-notfound")
		clusterName := "mint-notfound-cluster"
		jobName := naming.VerifyJobName(clusterName)

		cluster := newMinimalCluster(ns, clusterName, "notfound-run")
		job := newMinimalJob(ns, jobName, "notfound-run")
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		Expect(k8sClient.Create(ctx, job)).To(Succeed())

		notFoundClient := &staleCleanupClient{
			Client:         k8sClient,
			deleteNotFound: true,
		}
		reconciler := &RecoveryRunReconciler{
			Client:    notFoundClient,
			APIReader: k8sClient,
			Scheme:    k8sClient.Scheme(),
		}

		var logs []string
		logger := funcr.New(func(_, args string) {
			logs = append(logs, args)
		}, funcr.Options{})
		logCtx := logf.IntoContext(ctx, logger)

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "notfound-run",
				Namespace: ns,
			},
			Status: v1alpha1.RecoveryRunStatus{
				ClusterName: clusterName,
			},
		}

		gone, err := reconciler.ensureClusterDeleted(logCtx, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(gone).To(BeTrue())

		gone, err = reconciler.ensureVerifyJobDeleted(logCtx, run)
		Expect(err).NotTo(HaveOccurred())
		Expect(gone).To(BeTrue())

		Expect(logs).To(BeEmpty())
	})

	It("treats NotFound as a no-op in removeFinalizer", func() {
		ns := createTestNamespace("run-finalizer-notfound")
		reconciler := &RecoveryRunReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
		}

		ghost := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "nonexistent-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
		}
		conflicted, err := reconciler.removeFinalizer(ctx, ghost)
		Expect(err).NotTo(HaveOccurred())
		Expect(conflicted).To(BeFalse())
	})

	It("streams pod logs through KubeClient when PodLogStreamer is nil", func() {
		fakeClient := k8sfake.NewClientset()
		reconciler := &RecoveryRunReconciler{
			Client:     k8sClient,
			KubeClient: fakeClient,
			Scheme:     k8sClient.Scheme(),
		}

		stream, err := reconciler.streamPodLogs(ctx, "default", "sample-pod", fullRecoveryJobRole)
		Expect(err).NotTo(HaveOccurred())
		Expect(stream).NotTo(BeNil())
		data, readErr := io.ReadAll(stream)
		Expect(readErr).NotTo(HaveOccurred())
		Expect(string(data)).To(Equal("fake logs"))
		Expect(stream.Close()).To(Succeed())

		var logOpts *corev1.PodLogOptions
		for _, act := range fakeClient.Actions() {
			if act.GetSubresource() != "log" {
				continue
			}
			genAct, ok := act.(k8stesting.GenericAction)
			Expect(ok).To(BeTrue())
			opts, ok := genAct.GetValue().(*corev1.PodLogOptions)
			Expect(ok).To(BeTrue())
			logOpts = opts
		}
		Expect(logOpts).NotTo(BeNil())
		Expect(logOpts.Container).To(Equal(fullRecoveryJobRole))
		Expect(logOpts.TailLines).NotTo(BeNil())
		Expect(*logOpts.TailLines).To(Equal(int64(5000)))
		Expect(logOpts.LimitBytes).NotTo(BeNil())
		Expect(*logOpts.LimitBytes).To(Equal(int64(4194304)))
	})

	It("registers RecoveryRunReconciler and RecoveryPolicyReconciler with a controller-runtime Manager", func() {
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Scheme: scheme.Scheme,
			Metrics: metricsserver.Options{
				BindAddress: "0",
			},
		})
		Expect(err).NotTo(HaveOccurred())

		Expect((&RecoveryRunReconciler{
			Client:        mgr.GetClient(),
			APIReader:     mgr.GetAPIReader(),
			Scheme:        mgr.GetScheme(),
			MaxConcurrent: 1,
		}).SetupWithManager(mgr)).To(Succeed())

		Expect((&RecoveryPolicyReconciler{
			Client: mgr.GetClient(),
			Scheme: mgr.GetScheme(),
		}).SetupWithManager(mgr)).To(Succeed())
	})

	It("fails fast on 422 Invalid and 400 BadRequest Cluster create errors so queued runs proceed immediately", func() {
		ns := createTestNamespace("run-failfast-cluster")
		policy := newTestPolicy(ns, "failfast-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC)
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

		run1 := makeQueuedRun("run-invalid", t0)
		run2 := makeQueuedRun("run-next", t0.Add(time.Minute))
		run3 := makeQueuedRun("run-badrequest", t0.Add(2*time.Minute))

		req1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run1.Name}}
		req2 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run2.Name}}
		req3 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run3.Name}}

		errClient := &clusterCreateErrorClient{
			Client:            k8sClient,
			targetClusterName: run1.Status.ClusterName,
			err: apierrors.NewInvalid(
				schema.GroupKind{Group: "postgresql.cnpg.io", Kind: "Cluster"},
				run1.Status.ClusterName,
				field.ErrorList{field.Invalid(field.NewPath("spec", "storage", "size"), "bad", "invalid storage size")},
			),
		}

		now := t0.Add(2 * time.Minute)
		reconciler := &RecoveryRunReconciler{
			Client:        errClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}

		By("422 Invalid on run1 transitions Queued -> CleaningUp immediately instead of waiting 12h queueTimeout")
		_, err := reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req1.NamespacedName, run1)).To(Succeed())
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run1.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run1.Status.Message).To(ContainSubstring("Quarantine Cluster rejected by API server"))

		By("finishing run1 cleanup to Failed frees the slot for run2")
		_, err = reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req1.NamespacedName, run1)).To(Succeed())
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(controllerutil.ContainsFinalizer(run1, naming.FinalizerName)).To(BeFalse())

		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		// Complete run2 so run3 can acquire the slot and test 400 BadRequest as well.
		run2.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
		Expect(k8sClient.Status().Update(ctx, run2)).To(Succeed())

		By("400 BadRequest on run3 also fails fast to CleaningUp")
		errClient.targetClusterName = run3.Status.ClusterName
		errClient.err = apierrors.NewBadRequest("malformed cluster spec")
		_, err = reconciler.Reconcile(ctx, req3)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req3.NamespacedName, run3)).To(Succeed())
		Expect(run3.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run3.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run3.Status.Message).To(ContainSubstring("Quarantine Cluster rejected by API server"))
	})

	It("preserves existing Cluster CreationTimestamp as RecoveryStartedAt when Cluster Create returns AlreadyExists", func() {
		ns := createTestNamespace("run-already-exists-rto")
		policy := newTestPolicy(ns, "rto-exists-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rto-exists-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		cluster := newMinimalCluster(ns, clusterName, run.Name)
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: clusterName}, cluster)).To(Succeed())
		Expect(cluster.CreationTimestamp.IsZero()).To(BeFalse())

		t0 := cluster.CreationTimestamp.UTC()
		run.Status.Phase = v1alpha1.RecoveryRunPhaseQueued
		run.Status.QueuedAt = &metav1.Time{Time: t0}
		run.Status.PhaseStartedAt = &metav1.Time{Time: t0}
		run.Status.ClusterName = clusterName
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		// Advance clock by 25s to simulate a retry after a prior 409 Conflict on Status().Update.
		now := t0.Add(25 * time.Second)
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
		Expect(run.Status.RecoveryStartedAt.UTC()).To(Equal(cluster.CreationTimestamp.UTC()))
	})

	It("records succeeded metric when CleaningUp completes with legacy DrillOnlySucceeded TerminalPhase", func() {
		ns := createTestNamespace("run-legacy-cleanup-metric")
		policy := newTestPolicy(ns, "legacy-metric-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		metrics.RunsTotal.Reset()
		DeferCleanup(metrics.RunsTotal.Reset)

		now := time.Date(2026, 6, 1, 16, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "legacy-cleanup-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		run.Status.Phase = v1alpha1.RecoveryRunPhaseCleaningUp
		run.Status.TerminalPhase = v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		run.Status.ClusterName = naming.ClusterName(policy.Name, run.Name)
		run.Status.PhaseStartedAt = &metav1.Time{Time: now}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}})
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseDrillOnlySucceeded))
		Expect(testutil.ToFloat64(metrics.RunsTotal.WithLabelValues(
			policy.Name,
			ns,
			string(v1alpha1.RecoveryRunPhaseDrillOnlySucceeded),
			"succeeded",
		))).To(Equal(1.0))
	})

	It("clamps RPO to 0 when WAL replay timestamp is past RecoveryStartedAt", func() {
		ns := createTestNamespace("run-rpo-clamp")
		policy := newTestPolicy(ns, "rpo-clamp-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(false)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 5 * time.Minute}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-clamp-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-clamp",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodSucceeded
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		now := time.Date(2026, 6, 1, 3, 1, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				if podName == recoveryPod.Name && containerName == fullRecoveryJobRole {
					logLine := `{"record":{"message":"last completed transaction was at log time 2026-06-01 03:00:15.000000+00"}}` + "\n"
					return io.NopCloser(strings.NewReader(logLine)), nil
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(time.Date(2026, 6, 1, 3, 0, 15, 0, time.UTC)))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RPOSeconds).NotTo(BeNil())
		Expect(*run.Status.Drill.RPOSeconds).To(Equal(int64(0)))
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(run.Status.Conditions, conditionRPOLogRead)).To(BeTrue())
	})

	It("does not stream Running full-recovery pod logs until container terminates", func() {
		ns := createTestNamespace("run-running-pod-skip")
		policy := newTestPolicy(ns, "rpo-running-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-running-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-run1",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodRunning
		recoveryPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: fullRecoveryJobRole,
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{
						StartedAt: metav1.NewTime(startTime),
					},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		now := startTime.Add(30 * time.Second)
		var streamCalls []string
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				streamCalls = append(streamCalls, podName+"/"+containerName)
				if podName == recoveryPod.Name && containerName == fullRecoveryJobRole {
					logLine := `{"record":{"message":"last completed transaction was at log time 2026-06-01 02:59:30.000000+00"}}` + "\n"
					return io.NopCloser(strings.NewReader(logLine)), nil
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("ignoring Running full-recovery pod while container has not terminated")
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(BeEmpty())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.RecoveryPointTime).To(BeNil())

		By("streaming once after full-recovery pod transitions to PodSucceeded")
		recoveryPod.Status.Phase = corev1.PodSucceeded
		recoveryPod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name: fullRecoveryJobRole,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 0},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		now = now.Add(10 * time.Second)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(Equal([]string{recoveryPod.Name + "/" + fullRecoveryJobRole}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(time.Date(2026, 6, 1, 2, 59, 30, 0, time.UTC)))
	})

	It("fails closed across Restoring -> Verifying when recovery log read errors and rpoThreshold is set", func() {
		ns := createTestNamespace("run-rpo-log-error")
		policy := newTestPolicy(ns, "rpo-logerr-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: time.Hour}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-logerr-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		now := startTime.Add(time.Minute)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
				return nil, errors.New("apiserver stream timeout")
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("recording RPOLogRead=False while still creating verify Job")
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseVerifying))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RPOSeconds).To(BeNil())
		cond := meta.FindStatusCondition(run.Status.Conditions, conditionRPOLogRead)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("LogReadFailed"))

		jobName := naming.VerifyJobName(clusterName)
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job)).To(Succeed())

		By("running verify Job to completion and failing drill closed in reconcileVerifying")
		markVerifyJobSucceeded(ns, jobName, run.Name, &job)

		now = now.Add(20 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Drill.AmcheckPassed).To(Equal(new(true)))
		Expect(run.Status.Drill.AssertionsPassed).To(Equal(new(true)))
		Expect(run.Status.Drill.Passed).To(BeFalse())
		const logReadErrMsg = "RPO could not be verified: failed to read PostgreSQL recovery logs"
		Expect(run.Status.Drill.Message).To(ContainSubstring(logReadErrMsg))
		Expect(run.Status.Message).To(ContainSubstring(logReadErrMsg))
	})

	It("enforces verify.requireRPO on quiet DB with and without rpoThreshold while skipping when requireRPO is false", func() {
		const (
			quietLogPayload  = `{"record":{"message":"database system is ready to accept connections"}}` + "\n"
			requireRPOErrMsg = "RPO timestamp required (requireRPO=true), none found in recovery logs"
			logReadFailedMsg = "RPO could not be verified: failed to read PostgreSQL recovery logs"
		)

		runScenario := func(suffix string, verifySpec v1alpha1.VerifySpec, streamErr error) *v1alpha1.RecoveryRun {
			ns := createTestNamespace("run-req-rpo-" + suffix)
			policy := newTestPolicy(ns, "req-rpo-"+suffix, "0 3 * * *")
			policy.Spec.Verify = verifySpec
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())

			startTime := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
			run := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "req-rpo-run-" + suffix,
					Namespace:  ns,
					Finalizers: []string{naming.FinalizerName},
				},
				Spec: v1alpha1.RecoveryRunSpec{
					PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				},
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())

			clusterName := naming.ClusterName(policy.Name, run.Name)
			run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
			run.Status.ClusterName = clusterName
			run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
			run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
			Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

			cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
			cluster.Status.Phase = cnpgv1.PhaseHealthy
			Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

			now := startTime.Add(time.Minute)
			reconciler := &RecoveryRunReconciler{
				Client:        k8sClient,
				APIReader:     k8sClient,
				Scheme:        k8sClient.Scheme(),
				MaxConcurrent: 1,
				WorkerImage:   testWorkerImage,
				Clock:         func() time.Time { return now },
				PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
					if streamErr != nil {
						return nil, streamErr
					}
					return io.NopCloser(strings.NewReader(quietLogPayload)), nil
				},
			}
			req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

			_, err = reconciler.Reconcile(ctx, req)
			Expect(err).NotTo(HaveOccurred())
			Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())

			if verifySpec.IsEnabled() {
				Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseVerifying))
				jobName := naming.VerifyJobName(clusterName)
				var job batchv1.Job
				Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job)).To(Succeed())

				markVerifyJobSucceeded(ns, jobName, run.Name, &job)

				now = now.Add(15 * time.Second)
				_, err = reconciler.Reconcile(ctx, req)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
			}

			return run
		}

		By("skipping RPO check on quiet DB when requireRPO=false")
		runSkip := runScenario("skip", v1alpha1.VerifySpec{
			Enabled:      new(false),
			RPOThreshold: &metav1.Duration{Duration: 5 * time.Minute},
			RequireRPO:   false,
		}, nil)
		Expect(runSkip.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(runSkip.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(runSkip.Status.Drill.Passed).To(BeTrue())
		Expect(runSkip.Status.Drill.RPOSeconds).To(BeNil())
		Expect(meta.IsStatusConditionTrue(runSkip.Status.Conditions, conditionRPOLogRead)).To(BeTrue())

		By("failing on quiet DB when requireRPO=true even without rpoThreshold (verify enabled)")
		runReqNoThresh := runScenario("nothresh", v1alpha1.VerifySpec{
			Enabled:    new(true),
			RequireRPO: true,
		}, nil)
		Expect(runReqNoThresh.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(runReqNoThresh.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(runReqNoThresh.Status.Drill.Passed).To(BeFalse())
		Expect(runReqNoThresh.Status.Drill.Message).To(ContainSubstring(requireRPOErrMsg))
		Expect(meta.IsStatusConditionTrue(runReqNoThresh.Status.Conditions, conditionRPOLogRead)).To(BeTrue())

		By("failing on quiet DB when requireRPO=true with rpoThreshold (verify disabled)")
		runReqWithThresh := runScenario("withthresh", v1alpha1.VerifySpec{
			Enabled:      new(false),
			RPOThreshold: &metav1.Duration{Duration: 5 * time.Minute},
			RequireRPO:   true,
		}, nil)
		Expect(runReqWithThresh.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(runReqWithThresh.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(runReqWithThresh.Status.Drill.Passed).To(BeFalse())
		Expect(runReqWithThresh.Status.Drill.Message).To(ContainSubstring(requireRPOErrMsg))

		By("failing closed with log-read error when requireRPO=true and verify.enabled=false")
		runLogErr := runScenario("logerr", v1alpha1.VerifySpec{
			Enabled:    new(false),
			RequireRPO: true,
		}, errors.New("stream read error"))
		Expect(runLogErr.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(runLogErr.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(runLogErr.Status.Drill.Passed).To(BeFalse())
		Expect(runLogErr.Status.Drill.Message).To(ContainSubstring(logReadFailedMsg))
		Expect(meta.IsStatusConditionFalse(runLogErr.Status.Conditions, conditionRPOLogRead)).To(BeTrue())
	})

	It("does not let a clean primary pod log mask a failed terminated full-recovery pod log read", func() {
		ns := createTestNamespace("run-rpo-full-err")
		policy := newTestPolicy(ns, "rpo-full-err-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(false)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: time.Hour}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-full-err-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-err1",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodSucceeded
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		primaryPodName := naming.PrimaryPodName(clusterName)
		var streamCalls []string
		now := startTime.Add(time.Minute)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				streamCalls = append(streamCalls, podName+"/"+containerName)
				if podName == primaryPodName && containerName == postgresContainer {
					return io.NopCloser(strings.NewReader(`{"record":{"message":"database system is ready to accept connections"}}` + "\n")), nil
				}
				if podName == recoveryPod.Name && containerName == fullRecoveryJobRole {
					return nil, errors.New("full-recovery log stream failed")
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(streamCalls).To(ContainElement(primaryPodName + "/" + postgresContainer))
		Expect(streamCalls).To(ContainElement(recoveryPod.Name + "/" + fullRecoveryJobRole))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RPOSeconds).To(BeNil())
		Expect(run.Status.Drill.Passed).To(BeFalse())
		Expect(run.Status.Drill.Message).To(ContainSubstring("RPO could not be verified: failed to read PostgreSQL recovery logs"))
		cond := meta.FindStatusCondition(run.Status.Conditions, conditionRPOLogRead)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("LogReadFailed"))
	})

	It("fails closed when verify Job completes with missing verify pod or empty termination message", func() {
		const missingTermMsg = "Verification worker exited without valid JSON termination result"

		runScenario := func(suffix string, createPod bool) {
			ns := createTestNamespace("run-verify-nojson-" + suffix)
			policy := newTestPolicy(ns, "verify-nojson-"+suffix, "0 3 * * *")
			policy.Spec.Verify.Enabled = new(true)
			Expect(k8sClient.Create(ctx, policy)).To(Succeed())

			startTime := time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC)
			run := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "verify-nojson-run-" + suffix,
					Namespace:  ns,
					Finalizers: []string{naming.FinalizerName},
				},
				Spec: v1alpha1.RecoveryRunSpec{
					PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				},
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())

			clusterName := naming.ClusterName(policy.Name, run.Name)
			jobName := naming.VerifyJobName(clusterName)
			run.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
			run.Status.ClusterName = clusterName
			run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
			run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
			run.Status.Drill = &v1alpha1.DrillStatus{
				RTOSeconds: new(int64(10)),
			}
			Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

			job := newMinimalJob(ns, jobName, run.Name)
			Expect(k8sClient.Create(ctx, job)).To(Succeed())
			job.Status.Succeeded = 1
			Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())

			if createPod {
				verifyPod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      jobName + "-pod",
						Namespace: ns,
						Labels: map[string]string{
							jobNameLabel:     jobName,
							naming.LabelRun:  run.Name,
							naming.LabelRole: verifyContainerName,
						},
					},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers: []corev1.Container{
							{Name: verifyContainerName, Image: testWorkerImage},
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
								Message:  "",
							},
						},
					},
				}
				Expect(k8sClient.Status().Update(ctx, verifyPod)).To(Succeed())
			}

			now := startTime.Add(30 * time.Second)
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
			Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
			Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
			Expect(run.Status.Drill).NotTo(BeNil())
			Expect(run.Status.Drill.Passed).To(BeFalse())
			Expect(run.Status.Drill.AmcheckPassed).To(Equal(new(false)))
			Expect(run.Status.Drill.AssertionsPassed).To(Equal(new(false)))
			Expect(run.Status.Drill.Message).To(ContainSubstring(missingTermMsg))
			Expect(run.Status.Message).To(ContainSubstring(missingTermMsg))
		}

		By("failing closed when verify pod is missing")
		runScenario("missing", false)

		By("failing closed when verify pod has empty termination message")
		runScenario("empty", true)
	})

	It("fails closed when verify Job completes with invalid non-JSON termination message", func() {
		ns := createTestNamespace("run-verify-badjson")
		policy := newTestPolicy(ns, "verify-badjson-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 15, 30, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "verify-badjson-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		jobName := naming.VerifyJobName(clusterName)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		run.Status.Drill = &v1alpha1.DrillStatus{
			RTOSeconds: new(int64(10)),
		}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		job := newMinimalJob(ns, jobName, run.Name)
		Expect(k8sClient.Create(ctx, job)).To(Succeed())
		job.Status.Succeeded = 1
		Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())

		verifyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-pod",
				Namespace: ns,
				Labels: map[string]string{
					jobNameLabel:     jobName,
					naming.LabelRun:  run.Name,
					naming.LabelRole: verifyContainerName,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{Name: verifyContainerName, Image: testWorkerImage},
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
						Message:  "{not-valid-json",
					},
				},
			},
		}
		Expect(k8sClient.Status().Update(ctx, verifyPod)).To(Succeed())

		now := startTime.Add(30 * time.Second)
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

		const badJSONMsg = "Verification worker wrote invalid JSON termination result"
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeFalse())
		Expect(run.Status.Drill.AmcheckPassed).To(Equal(new(false)))
		Expect(run.Status.Drill.AssertionsPassed).To(Equal(new(false)))
		Expect(run.Status.Drill.Message).To(ContainSubstring(badJSONMsg))
		Expect(run.Status.Message).To(ContainSubstring(badJSONMsg))
	})

	It("preserves early RPOLogRead=False across full-recovery pod deletion before PhaseHealthy", func() {
		ns := createTestNamespace("run-early-rpo-fail")
		policy := newTestPolicy(ns, "rpo-early-fail-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(false)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 5 * time.Minute}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 16, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-early-fail-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-errgc",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodSucceeded
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		primaryPodName := naming.PrimaryPodName(clusterName)
		var streamCalls []string
		now := startTime.Add(30 * time.Second)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				streamCalls = append(streamCalls, podName+"/"+containerName)
				if podName == recoveryPod.Name && containerName == fullRecoveryJobRole {
					return nil, errors.New("full-recovery stream error")
				}
				if podName == primaryPodName && containerName == postgresContainer {
					return io.NopCloser(strings.NewReader(`{"record":{"message":"database system is ready to accept connections"}}` + "\n")), nil
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("persisting RPOLogRead=False when full-recovery log streaming fails while Restoring")
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(Equal([]string{recoveryPod.Name + "/" + fullRecoveryJobRole}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		cond := meta.FindStatusCondition(run.Status.Conditions, conditionRPOLogRead)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("LogReadFailed"))
		rvAfterFirst := run.ResourceVersion

		By("retrying log read without redundant status writes if full-recovery pod still fails")
		now = now.Add(10 * time.Second)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(HaveLen(2))
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.ResourceVersion).To(Equal(rvAfterFirst))

		By("deleting full-recovery pod before PhaseHealthy and verifying clean primary logs do not mask the failure")
		Expect(k8sClient.Delete(ctx, recoveryPod)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		now = now.Add(20 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(streamCalls).To(ContainElement(primaryPodName + "/" + postgresContainer))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeFalse())
		Expect(run.Status.Drill.RPOSeconds).To(BeNil())
		Expect(run.Status.Drill.Message).To(ContainSubstring("RPO could not be verified: failed to read PostgreSQL recovery logs"))
		cond = meta.FindStatusCondition(run.Status.Conditions, conditionRPOLogRead)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
	})

	It("persists RPOLogRead=True on quiet DB during Restoring and skips redundant log streaming", func() {
		ns := createTestNamespace("run-early-rpo-quiet")
		policy := newTestPolicy(ns, "rpo-early-quiet-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(false)
		policy.Spec.Verify.RequireRPO = false
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 6, 1, 17, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "rpo-early-quiet-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		cluster, err := cnpg.BuildQuarantineCluster(policy, run, clusterName)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		cluster.Status.Phase = testClusterPhaseSettingUp
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		recoveryPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      clusterName + "-1-full-recovery-quiet",
				Namespace: ns,
				Labels: map[string]string{
					cnpgClusterLabel: clusterName,
					cnpgJobRoleLabel: fullRecoveryJobRole,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{
						Name:  fullRecoveryJobRole,
						Image: testPostgresImage,
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, recoveryPod)).To(Succeed())
		recoveryPod.Status.Phase = corev1.PodSucceeded
		Expect(k8sClient.Status().Update(ctx, recoveryPod)).To(Succeed())

		var streamCalls []string
		now := startTime.Add(30 * time.Second)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, podName, containerName string) (io.ReadCloser, error) {
				streamCalls = append(streamCalls, podName+"/"+containerName)
				if podName == recoveryPod.Name && containerName == fullRecoveryJobRole {
					return io.NopCloser(strings.NewReader(`{"record":{"message":"database system is ready to accept connections"}}` + "\n")), nil
				}
				return nil, apierrors.NewNotFound(corev1.Resource("pods"), podName)
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		By("persisting RPOLogRead=True on clean quiet full-recovery log read while Restoring")
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(Equal([]string{recoveryPod.Name + "/" + fullRecoveryJobRole}))

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.RecoveryPointTime).To(BeNil())
		Expect(meta.IsStatusConditionTrue(run.Status.Conditions, conditionRPOLogRead)).To(BeTrue())
		rvAfterFirst := run.ResourceVersion

		By("performing 0 additional PodLogStreamer calls on subsequent Restoring Reconcile")
		now = now.Add(10 * time.Second)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(activePollInterval))
		Expect(streamCalls).To(HaveLen(1))
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.ResourceVersion).To(Equal(rvAfterFirst))

		By("succeeding at PhaseHealthy even after full-recovery pod is deleted and primary pod is absent")
		Expect(k8sClient.Delete(ctx, recoveryPod)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

		now = now.Add(20 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(meta.IsStatusConditionTrue(run.Status.Conditions, conditionRPOLogRead)).To(BeTrue())
	})

	It("executes a forensic RecoveryRun (recoveryTarget + skipVerify + keepClusterFor) and reaps Cluster after RetainUntil", func() {
		ns := createTestNamespace("run-forensic")
		policy := newTestPolicy(ns, "forensic-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RTOThreshold = &metav1.Duration{Duration: time.Second}
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: time.Second}
		policy.Spec.Verify.RequireRPO = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "forensic-pitr-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTime: testCELTargetTime,
				},
				SkipVerify:     true,
				KeepClusterFor: &metav1.Duration{Duration: 2 * time.Hour},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		now := time.Date(2026, 6, 15, 9, 0, 0, 0, time.UTC)
		rec := events.NewFakeRecorder(32)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			Recorder:      rec,
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		// Pending -> Queued
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Queued -> Restoring
		now = now.Add(5 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))

		var cluster cnpgv1.Cluster
		clusterKey := types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}
		Expect(k8sClient.Get(ctx, clusterKey, &cluster)).To(Succeed())
		Expect(cluster.Spec.EnableSuperuserAccess).NotTo(BeNil())
		Expect(*cluster.Spec.EnableSuperuserAccess).To(BeFalse())
		Expect(cluster.Spec.Bootstrap).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery.RecoveryTarget).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery.RecoveryTarget.TargetTime).To(Equal(testCELTargetTime))

		By("skipping verification Job and RTO/RPO thresholds when Cluster reaches PhaseHealthy")
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &cluster)).To(Succeed())

		now = now.Add(45 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.VerifyStartedAt).To(BeNil())
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.Message).To(Equal("Recovery succeeded (verification skipped)"))

		jobKey := types.NamespacedName{Namespace: ns, Name: naming.VerifyJobName(run.Status.ClusterName)}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, jobKey, &batchv1.Job{}))).To(BeTrue())

		By("retaining quarantine Cluster on Succeeded with RetainUntil = now + 2h")
		now = now.Add(2 * time.Second)
		expectedRetainUntil := now.Add(2 * time.Hour)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.RetainUntil).NotTo(BeNil())
		Expect(run.Status.RetainUntil.UTC()).To(Equal(expectedRetainUntil))
		Expect(run.Status.Timings).NotTo(BeNil())
		Expect(run.Status.Timings.VerifySeconds).To(BeNil())
		Expect(run.Status.Timings.QueueSeconds).To(Equal(new(int64(5))))
		Expect(run.Status.Timings.RestoreSeconds).To(Equal(new(int64(45))))
		Expect(run.Status.Timings.CleanupSeconds).To(Equal(new(int64(2))))
		Expect(run.Status.Timings.TotalSeconds).To(Equal(new(int64(47))))
		Expect(controllerutil.ContainsFinalizer(run, naming.FinalizerName)).To(BeFalse())
		Expect(k8sClient.Get(ctx, clusterKey, &cnpgv1.Cluster{})).To(Succeed())

		evs := drainEvents(rec)
		Expect(evs).To(ContainElement(ContainSubstring("Normal DrillSucceeded")))
		Expect(evs).To(ContainElement(ContainSubstring(expectedRetainUntil.Format(time.RFC3339))))

		By("reaping the retained forensic Cluster and emitting RetentionExpired after RetainUntil expires")
		reaperRec := events.NewFakeRecorder(16)
		reaperNow := now.Add(time.Hour)
		reaper := &Reaper{
			Client:    k8sClient,
			APIReader: k8sClient,
			Recorder:  reaperRec,
			Namespace: ns,
			Clock:     func() time.Time { return reaperNow },
		}

		Expect(reaper.ReapOnce(ctx)).To(Succeed())
		Expect(k8sClient.Get(ctx, clusterKey, &cnpgv1.Cluster{})).To(Succeed())
		Expect(drainEvents(reaperRec)).To(BeEmpty())

		reaperNow = expectedRetainUntil.Add(time.Minute)
		Expect(reaper.ReapOnce(ctx)).To(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, clusterKey, &cnpgv1.Cluster{}))).To(BeTrue())
		reaperEvs := drainEvents(reaperRec)
		Expect(reaperEvs).To(HaveLen(1))
		Expect(reaperEvs[0]).To(ContainSubstring("Normal RetentionExpired"))
	})

	It("skips rpoThreshold and requireRPO on historical PITR runs (recoveryTarget set, skipVerify: false) while running verify Job", func() {
		ns := createTestNamespace("run-historical-pitr")
		policy := newTestPolicy(ns, "hist-pitr-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RTOThreshold = &metav1.Duration{Duration: 5 * time.Minute}
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 5 * time.Minute}
		policy.Spec.Verify.RequireRPO = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "hist-pitr-verify-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTime: testCELTargetTime,
				},
				SkipVerify: false,
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
				// Recovered transaction timestamp is 48h old (far exceeding 5m rpoThreshold).
				return io.NopCloser(strings.NewReader(
					`{"record":{"message":"last completed transaction was at log time 2026-12-14 00:00:00.000000+00"}}` + "\n",
				)), nil
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		// Pending -> Queued -> Restoring
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		now = now.Add(2 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		Expect(cluster.Spec.EnableSuperuserAccess).To(Equal(new(true)))
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &cluster)).To(Succeed())

		// Restoring -> Verifying
		now = now.Add(30 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseVerifying))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceTransaction))
		Expect(run.Status.Drill.RPOSeconds).NotTo(BeNil())
		Expect(*run.Status.Drill.RPOSeconds).To(BeNumerically(">", int64(3600)))

		jobName := naming.VerifyJobName(run.Status.ClusterName)
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job)).To(Succeed())
		markVerifyJobSucceeded(ns, jobName, run.Name, &job)

		// Verifying -> CleaningUp -> Succeeded
		now = now.Add(10 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.Drill.Passed).To(BeTrue())
	})

	It("falls back to BaseBackup RPO on quiet DBs and populates phase timings, verify timestamps, amcheck duration, and assertions", func() {
		ns := createTestNamespace("run-rpo-basebackup")
		policy := newTestPolicy(ns, "quiet-rpo-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RequireRPO = true
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 6 * time.Hour}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "quiet-rpo-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		tQueued := time.Date(2026, 6, 20, 4, 0, 0, 0, time.UTC)
		now := tQueued
		rec := events.NewFakeRecorder(32)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			Recorder:      rec,
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
				// Quiet DB: recovery log contains no transaction timestamp.
				return io.NopCloser(strings.NewReader(
					`{"record":{"message":"database system is ready to accept connections"}}` + "\n",
				)), nil
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		// Pending -> Queued at t=0
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Queued -> Restoring at t=+12s (QueueSeconds = 12)
		tRestoreStart := tQueued.Add(12 * time.Second)
		now = tRestoreStart
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		cluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &cluster)).To(Succeed())

		// Restoring -> Verifying at tRestoreStart+48s (RestoreSeconds = 48)
		tVerifyStart := tRestoreStart.Add(48 * time.Second)
		now = tVerifyStart
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseVerifying))
		Expect(run.Status.VerifyStartedAt).NotTo(BeNil())
		Expect(run.Status.VerifyStartedAt.UTC()).To(Equal(tVerifyStart))
		Expect(run.Status.Drill.RPOSeconds).To(BeNil())
		Expect(run.Status.Drill.RPOSource).To(BeEmpty())

		// Worker completes with BaseBackupTime = tRestoreStart - 2h (7200s), AmcheckDurationMillis, and Assertions.
		baseBackupTS := tRestoreStart.Add(-2 * time.Hour)
		amcheckMillis := int64(340)
		assertions := []v1alpha1.AssertionResult{
			{
				Name:           "orders_exists",
				Database:       "orders",
				Passed:         true,
				DurationMillis: 18,
			},
			{
				Name:           "ledger_balanced",
				Database:       "ledger",
				Passed:         true,
				DurationMillis: 25,
			},
		}
		workerPayload, err := json.Marshal(worker.Result{
			Passed:                true,
			AmcheckPassed:         true,
			AssertionsPassed:      true,
			AmcheckDurationMillis: &amcheckMillis,
			Assertions:            assertions,
			BaseBackupTime:        &baseBackupTS,
			Message:               "verification passed",
		})
		Expect(err).NotTo(HaveOccurred())

		jobName := naming.VerifyJobName(run.Status.ClusterName)
		var job batchv1.Job
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job)).To(Succeed())

		verifyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-pod",
				Namespace: ns,
				Labels: map[string]string{
					jobNameLabel:     jobName,
					naming.LabelRun:  run.Name,
					naming.LabelRole: verifyContainerName,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{
					{Name: verifyContainerName, Image: testWorkerImage},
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

		// Verifying -> CleaningUp at tVerifyStart+20s (VerifySeconds = 20)
		tVerifyEnd := tVerifyStart.Add(20 * time.Second)
		now = tVerifyEnd
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// CleaningUp Pass 1 issues deletes at tVerifyEnd
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// CleaningUp Pass 2 completes at tVerifyEnd+6s (CleanupSeconds = 6, TotalSeconds = 48+20+6 = 74)
		tComplete := tVerifyEnd.Add(6 * time.Second)
		now = tComplete
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(baseBackupTS))
		Expect(run.Status.VerifyStartedAt).NotTo(BeNil())
		Expect(run.Status.VerifyStartedAt.UTC()).To(Equal(tVerifyStart))
		Expect(run.Status.VerifyCompletedAt).NotTo(BeNil())
		Expect(run.Status.VerifyCompletedAt.UTC()).To(Equal(tVerifyEnd))

		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceBaseBackup))
		Expect(run.Status.Drill.RPOSeconds).To(Equal(new(int64(7200))))
		Expect(run.Status.Drill.AmcheckDurationMillis).To(Equal(new(int64(340))))
		Expect(run.Status.Drill.Assertions).To(Equal(assertions))

		Expect(run.Status.Timings).NotTo(BeNil())
		Expect(run.Status.Timings.QueueSeconds).To(Equal(new(int64(12))))
		Expect(run.Status.Timings.RestoreSeconds).To(Equal(new(int64(48))))
		Expect(run.Status.Timings.VerifySeconds).To(Equal(new(int64(20))))
		Expect(run.Status.Timings.CleanupSeconds).To(Equal(new(int64(6))))
		Expect(run.Status.Timings.TotalSeconds).To(Equal(new(int64(74))))

		By("emitting full happy-path lifecycle Events in order")
		evs := drainEvents(rec)
		Expect(evs).To(HaveLen(5))
		Expect(evs[0]).To(ContainSubstring("Normal Queued Queued waiting for execution slot"))
		Expect(evs[1]).To(ContainSubstring("Normal RecoveryStarted Created quarantine Cluster"))
		Expect(evs[2]).To(ContainSubstring("Normal RecoveryCompleted Quarantine Cluster"))
		Expect(evs[3]).To(ContainSubstring("Normal VerificationStarted Started verification Job"))
		Expect(evs[4]).To(ContainSubstring("Normal DrillSucceeded verification passed"))
	})

	It("emits RunTimedOut and DrillFailed Events without duplicating on 409 status conflict", func() {
		ns := createTestNamespace("run-failure-events")
		rec := events.NewFakeRecorder(32)
		now := time.Date(2026, 6, 21, 5, 0, 0, 0, time.UTC)

		By("emitting DrillFailed on Pending -> Failed when referenced RecoveryPolicy does not exist")
		missingPolicyRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "missing-pol-ev-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: "does-not-exist"},
			},
		}
		Expect(k8sClient.Create(ctx, missingPolicyRun)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			Recorder:      rec,
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		_, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: missingPolicyRun.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		evs := drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Warning DrillFailed RecoveryPolicy \"does-not-exist\" not found"))

		By("emitting RunTimedOut once (never on 409 Conflict) and DrillFailed on CleaningUp -> Failed")
		policy := newTestPolicy(ns, "ev-timeout-db", "0 3 * * *")
		policy.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 5 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		timedRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "ev-timed-out-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, timedRun)).To(Succeed())
		timedRun.Status.Phase = v1alpha1.RecoveryRunPhaseRestoring
		timedRun.Status.ClusterName = naming.ClusterName(policy.Name, timedRun.Name)
		timedRun.Status.RecoveryStartedAt = &metav1.Time{Time: now}
		timedRun.Status.PhaseStartedAt = &metav1.Time{Time: now}
		Expect(k8sClient.Status().Update(ctx, timedRun)).To(Succeed())

		now = now.Add(10 * time.Minute)
		timedReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: timedRun.Name}}

		// Inject 409 Conflict: no event must be emitted on the failed status update.
		reconciler.Client = &conflictInjectingClient{
			Client:                k8sClient,
			statusUpdateConflicts: 1,
		}
		_, err = reconciler.Reconcile(ctx, timedReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).To(BeEmpty())

		// Retry without conflict transitions to CleaningUp and emits RunTimedOut once.
		reconciler.Client = k8sClient
		_, err = reconciler.Reconcile(ctx, timedReq)
		Expect(err).NotTo(HaveOccurred())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Warning RunTimedOut " + recoveryTimeoutMsg))

		// Reconcile CleaningUp -> Failed emits DrillFailed.
		now = now.Add(2 * time.Second)
		_, err = reconciler.Reconcile(ctx, timedReq)
		Expect(err).NotTo(HaveOccurred())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Warning DrillFailed " + recoveryTimeoutMsg))
	})

	It("persists schemaCheck and healthChecks worker outcomes into RecoveryRun.status.drill", func() {
		ns := createTestNamespace("run-schema-health-status")
		policy := newTestPolicy(ns, "deep-verify-db", "0 3 * * *")
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.SchemaCheck = &v1alpha1.SchemaCheckSpec{Enabled: true}
		policy.Spec.Verify.HealthChecks = &v1alpha1.HealthChecksSpec{
			DataChecksums:  true,
			InvalidIndexes: true,
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		startTime := time.Date(2026, 12, 18, 3, 0, 0, 0, time.UTC)
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "deep-verify-run",
				Namespace:  ns,
				Finalizers: []string{naming.FinalizerName},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		clusterName := naming.ClusterName(policy.Name, run.Name)
		jobName := naming.VerifyJobName(clusterName)
		run.Status.Phase = v1alpha1.RecoveryRunPhaseVerifying
		run.Status.ClusterName = clusterName
		run.Status.RecoveryStartedAt = &metav1.Time{Time: startTime}
		run.Status.RecoveryCompletedAt = &metav1.Time{Time: startTime.Add(60 * time.Second)}
		run.Status.VerifyStartedAt = &metav1.Time{Time: startTime.Add(60 * time.Second)}
		run.Status.PhaseStartedAt = &metav1.Time{Time: startTime.Add(60 * time.Second)}
		run.Status.Drill = &v1alpha1.DrillStatus{RTOSeconds: new(int64(60))}
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		job, err := cnpg.BuildVerifyJob(policy, run, clusterName, jobName, testWorkerImage)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Create(ctx, job)).To(Succeed())

		workerPayload, err := json.Marshal(worker.Result{
			Passed:                    true,
			AmcheckPassed:             true,
			AmcheckDurationMillis:     new(int64(520)),
			SchemaCheckPassed:         new(true),
			SchemaCheckDurationMillis: new(int64(310)),
			HealthChecksPassed:        new(true),
			HealthChecks: []v1alpha1.AssertionResult{
				{Name: "data-checksums", Database: postgresContainer, Passed: true, DurationMillis: 8},
				{Name: "invalid-indexes", Database: "*", Passed: true, DurationMillis: 24},
			},
			AssertionsPassed: true,
			Message:          "verification passed",
		})
		Expect(err).NotTo(HaveOccurred())

		verifyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-pod",
				Namespace: ns,
				Labels: map[string]string{
					jobNameLabel:     jobName,
					naming.LabelRun:  run.Name,
					naming.LabelRole: verifyContainerName,
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: verifyContainerName, Image: testWorkerImage}},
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
		Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())

		now := startTime.Add(90 * time.Second)
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseCleaningUp))
		Expect(run.Status.TerminalPhase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.SchemaCheckPassed).NotTo(BeNil())
		Expect(*run.Status.Drill.SchemaCheckPassed).To(BeTrue())
		Expect(run.Status.Drill.SchemaCheckDurationMillis).NotTo(BeNil())
		Expect(*run.Status.Drill.SchemaCheckDurationMillis).To(Equal(int64(310)))
		Expect(run.Status.Drill.HealthChecksPassed).NotTo(BeNil())
		Expect(*run.Status.Drill.HealthChecksPassed).To(BeTrue())
		Expect(run.Status.Drill.HealthChecks).To(HaveLen(2))
		Expect(run.Status.Drill.HealthChecks[0].Name).To(Equal("data-checksums"))
		Expect(run.Status.Drill.HealthChecks[1].Name).To(Equal("invalid-indexes"))
	})

	It("evaluates policy-level targetTimeOffset RPO relative to effectiveTargetTime, preserves idempotency on 409 AlreadyExists, and updates LastDrill SLA metrics", func() {
		ns := createTestNamespace("run-rolling-pitr-policy")
		policy := newTestPolicy(ns, "rolling-pitr-db", "0 3 * * *")
		policy.Spec.Suspend = true
		policy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: 25 * time.Hour},
		}
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: time.Hour}
		policy.Spec.Verify.RequireRPO = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		tStart1 := time.Date(2026, 12, 28, 3, 0, 0, 0, time.UTC)
		expectedEffective1 := tStart1.Add(-25 * time.Hour)
		txPassTS := expectedEffective1.Add(-15 * time.Minute) // 900s lag <= 3600s threshold

		run1 := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rolling-pitr-pass-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run1)).To(Succeed())

		now := tStart1
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
				line := fmt.Sprintf(`{"record":{"message":"last completed transaction was at log time %s"}}`+"\n",
					txPassTS.Format("2006-01-02 15:04:05.000000+00"))
				return io.NopCloser(strings.NewReader(line)), nil
			},
		}
		req1 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run1.Name}}

		By("Pending -> Queued")
		_, err := reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())

		By("Queued -> Cluster created at T1, injecting 409 Conflict on status update, then retrying at T2 = T1 + 10m")
		reconciler.Client = &conflictInjectingClient{
			Client:                k8sClient,
			statusUpdateConflicts: 1,
		}
		res, err := reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))

		// Advance fake clock to T2; retry hits 409 AlreadyExists on Cluster Create and must preserve T1 - 25h!
		now = tStart1.Add(10 * time.Minute)
		reconciler.Client = k8sClient
		_, err = reconciler.Reconcile(ctx, req1)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req1.NamespacedName, run1)).To(Succeed())
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run1.Status.RecoveryStartedAt).NotTo(BeNil())
		Expect(run1.Status.RecoveryStartedAt.UTC()).To(Equal(tStart1))
		Expect(run1.Status.EffectiveTargetTime).NotTo(BeNil())
		Expect(run1.Status.EffectiveTargetTime.UTC()).To(Equal(expectedEffective1))

		var cluster1 cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run1.Status.ClusterName}, &cluster1)).To(Succeed())
		Expect(cluster1.Spec.Bootstrap).NotTo(BeNil())
		Expect(cluster1.Spec.Bootstrap.Recovery).NotTo(BeNil())
		Expect(cluster1.Spec.Bootstrap.Recovery.RecoveryTarget).NotTo(BeNil())
		Expect(cluster1.Spec.Bootstrap.Recovery.RecoveryTarget.TargetTime).To(Equal(expectedEffective1.Format(time.RFC3339)))

		By("driving run1 to Succeeded and verifying rpoSeconds == 900 relative to effectiveTargetTime")
		driveHealthyClusterThroughVerifyAndCleanup(reconciler, req1, ns, run1, &cluster1, &now)
		Expect(run1.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run1.Status.Drill).NotTo(BeNil())
		Expect(run1.Status.Drill.Passed).To(BeTrue())
		Expect(run1.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceTransaction))
		Expect(run1.Status.Drill.RPOSeconds).To(Equal(new(int64(900))))

		By("updating RecoveryPolicy.status.lastDrill and Prometheus DrillCollector with rpoSeconds == 900")
		policyReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		policyReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}
		_, err = policyReconciler.Reconcile(ctx, policyReq)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal(run1.Name))
		Expect(policy.Status.LastDrill.Passed).To(BeTrue())
		Expect(policy.Status.LastDrill.RPOSource).To(Equal(v1alpha1.RPOSourceTransaction))
		Expect(policy.Status.LastDrill.RPOSeconds).To(Equal(new(int64(900))))

		collector := metrics.NewDrillCollector(&namespaceScopedReader{Reader: k8sClient, namespace: ns})
		expectedMetrics := fmt.Sprintf(`
# HELP cnpg_mint_drill_rpo_seconds Measured technical Recovery Point Objective (RPO) in seconds of the latest DR drill.
# TYPE cnpg_mint_drill_rpo_seconds gauge
cnpg_mint_drill_rpo_seconds{policy=%q,policy_namespace=%q} 900
# HELP cnpg_mint_drill_status Result of the latest DR drill (1 = passed, 0 = failed).
# TYPE cnpg_mint_drill_status gauge
cnpg_mint_drill_status{policy=%q,policy_namespace=%q} 1
`, policy.Name, ns, policy.Name, ns)
		Expect(testutil.CollectAndCompare(
			collector,
			strings.NewReader(expectedMetrics),
			"cnpg_mint_drill_rpo_seconds",
			"cnpg_mint_drill_status",
		)).To(Succeed())

		By("failing closed when recovered WAL transaction lags effectiveTargetTime by 2h (> 1h rpoThreshold)")
		tStart2 := time.Date(2026, 12, 29, 3, 0, 0, 0, time.UTC)
		expectedEffective2 := tStart2.Add(-25 * time.Hour)
		txLagTS := expectedEffective2.Add(-2 * time.Hour) // 7200s > 3600s

		run2 := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rolling-pitr-fail-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run2)).To(Succeed())

		now = tStart2
		reconciler.PodLogStreamer = func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
			line := fmt.Sprintf(`{"record":{"message":"last completed transaction was at log time %s"}}`+"\n",
				txLagTS.Format("2006-01-02 15:04:05.000000+00"))
			return io.NopCloser(strings.NewReader(line)), nil
		}
		req2 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run2.Name}}

		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req2)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req2.NamespacedName, run2)).To(Succeed())
		var cluster2 cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run2.Status.ClusterName}, &cluster2)).To(Succeed())
		driveHealthyClusterThroughVerifyAndCleanup(reconciler, req2, ns, run2, &cluster2, &now)

		Expect(run2.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(run2.Status.Drill).NotTo(BeNil())
		Expect(run2.Status.Drill.Passed).To(BeFalse())
		Expect(run2.Status.Drill.RPOSeconds).To(Equal(new(int64(7200))))
		Expect(run2.Status.Message).To(ContainSubstring("RPO 7200s exceeded threshold 1h0m0s"))
	})

	It("applies one-off RecoveryRun.spec.recoveryTarget.targetTimeOffset override while skipping rpoThreshold and isolating LastDrill", func() {
		ns := createTestNamespace("run-rolling-pitr-override")
		policy := newTestPolicy(ns, "rolling-override-db", "0 3 * * *")
		policy.Spec.Suspend = true
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 5 * time.Minute}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		tStart := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		expectedEffective := tStart.Add(-2 * time.Hour)
		txTS := expectedEffective.Add(-45 * time.Minute) // 2700s > 5m policy rpoThreshold

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rolling-override-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 2 * time.Hour},
				},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		now := tStart
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
				line := fmt.Sprintf(`{"record":{"message":"last completed transaction was at log time %s"}}`+"\n",
					txTS.Format("2006-01-02 15:04:05.000000+00"))
				return io.NopCloser(strings.NewReader(line)), nil
			},
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.EffectiveTargetTime).NotTo(BeNil())
		Expect(run.Status.EffectiveTargetTime.UTC()).To(Equal(expectedEffective))

		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		Expect(cluster.Spec.Bootstrap.Recovery.RecoveryTarget.TargetTime).To(Equal(expectedEffective.Format(time.RFC3339)))

		driveHealthyClusterThroughVerifyAndCleanup(reconciler, req, ns, run, &cluster, &now)
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.RPOSeconds).To(Equal(new(int64(2700))))

		policyReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		_, err = policyReconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).To(BeNil())
	})

	It("selects the newest readyToUse CSI VolumeSnapshot by selector, derives VolumeSnapshot RPO, enforces rpoThreshold, and updates LastDrill", func() {
		ns := createTestNamespace("run-vs-dynamic")
		tStart := time.Now().UTC().Truncate(time.Second)
		newerSnapTime := tStart.Add(-20 * time.Minute)
		lateSnapTime := tStart.Add(-1 * time.Minute)

		snapLabels := map[string]string{
			cnpgClusterLabel: "prod-orders",
			testPVCRoleLabel: testPVCRolePGData,
		}
		createTestVolumeSnapshot(ns, "orders-snap-older", snapLabels, new(true), tStart.Add(-50*time.Minute).Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "orders-snap-newer", snapLabels, new(true), newerSnapTime.Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "orders-snap-unready", snapLabels, new(false), tStart.Add(-2*time.Minute).Format(time.RFC3339))

		policy := newTestPolicy(ns, "vs-orders-db", "0 3 * * *")
		policy.Spec.Suspend = true
		policy.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{MatchLabels: snapLabels},
				},
			},
		}
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: time.Hour}
		policy.Spec.Verify.RequireRPO = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vs-orders-pass-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		now := tStart
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		By("preserving selected snapshot across 409 AlreadyExists retry even if a newer readyToUse snapshot appears")
		reconciler.Client = &conflictInjectingClient{
			Client:                k8sClient,
			statusUpdateConflicts: 1,
		}
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		createTestVolumeSnapshot(ns, "orders-snap-late", snapLabels, new(true), lateSnapTime.Format(time.RFC3339))
		reconciler.Client = k8sClient
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.VolumeSnapshots).NotTo(BeNil())
		Expect(run.Status.VolumeSnapshots.Storage).To(Equal("orders-snap-newer"))
		Expect(run.Status.VolumeSnapshots.CreationTime).NotTo(BeNil())
		Expect(run.Status.VolumeSnapshots.CreationTime.UTC()).To(Equal(newerSnapTime))
		Expect(run.Status.RecoveryStartedAt).NotTo(BeNil())

		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		Expect(cluster.Spec.ExternalClusters).To(BeEmpty())
		Expect(cluster.Spec.Bootstrap).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery.Source).To(BeEmpty())
		Expect(cluster.Spec.Bootstrap.Recovery.VolumeSnapshots).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery.VolumeSnapshots.Storage.Name).To(Equal("orders-snap-newer"))

		now = run.Status.RecoveryStartedAt.UTC()
		expectedPassRPO := int64(now.Sub(newerSnapTime).Seconds())
		driveHealthyClusterThroughVerifyAndCleanup(reconciler, req, ns, run, &cluster, &now)
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(run.Status.Drill).NotTo(BeNil())
		Expect(run.Status.Drill.Passed).To(BeTrue())
		Expect(run.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceVolumeSnapshot))
		Expect(run.Status.Drill.RPOSeconds).To(Equal(new(expectedPassRPO)))
		Expect(run.Status.RecoveryPointTime).NotTo(BeNil())
		Expect(run.Status.RecoveryPointTime.UTC()).To(Equal(newerSnapTime))

		policyReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		policyReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}
		_, err = policyReconciler.Reconcile(ctx, policyReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal(run.Name))
		Expect(policy.Status.LastDrill.RPOSource).To(Equal(v1alpha1.RPOSourceVolumeSnapshot))
		Expect(policy.Status.LastDrill.RPOSeconds).To(Equal(new(expectedPassRPO)))

		By("enforcing rpoThreshold against VolumeSnapshot status.creationTime when verify.enabled is false")
		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		policy.Spec.Verify.Enabled = new(false)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 30 * time.Second}
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		failRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vs-orders-rpo-fail-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, failRun)).To(Succeed())

		now = tStart
		failReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: failRun.Name}}
		_, err = reconciler.Reconcile(ctx, failReq)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, failReq)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, failReq.NamespacedName, failRun)).To(Succeed())
		Expect(failRun.Status.VolumeSnapshots.Storage).To(Equal("orders-snap-late"))
		var failCluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: failRun.Status.ClusterName}, &failCluster)).To(Succeed())
		failCluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &failCluster)).To(Succeed())

		now = tStart.Add(20 * time.Second)
		_, err = reconciler.Reconcile(ctx, failReq)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, failReq)
		Expect(err).NotTo(HaveOccurred())
		now = now.Add(5 * time.Second)
		_, err = reconciler.Reconcile(ctx, failReq)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, failReq.NamespacedName, failRun)).To(Succeed())
		Expect(failRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(failRun.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceVolumeSnapshot))
		Expect(failRun.Status.Drill.RPOSeconds).To(Equal(new(int64(60))))
		Expect(failRun.Status.Message).To(ContainSubstring("RPO 60s exceeded threshold 30s"))
	})

	It("pairs multi-volume PG_DATA and PG_WAL snapshots consistently by cnpg.io/backupName, skipping incomplete newer backups", func() {
		ns := createTestNamespace("run-vs-multivol")
		tStart := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)

		// Consistent older backup-1: both PG_DATA and PG_WAL are readyToUse.
		createTestVolumeSnapshot(ns, "pgdata-backup-1", map[string]string{
			cnpgClusterLabel:    testProdLedgerCluster,
			testPVCRoleLabel:    testPVCRolePGData,
			cnpgBackupNameLabel: "backup-1",
		}, new(true), tStart.Add(-40*time.Minute).Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "pgwal-backup-1", map[string]string{
			cnpgClusterLabel:    testProdLedgerCluster,
			testPVCRoleLabel:    testPVCRolePGWal,
			cnpgBackupNameLabel: "backup-1",
		}, new(true), tStart.Add(-40*time.Minute).Format(time.RFC3339))

		// In-progress newer backup-2: PG_DATA is readyToUse, but PG_WAL is still readyToUse=false.
		createTestVolumeSnapshot(ns, "pgdata-backup-2", map[string]string{
			cnpgClusterLabel:    testProdLedgerCluster,
			testPVCRoleLabel:    testPVCRolePGData,
			cnpgBackupNameLabel: "backup-2",
		}, new(true), tStart.Add(-5*time.Minute).Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "pgwal-backup-2", map[string]string{
			cnpgClusterLabel:    testProdLedgerCluster,
			testPVCRoleLabel:    testPVCRolePGWal,
			cnpgBackupNameLabel: "backup-2",
		}, new(false), tStart.Add(-5*time.Minute).Format(time.RFC3339))

		policy := newTestPolicy(ns, "vs-ledger-db", "0 3 * * *")
		walQty := resource.MustParse("2Gi")
		policy.Spec.Recovery.WalStorageSize = &walQty
		policy.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{cnpgClusterLabel: testProdLedgerCluster, testPVCRoleLabel: testPVCRolePGData},
					},
				},
				WalStorage: &v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{cnpgClusterLabel: testProdLedgerCluster, testPVCRoleLabel: testPVCRolePGWal},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "vs-ledger-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return tStart },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.VolumeSnapshots).NotTo(BeNil())
		Expect(run.Status.VolumeSnapshots.Storage).To(Equal("pgdata-backup-1"))
		Expect(run.Status.VolumeSnapshots.WalStorage).To(Equal("pgwal-backup-1"))

		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		Expect(cluster.Spec.WalStorage).NotTo(BeNil())
		Expect(cluster.Spec.WalStorage.Size).To(Equal("2Gi"))
		Expect(cluster.Spec.Bootstrap.Recovery.VolumeSnapshots.Storage.Name).To(Equal("pgdata-backup-1"))
		Expect(cluster.Spec.Bootstrap.Recovery.VolumeSnapshots.WalStorage).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery.VolumeSnapshots.WalStorage.Name).To(Equal("pgwal-backup-1"))
	})

	It("fails fast to CleaningUp -> Failed when static VolumeSnapshot is missing, no readyToUse snapshot matches selector, or CSI CRD is absent", func() {
		ns := createTestNamespace("run-vs-errors")
		now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
		}

		By("failing fast when static VolumeSnapshot name does not exist")
		staticPolicy := newTestPolicy(ns, "vs-missing-static", "0 3 * * *")
		staticPolicy.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{Name: "missing-snap"},
			},
		}
		Expect(k8sClient.Create(ctx, staticPolicy)).To(Succeed())

		staticRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-static-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: staticPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, staticRun)).To(Succeed())

		staticReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: staticRun.Name}}
		for range 3 {
			_, err := reconciler.Reconcile(ctx, staticReq)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, staticReq.NamespacedName, staticRun)).To(Succeed())
		Expect(staticRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(staticRun.Status.Message).To(ContainSubstring(`VolumeSnapshot "missing-snap" not found`))

		By("failing fast when zero readyToUse VolumeSnapshots match selector")
		createTestVolumeSnapshot(ns, "unready-only-snap", map[string]string{testAppLabel: "empty-ready"}, new(false), "")
		selPolicy := newTestPolicy(ns, "vs-no-ready-sel", "0 3 * * *")
		selPolicy.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{testAppLabel: "empty-ready"}},
				},
			},
		}
		Expect(k8sClient.Create(ctx, selPolicy)).To(Succeed())

		selRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "no-ready-sel-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: selPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, selRun)).To(Succeed())

		selReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: selRun.Name}}
		for range 3 {
			_, err := reconciler.Reconcile(ctx, selReq)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, selReq.NamespacedName, selRun)).To(Succeed())
		Expect(selRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(selRun.Status.Message).To(ContainSubstring("no readyToUse VolumeSnapshot matched storage selector"))

		By("allowing static name pass-through on NoMatchError while failing dynamic selector cleanly when CSI Snapshot CRD is missing")
		reconciler.APIReader = &noVolumeSnapshotCRDReader{Reader: k8sClient}

		noCRDSelRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "nocrd-sel-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: selPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, noCRDSelRun)).To(Succeed())
		noCRDSelReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: noCRDSelRun.Name}}
		for range 3 {
			_, err := reconciler.Reconcile(ctx, noCRDSelReq)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, noCRDSelReq.NamespacedName, noCRDSelRun)).To(Succeed())
		Expect(noCRDSelRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(noCRDSelRun.Status.Message).To(ContainSubstring("CSI VolumeSnapshot CRD (snapshot.storage.k8s.io/v1) is not installed"))

		passStaticRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "nocrd-static-pass-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: staticPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, passStaticRun)).To(Succeed())
		passStaticReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: passStaticRun.Name}}
		_, err := reconciler.Reconcile(ctx, passStaticReq)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, passStaticReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, passStaticReq.NamespacedName, passStaticRun)).To(Succeed())
		Expect(passStaticRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(passStaticRun.Status.VolumeSnapshots).NotTo(BeNil())
		Expect(passStaticRun.Status.VolumeSnapshots.Storage).To(Equal("missing-snap"))
		Expect(passStaticRun.Status.VolumeSnapshots.CreationTime).To(BeNil())
	})

	It("supports hybrid CSI VolumeSnapshot + barmanObjectStore recovery with Transaction -> BaseBackup -> VolumeSnapshot RPO precedence and run override isolation", func() {
		ns := createTestNamespace("run-vs-hybrid")
		tStart := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)

		snapTime := tStart.Add(-3 * time.Hour)
		baseBackupTime := tStart.Add(-2 * time.Hour)
		txTime := tStart.Add(-5 * time.Minute)
		createTestVolumeSnapshot(ns, "hybrid-pgdata-snap", map[string]string{testAppLabel: "hybrid-pg"}, new(true), snapTime.Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "override-pgdata-snap", nil, new(true), snapTime.Format(time.RFC3339))

		policy := newTestPolicy(ns, "hybrid-vs-db", "0 3 * * *")
		policy.Spec.Suspend = true
		policy.Spec.Source.VolumeSnapshots = &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{testAppLabel: "hybrid-pg"}},
			},
		}
		policy.Spec.Verify.Enabled = new(true)
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 30 * time.Minute}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		now := tStart
		emitTxLog := true
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
			PodLogStreamer: func(_ context.Context, _, _, _ string) (io.ReadCloser, error) {
				if emitTxLog {
					line := fmt.Sprintf(`{"record":{"message":"last completed transaction was at log time %s"}}`+"\n",
						txTime.Format("2006-01-02 15:04:05.000000+00"))
					return io.NopCloser(strings.NewReader(line)), nil
				}
				return io.NopCloser(strings.NewReader(`{"record":{"message":"database system is ready to accept connections"}}` + "\n")), nil
			},
		}

		By("preferring Transaction RPO over BaseBackup and VolumeSnapshot creationTime on hybrid restore")
		runTx := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "hybrid-tx-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
		}
		Expect(k8sClient.Create(ctx, runTx)).To(Succeed())
		reqTx := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: runTx.Name}}
		_, err := reconciler.Reconcile(ctx, reqTx)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, reqTx)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, reqTx.NamespacedName, runTx)).To(Succeed())
		var clusterTx cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: runTx.Status.ClusterName}, &clusterTx)).To(Succeed())
		Expect(clusterTx.Spec.Bootstrap.Recovery.Source).To(Equal("origin"))
		Expect(clusterTx.Spec.Bootstrap.Recovery.VolumeSnapshots).NotTo(BeNil())
		Expect(clusterTx.Spec.Bootstrap.Recovery.VolumeSnapshots.Storage.Name).To(Equal("hybrid-pgdata-snap"))
		Expect(clusterTx.Spec.ExternalClusters).To(HaveLen(1))

		driveHealthyClusterWithWorkerResult(reconciler, reqTx, ns, runTx, &clusterTx, &now, worker.Result{
			Passed:           true,
			AmcheckPassed:    true,
			AssertionsPassed: true,
			BaseBackupTime:   &baseBackupTime,
			Message:          testAllChecksPassedMsg,
		})
		Expect(runTx.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(runTx.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceTransaction))
		Expect(runTx.Status.Drill.RPOSeconds).To(Equal(new(int64(300))))

		By("preferring BaseBackup RPO over VolumeSnapshot creationTime when WAL logs have no transaction timestamp")
		policyReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}
		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: 4 * time.Hour}
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		emitTxLog = false
		tStartBB := tStart.Add(10 * time.Minute)
		baseBackupTimeBB := tStartBB.Add(-2 * time.Hour)
		now = tStartBB
		runBB := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "hybrid-bb-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
		}
		Expect(k8sClient.Create(ctx, runBB)).To(Succeed())
		reqBB := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: runBB.Name}}
		_, err = reconciler.Reconcile(ctx, reqBB)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, reqBB)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, reqBB.NamespacedName, runBB)).To(Succeed())
		var clusterBB cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: runBB.Status.ClusterName}, &clusterBB)).To(Succeed())
		driveHealthyClusterWithWorkerResult(reconciler, reqBB, ns, runBB, &clusterBB, &now, worker.Result{
			Passed:           true,
			AmcheckPassed:    true,
			AssertionsPassed: true,
			BaseBackupTime:   &baseBackupTimeBB,
			Message:          testAllChecksPassedMsg,
		})
		Expect(runBB.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(runBB.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceBaseBackup))
		Expect(runBB.Status.Drill.RPOSeconds).To(Equal(new(int64(7200))))

		policyReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		_, err = policyReconciler.Reconcile(ctx, policyReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal(runBB.Name))

		By("isolating RecoveryRun.spec.volumeSnapshots override from RecoveryPolicy.status.lastDrill and populating VolumeSnapshot RPO on skipVerify")
		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		policy.Spec.Verify.RPOThreshold = &metav1.Duration{Duration: time.Minute}
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		now = tStart.Add(30 * time.Minute)
		overrideRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "vs-override-run", Namespace: ns},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
					Storage: v1alpha1.VolumeSnapshotRef{Name: "override-pgdata-snap"},
				},
				SkipVerify: true,
			},
		}
		Expect(k8sClient.Create(ctx, overrideRun)).To(Succeed())
		overrideReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: overrideRun.Name}}
		_, err = reconciler.Reconcile(ctx, overrideReq)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, overrideReq)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, overrideReq.NamespacedName, overrideRun)).To(Succeed())
		var overrideCluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: overrideRun.Status.ClusterName}, &overrideCluster)).To(Succeed())
		Expect(overrideCluster.Spec.Bootstrap.Recovery.VolumeSnapshots.Storage.Name).To(Equal("override-pgdata-snap"))
		overrideCluster.Status.Phase = cnpgv1.PhaseHealthy
		Expect(k8sClient.Status().Update(ctx, &overrideCluster)).To(Succeed())

		for range 3 {
			now = now.Add(5 * time.Second)
			_, err = reconciler.Reconcile(ctx, overrideReq)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, overrideReq.NamespacedName, overrideRun)).To(Succeed())
		Expect(overrideRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseSucceeded))
		Expect(overrideRun.Status.Drill.RPOSource).To(Equal(v1alpha1.RPOSourceVolumeSnapshot))
		Expect(overrideRun.Status.Drill.RPOSeconds).To(Equal(new(int64(12600))))

		_, err = policyReconciler.Reconcile(ctx, policyReq)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, policyReq.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill.RunName).To(Equal(runBB.Name))
	})

	It("filters CSI VolumeSnapshots by effectiveTargetTime / targetTime cutoff on hybrid PITR and pairs grouped PG_WAL snapshots with slight timestamp skew", func() {
		ns := createTestNamespace("run-vs-pitr-cutoff")
		tStart := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		expectedEffective := tStart.Add(-6 * time.Hour) // 2026-12-28T06:00:00Z
		snap12hAgo := tStart.Add(-12 * time.Hour)       // 2026-12-28T00:00:00Z (<= effectiveTargetTime)
		snap1hAgo := tStart.Add(-1 * time.Hour)         // 2026-12-28T11:00:00Z (> effectiveTargetTime)

		pitrLabels := map[string]string{testAppLabel: "hybrid-pitr-pg"}
		createTestVolumeSnapshot(ns, "hybrid-pitr-snap-12h", pitrLabels, new(true), snap12hAgo.Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "hybrid-pitr-snap-1h", pitrLabels, new(true), snap1hAgo.Format(time.RFC3339))

		policy := newTestPolicy(ns, "hybrid-pitr-vs-db", "0 4 * * *")
		policy.Spec.Suspend = true
		policy.Spec.Source.VolumeSnapshots = &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{MatchLabels: pitrLabels},
			},
		}
		policy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return tStart },
		}

		By("skipping the 1h-old snapshot after effectiveTargetTime and selecting the 12h-old snapshot <= effectiveTargetTime")
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "hybrid-pitr-offset-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.EffectiveTargetTime).NotTo(BeNil())
		Expect(run.Status.EffectiveTargetTime.UTC()).To(Equal(expectedEffective))
		Expect(run.Status.VolumeSnapshots).NotTo(BeNil())
		Expect(run.Status.VolumeSnapshots.Storage).To(Equal("hybrid-pitr-snap-12h"))
		Expect(run.Status.VolumeSnapshots.CreationTime).NotTo(BeNil())
		Expect(run.Status.VolumeSnapshots.CreationTime.UTC()).To(Equal(snap12hAgo))

		var cluster cnpgv1.Cluster
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Status.ClusterName}, &cluster)).To(Succeed())
		Expect(cluster.Spec.Bootstrap.Recovery.VolumeSnapshots.Storage.Name).To(Equal("hybrid-pitr-snap-12h"))
		Expect(cluster.Spec.Bootstrap.Recovery.RecoveryTarget).NotTo(BeNil())
		Expect(cluster.Spec.Bootstrap.Recovery.RecoveryTarget.TargetTime).To(Equal(expectedEffective.Format(time.RFC3339)))

		By("keeping paired PG_WAL snapshot when grouped by cnpg.io/backupName even if PG_WAL creationTime is a few seconds after PG_DATA at effectiveTargetTime")
		const (
			groupedCluster = "grouped-pitr"
			ungroupedApp   = "ungrouped-pitr"
		)
		createTestVolumeSnapshot(ns, "grouped-pgdata-at-target", map[string]string{
			cnpgClusterLabel:    groupedCluster,
			testPVCRoleLabel:    testPVCRolePGData,
			cnpgBackupNameLabel: "backup-0600",
		}, new(true), expectedEffective.Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "grouped-pgwal-skewed", map[string]string{
			cnpgClusterLabel:    groupedCluster,
			testPVCRoleLabel:    testPVCRolePGWal,
			cnpgBackupNameLabel: "backup-0600",
		}, new(true), expectedEffective.Add(4*time.Second).Format(time.RFC3339))

		groupedPolicy := newTestPolicy(ns, "grouped-pitr-vs-db", "0 4 * * *")
		groupedPolicy.Spec.Suspend = true
		groupedPolicy.Spec.Recovery.WalStorageSize = new(resource.MustParse("4Gi"))
		groupedPolicy.Spec.Source.VolumeSnapshots = &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{cnpgClusterLabel: groupedCluster, testPVCRoleLabel: testPVCRolePGData},
				},
			},
			WalStorage: &v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{cnpgClusterLabel: groupedCluster, testPVCRoleLabel: testPVCRolePGWal},
				},
			},
		}
		groupedPolicy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
		}
		Expect(k8sClient.Create(ctx, groupedPolicy)).To(Succeed())

		groupedRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "grouped-pitr-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: groupedPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, groupedRun)).To(Succeed())
		groupedReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: groupedRun.Name}}
		reconciler.MaxConcurrent = 4
		_, err = reconciler.Reconcile(ctx, groupedReq)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, groupedReq)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, groupedReq.NamespacedName, groupedRun)).To(Succeed())
		Expect(groupedRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(groupedRun.Status.VolumeSnapshots).NotTo(BeNil())
		Expect(groupedRun.Status.VolumeSnapshots.Storage).To(Equal("grouped-pgdata-at-target"))
		Expect(groupedRun.Status.VolumeSnapshots.WalStorage).To(Equal("grouped-pgwal-skewed"))

		By("filtering ungrouped dynamic secondary selectors and PostgreSQL targetTime formats by <= maxCreationTime")
		createTestVolumeSnapshot(ns, "ungrouped-pgdata-old", map[string]string{testAppLabel: ungroupedApp, testPVCRoleLabel: testPVCRolePGData}, new(true), snap12hAgo.Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "ungrouped-pgwal-old", map[string]string{testAppLabel: ungroupedApp, testPVCRoleLabel: testPVCRolePGWal}, new(true), snap12hAgo.Add(2*time.Second).Format(time.RFC3339))
		createTestVolumeSnapshot(ns, "ungrouped-pgwal-new", map[string]string{testAppLabel: ungroupedApp, testPVCRoleLabel: testPVCRolePGWal}, new(true), snap1hAgo.Format(time.RFC3339))

		ungroupedPolicy := newTestPolicy(ns, "ungrouped-pitr-vs-db", "0 4 * * *")
		ungroupedPolicy.Spec.Suspend = true
		ungroupedPolicy.Spec.Recovery.WalStorageSize = new(resource.MustParse("4Gi"))
		ungroupedPolicy.Spec.Source.VolumeSnapshots = &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{testAppLabel: ungroupedApp, testPVCRoleLabel: testPVCRolePGData},
				},
			},
			WalStorage: &v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{testAppLabel: ungroupedApp, testPVCRoleLabel: testPVCRolePGWal},
				},
			},
		}
		// 2026-12-28 07:00:00+03:00 == 2026-12-28T04:00:00Z (between snap12hAgo 00:00Z and snap1hAgo 11:00Z)
		ungroupedPolicy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTime: "2026-12-28 07:00:00+03:00",
		}
		Expect(k8sClient.Create(ctx, ungroupedPolicy)).To(Succeed())

		ungroupedRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "ungrouped-pitr-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: ungroupedPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, ungroupedRun)).To(Succeed())
		ungroupedReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: ungroupedRun.Name}}
		_, err = reconciler.Reconcile(ctx, ungroupedReq)
		Expect(err).NotTo(HaveOccurred())
		_, err = reconciler.Reconcile(ctx, ungroupedReq)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, ungroupedReq.NamespacedName, ungroupedRun)).To(Succeed())
		Expect(ungroupedRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(ungroupedRun.Status.VolumeSnapshots).NotTo(BeNil())
		Expect(ungroupedRun.Status.VolumeSnapshots.Storage).To(Equal("ungrouped-pgdata-old"))
		Expect(ungroupedRun.Status.VolumeSnapshots.WalStorage).To(Equal("ungrouped-pgwal-old"))
	})

	It("fails fast to CleaningUp -> Failed when all readyToUse VolumeSnapshots or a static storage.name postdate the PITR target", func() {
		ns := createTestNamespace("run-vs-pitr-fail")
		tStart := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		expectedEffective := tStart.Add(-6 * time.Hour) // 2026-12-28T06:00:00Z
		snap1hAgo := tStart.Add(-1 * time.Hour)         // 2026-12-28T11:00:00Z (> effectiveTargetTime)

		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 2,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return tStart },
		}

		By("failing fast when dynamic selector only matches readyToUse snapshots newer than effectiveTargetTime")
		tooNewLabels := map[string]string{testAppLabel: "too-new-pitr"}
		createTestVolumeSnapshot(ns, "too-new-snap-1h", tooNewLabels, new(true), snap1hAgo.Format(time.RFC3339))

		dynPolicy := newTestPolicy(ns, "dyn-pitr-fail-db", "0 4 * * *")
		dynPolicy.Spec.Suspend = true
		dynPolicy.Spec.Source.VolumeSnapshots = &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{MatchLabels: tooNewLabels},
			},
		}
		dynPolicy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
		}
		Expect(k8sClient.Create(ctx, dynPolicy)).To(Succeed())

		dynRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "dyn-pitr-too-new-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: dynPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, dynRun)).To(Succeed())
		dynReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: dynRun.Name}}
		for range 3 {
			_, err := reconciler.Reconcile(ctx, dynReq)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, dynReq.NamespacedName, dynRun)).To(Succeed())
		Expect(dynRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(dynRun.Status.RecoveryStartedAt).To(BeNil())
		Expect(dynRun.Status.EffectiveTargetTime).To(BeNil())
		Expect(dynRun.Status.Message).To(ContainSubstring(
			fmt.Sprintf("no readyToUse VolumeSnapshot with status.creationTime <= %s matched storage selector",
				expectedEffective.Format(time.RFC3339)),
		))

		By("failing fast when static storage.name status.creationTime is after targetTime")
		createTestVolumeSnapshot(ns, "static-after-target", nil, new(true), snap1hAgo.Format(time.RFC3339))

		staticTarget := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
		staticPolicy := newTestPolicy(ns, "static-pitr-fail-db", "0 4 * * *")
		staticPolicy.Spec.Suspend = true
		staticPolicy.Spec.Source.VolumeSnapshots = &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{Name: "static-after-target"},
		}
		staticPolicy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTime: "2026-12-28 08:00:00",
		}
		Expect(k8sClient.Create(ctx, staticPolicy)).To(Succeed())

		staticRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "static-pitr-too-new-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: staticPolicy.Name}},
		}
		Expect(k8sClient.Create(ctx, staticRun)).To(Succeed())
		staticReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: staticRun.Name}}
		for range 3 {
			_, err := reconciler.Reconcile(ctx, staticReq)
			Expect(err).NotTo(HaveOccurred())
		}
		Expect(k8sClient.Get(ctx, staticReq.NamespacedName, staticRun)).To(Succeed())
		Expect(staticRun.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseFailed))
		Expect(staticRun.Status.Message).To(ContainSubstring(
			fmt.Sprintf(`VolumeSnapshot "static-after-target" status.creationTime (%s) is after recovery target time (%s)`,
				snap1hAgo.Format(time.RFC3339), staticTarget.Format(time.RFC3339)),
		))
	})

	It("parses RFC3339 and PostgreSQL recoveryTarget.targetTime formats into UTC", func() {
		cases := []struct {
			raw    string
			want   time.Time
			wantOK bool
		}{
			{
				raw:    "2026-12-28T04:15:30Z",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 0, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28T07:15:30.123456789+03:00",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 123456789, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 07:15:30.5-02:00",
				want:   time.Date(2026, 12, 28, 9, 15, 30, 500000000, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 07:15:30+03:00",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 0, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 07:15:30.25+03",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 250000000, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 07:15:30-05",
				want:   time.Date(2026, 12, 28, 12, 15, 30, 0, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 07:15:30.125 +03:00",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 125000000, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 07:15:30 -04:00",
				want:   time.Date(2026, 12, 28, 11, 15, 30, 0, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 04:15:30.75",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 750000000, time.UTC),
				wantOK: true,
			},
			{
				raw:    "2026-12-28 04:15:30",
				want:   time.Date(2026, 12, 28, 4, 15, 30, 0, time.UTC),
				wantOK: true,
			},
			{
				raw:    "",
				wantOK: false,
			},
			{
				raw:    "not-a-timestamp",
				wantOK: false,
			},
		}

		for _, tc := range cases {
			got, ok := parseRecoveryTargetTimestamp(tc.raw)
			Expect(ok).To(Equal(tc.wantOK), "input %q", tc.raw)
			if tc.wantOK {
				Expect(got).To(Equal(tc.want), "input %q", tc.raw)
			}
		}
	})

	It("propagates transient Get errors on 409 AlreadyExists without persisting drifted anchors and truncates sub-second targetTimeOffset consistently", func() {
		ns := createTestNamespace("run-409-get-err")
		tStart1 := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
		subSecOffset := 6*time.Hour + 500*time.Millisecond
		expectedEffective1 := tStart1.Add(-subSecOffset).Truncate(time.Second).UTC() // 2026-12-28T02:59:59Z
		expectedRecoveredStart1 := expectedEffective1.Add(subSecOffset).Truncate(time.Second).UTC()

		policy := newTestPolicy(ns, "already-exists-get-db", "0 3 * * *")
		policy.Spec.Suspend = true
		policy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: subSecOffset},
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{Name: "already-exists-get-run", Namespace: ns},
			Spec:       v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: run.Name}}

		now := tStart1
		reconciler := &RecoveryRunReconciler{
			Client:        k8sClient,
			APIReader:     k8sClient,
			Scheme:        k8sClient.Scheme(),
			MaxConcurrent: 1,
			WorkerImage:   testWorkerImage,
			Clock:         func() time.Time { return now },
		}

		// Pending -> Queued.
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		// Queued -> Creates Cluster at T1, then conflicts on Status().Update so run stays Queued in etcd.
		reconciler.Client = &conflictInjectingClient{
			Client:                k8sClient,
			statusUpdateConflicts: 1,
		}
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))

		// Advance clock to T2 = T1 + 15m and inject a transient API error on APIReader.Get(Cluster).
		now = tStart1.Add(15 * time.Minute)
		reconciler.Client = k8sClient
		reconciler.APIReader = &clusterGetErrorReader{
			Reader:            k8sClient,
			targetClusterName: run.Status.ClusterName,
			err:               errors.New("transient apiserver get failure"),
		}
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).To(MatchError(ContainSubstring("transient apiserver get failure")))

		// Verify run remained Queued without persisting drifted T2 anchors.
		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseQueued))
		Expect(run.Status.RecoveryStartedAt).To(BeNil())
		Expect(run.Status.EffectiveTargetTime).To(BeNil())

		// Remove transient reader error; retry at T2 adopts T1 anchors with second-precision truncation.
		reconciler.APIReader = k8sClient
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
		Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseRestoring))
		Expect(run.Status.EffectiveTargetTime).NotTo(BeNil())
		Expect(run.Status.EffectiveTargetTime.UTC()).To(Equal(expectedEffective1))
		Expect(run.Status.RecoveryStartedAt).NotTo(BeNil())
		Expect(run.Status.RecoveryStartedAt.UTC()).To(Equal(expectedRecoveredStart1))
	})
})

type clusterGetErrorReader struct {
	client.Reader
	targetClusterName string
	err               error
}

func (r *clusterGetErrorReader) Get(
	callCtx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	if _, ok := obj.(*cnpgv1.Cluster); ok &&
		(r.targetClusterName == "" || key.Name == r.targetClusterName) &&
		r.err != nil {
		return r.err
	}
	return r.Reader.Get(callCtx, key, obj, opts...)
}

type namespaceScopedReader struct {
	client.Reader
	namespace string
}

func (r *namespaceScopedReader) List(
	callCtx context.Context,
	list client.ObjectList,
	opts ...client.ListOption,
) error {
	scopedOpts := append([]client.ListOption{client.InNamespace(r.namespace)}, opts...)
	return r.Reader.List(callCtx, list, scopedOpts...)
}

type noVolumeSnapshotCRDReader struct {
	client.Reader
}

func (r *noVolumeSnapshotCRDReader) Get(
	callCtx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	if obj.GetObjectKind().GroupVersionKind().Group == cnpg.VolumeSnapshotAPIGroup {
		return &meta.NoKindMatchError{
			GroupKind:        schema.GroupKind{Group: cnpg.VolumeSnapshotAPIGroup, Kind: cnpg.VolumeSnapshotKind},
			SearchedVersions: []string{volumeSnapshotAPIVersion},
		}
	}
	return r.Reader.Get(callCtx, key, obj, opts...)
}

func (r *noVolumeSnapshotCRDReader) List(
	callCtx context.Context,
	list client.ObjectList,
	opts ...client.ListOption,
) error {
	if list.GetObjectKind().GroupVersionKind().Group == cnpg.VolumeSnapshotAPIGroup {
		return &meta.NoKindMatchError{
			GroupKind:        schema.GroupKind{Group: cnpg.VolumeSnapshotAPIGroup, Kind: volumeSnapshotListKind},
			SearchedVersions: []string{volumeSnapshotAPIVersion},
		}
	}
	return r.Reader.List(callCtx, list, opts...)
}

func createTestVolumeSnapshot(ns, name string, labels map[string]string, readyToUse *bool, creationTime string) {
	GinkgoHelper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(volumeSnapshotGVK)
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetLabels(labels)
	Expect(k8sClient.Create(ctx, u)).To(Succeed())

	if readyToUse == nil && creationTime == "" {
		return
	}
	status := map[string]any{}
	if readyToUse != nil {
		status["readyToUse"] = *readyToUse
	}
	if creationTime != "" {
		status["creationTime"] = creationTime
	}
	Expect(unstructured.SetNestedMap(u.Object, status, "status")).To(Succeed())
	Expect(k8sClient.Status().Update(ctx, u)).To(Succeed())
}

func driveHealthyClusterThroughVerifyAndCleanup(
	reconciler *RecoveryRunReconciler,
	req reconcile.Request,
	ns string,
	run *v1alpha1.RecoveryRun,
	cluster *cnpgv1.Cluster,
	now *time.Time,
) {
	GinkgoHelper()
	driveHealthyClusterWithWorkerResult(reconciler, req, ns, run, cluster, now, worker.Result{
		Passed:           true,
		AmcheckPassed:    true,
		AssertionsPassed: true,
		Message:          testAllChecksPassedMsg,
	})
}

func driveHealthyClusterWithWorkerResult(
	reconciler *RecoveryRunReconciler,
	req reconcile.Request,
	ns string,
	run *v1alpha1.RecoveryRun,
	cluster *cnpgv1.Cluster,
	now *time.Time,
	workerRes worker.Result,
) {
	GinkgoHelper()
	cluster.Status.Phase = cnpgv1.PhaseHealthy
	Expect(k8sClient.Status().Update(ctx, cluster)).To(Succeed())

	*now = now.Add(30 * time.Second)
	_, err := reconciler.Reconcile(ctx, req)
	Expect(err).NotTo(HaveOccurred())

	Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
	Expect(run.Status.Phase).To(Equal(v1alpha1.RecoveryRunPhaseVerifying))

	jobName := naming.VerifyJobName(run.Status.ClusterName)
	var job batchv1.Job
	Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: jobName}, &job)).To(Succeed())

	payload, err := json.Marshal(workerRes)
	Expect(err).NotTo(HaveOccurred())

	verifyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName + "-pod",
			Namespace: ns,
			Labels: map[string]string{
				jobNameLabel:     jobName,
				naming.LabelRun:  run.Name,
				naming.LabelRole: verifyContainerName,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: verifyContainerName, Image: testWorkerImage}},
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
					Message:  string(payload),
				},
			},
		},
	}
	Expect(k8sClient.Status().Update(ctx, verifyPod)).To(Succeed())
	job.Status.Succeeded = 1
	Expect(k8sClient.Status().Update(ctx, &job)).To(Succeed())

	*now = now.Add(15 * time.Second)
	_, err = reconciler.Reconcile(ctx, req)
	Expect(err).NotTo(HaveOccurred())
	_, err = reconciler.Reconcile(ctx, req)
	Expect(err).NotTo(HaveOccurred())
	*now = now.Add(5 * time.Second)
	_, err = reconciler.Reconcile(ctx, req)
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient.Get(ctx, req.NamespacedName, run)).To(Succeed())
}

func markVerifyJobSucceeded(ns, jobName, runName string, job *batchv1.Job) {
	GinkgoHelper()
	workerPayload, err := json.Marshal(worker.Result{
		Passed:           true,
		AmcheckPassed:    true,
		AssertionsPassed: true,
		Message:          testAllChecksPassedMsg,
	})
	Expect(err).NotTo(HaveOccurred())

	verifyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName + "-pod",
			Namespace: ns,
			Labels: map[string]string{
				jobNameLabel:     jobName,
				naming.LabelRun:  runName,
				naming.LabelRole: verifyContainerName,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{
				{Name: verifyContainerName, Image: testWorkerImage},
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
	Expect(k8sClient.Status().Update(ctx, job)).To(Succeed())
}
