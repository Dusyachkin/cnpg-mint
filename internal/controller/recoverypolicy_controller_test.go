package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

func createTestNamespace(prefix string) string {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: prefix + "-",
		},
	}
	Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	return ns.Name
}

func newTestPolicy(namespace, name, schedule string) *v1alpha1.RecoveryPolicy {
	return &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: v1alpha1.RecoveryPolicySpec{
			Schedule:          schedule,
			ConcurrencyPolicy: v1alpha1.ForbidConcurrent,
			Source: v1alpha1.SourceSpec{
				BarmanObjectStore: &v1alpha1.BarmanObjectStoreSource{
					ObjectStoreName: "prod-ro-store",
					ServerName:      "prod-pg",
				},
			},
			Recovery: v1alpha1.RecoverySpec{
				ImageName:   testPostgresImage,
				StorageSize: resource.MustParse("10Gi"),
			},
		},
	}
}

var _ = Describe("RecoveryPolicy Controller", func() {
	It("creates a deterministic RecoveryRun on cron trigger, updates LastScheduledTime, and respects concurrencyPolicy Forbid", func() {
		ns := createTestNamespace("policy-cron")
		policy := newTestPolicy(ns, "orders-db", "* * * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		// Re-fetch to obtain the server-assigned CreationTimestamp.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, policy)).To(Succeed())

		now := policy.CreationTimestamp.UTC().Add(5 * time.Minute)
		expectedSlot := now.Truncate(time.Minute)
		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}

		res, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(BeNumerically(">", 0))

		expectedRunName := naming.CronRunName(policy.Name, expectedSlot)
		var run v1alpha1.RecoveryRun
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: expectedRunName}, &run)).To(Succeed())
		Expect(run.Spec.PolicyRef.Name).To(Equal(policy.Name))
		Expect(run.Labels[naming.LabelPolicy]).To(Equal(policy.Name))

		var updatedPolicy v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, &updatedPolicy)).To(Succeed())
		Expect(updatedPolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastScheduledTime.UTC()).To(Equal(expectedSlot))

		// Advance clock while the first RecoveryRun is still active; Forbid must prevent creating a duplicate.
		now = expectedSlot.Add(2 * time.Minute)
		_, err = reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())

		var runList v1alpha1.RecoveryRunList
		Expect(k8sClient.List(ctx, &runList, client.InNamespace(ns))).To(Succeed())
		Expect(runList.Items).To(HaveLen(1))
		Expect(runList.Items[0].Name).To(Equal(expectedRunName))

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, &updatedPolicy)).To(Succeed())
		Expect(updatedPolicy.Status.LastScheduledTime.UTC()).To(Equal(now))
	})

	It("does not create RecoveryRuns when suspend is true", func() {
		ns := createTestNamespace("policy-suspend")
		policy := newTestPolicy(ns, "suspended-db", "* * * * *")
		policy.Spec.Suspend = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, policy)).To(Succeed())

		now := policy.CreationTimestamp.UTC().Add(10 * time.Minute)
		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}

		res, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		var runList v1alpha1.RecoveryRunList
		Expect(k8sClient.List(ctx, &runList, client.InNamespace(ns))).To(Succeed())
		Expect(runList.Items).To(BeEmpty())

		var updatedPolicy v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, &updatedPolicy)).To(Succeed())
		cond := meta.FindStatusCondition(updatedPolicy.Status.Conditions, conditionScheduleValid)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionTrue))
	})

	It("sets ScheduleValid=False without requeuing for invalid and unsatisfiable cron expressions", func() {
		ns := createTestNamespace("policy-badcron")
		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) },
		}

		By("checking syntactically invalid cron expression")
		invalidPolicy := newTestPolicy(ns, "invalid-cron", "not-a-cron")
		Expect(k8sClient.Create(ctx, invalidPolicy)).To(Succeed())

		res, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: invalidPolicy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: invalidPolicy.Name}, invalidPolicy)).To(Succeed())
		cond := meta.FindStatusCondition(invalidPolicy.Status.Conditions, conditionScheduleValid)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("InvalidSchedule"))

		By("checking unsatisfiable cron expression (Feb 31)")
		unsatPolicy := newTestPolicy(ns, "unsat-cron", "0 0 31 2 *")
		Expect(k8sClient.Create(ctx, unsatPolicy)).To(Succeed())

		res, err = reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: unsatPolicy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: unsatPolicy.Name}, unsatPolicy)).To(Succeed())
		cond = meta.FindStatusCondition(unsatPolicy.Status.Conditions, conditionScheduleValid)
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal("UnsatisfiableSchedule"))
	})

	It("syncs LastDrill with LastSuccessAt and prunes old terminal RecoveryRuns without losing LastDrill or touching active runs", func() {
		ns := createTestNamespace("policy-history")
		policy := newTestPolicy(ns, "billing-db", "0 2 * * *")
		policy.Spec.Suspend = true
		policy.Spec.HistoryLimit = v1alpha1.HistoryLimitSpec{
			Successful: new(int32(1)),
			Failed:     new(int32(1)),
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

		createRun := func(name string, phase v1alpha1.RecoveryRunPhase, completedAt *time.Time, rto *int64, msg string) {
			run := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    map[string]string{naming.LabelPolicy: policy.Name},
				},
				Spec: v1alpha1.RecoveryRunSpec{
					PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				},
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			run.Status.Phase = phase
			run.Status.Message = msg
			if completedAt != nil {
				run.Status.CompletedAt = &metav1.Time{Time: *completedAt}
			}
			if rto != nil {
				run.Status.Drill = &v1alpha1.DrillStatus{
					Passed:     phase == v1alpha1.RecoveryRunPhaseDrillOnlySucceeded,
					RTOSeconds: rto,
					Message:    msg,
				}
			}
			Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())
		}

		tSuccOld := baseTime.Add(-30 * time.Minute)
		tSuccNew := baseTime.Add(-20 * time.Minute)
		tFailOld := baseTime.Add(-15 * time.Minute)
		tFailNew := baseTime.Add(-10 * time.Minute)

		createRun("run-succ-old", v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, &tSuccOld, new(int64(25)), "Old ok")
		createRun("run-succ-new", v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, &tSuccNew, new(int64(18)), "New ok")
		createRun("run-fail-old", v1alpha1.RecoveryRunPhaseFailed, &tFailOld, nil, "Old fail")
		createRun("run-fail-new", v1alpha1.RecoveryRunPhaseFailed, &tFailNew, new(int64(40)), "Assertion failed")
		createRun("run-active", v1alpha1.RecoveryRunPhaseRestoring, nil, nil, "In progress")

		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return baseTime },
		}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())

		// Verify LastDrill reflects the newest terminal run (run-fail-new) while preserving LastSuccessAt from run-succ-new.
		var updatedPolicy v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, &updatedPolicy)).To(Succeed())
		Expect(updatedPolicy.Status.LastDrill).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.RunName).To(Equal("run-fail-new"))
		Expect(updatedPolicy.Status.LastDrill.Passed).To(BeFalse())
		Expect(updatedPolicy.Status.LastDrill.Message).To(Equal("Assertion failed"))
		Expect(updatedPolicy.Status.LastDrill.CompletedAt).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.CompletedAt.UTC()).To(Equal(tFailNew))
		Expect(updatedPolicy.Status.LastDrill.LastSuccessAt).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.LastSuccessAt.UTC()).To(Equal(tSuccNew))

		// Verify old excess terminal runs were deleted while newest 1 of each + active remain.
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-succ-old"}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-fail-old"}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-succ-new"}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-fail-new"}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-active"}, &v1alpha1.RecoveryRun{})).To(Succeed())

		// Set historyLimit to 0 for both succeeded and failed: all terminal runs must be pruned,
		// LastDrill must remain intact, and the active run must not be touched.
		updatedPolicy.Spec.HistoryLimit = v1alpha1.HistoryLimitSpec{
			Successful: new(int32(0)),
			Failed:     new(int32(0)),
		}
		Expect(k8sClient.Update(ctx, &updatedPolicy)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())

		// Reconcile once more with zero terminal runs remaining to ensure LastDrill is still preserved.
		_, err = reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-succ-new"}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-fail-new"}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "run-active"}, &v1alpha1.RecoveryRun{})).To(Succeed())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, &updatedPolicy)).To(Succeed())
		Expect(updatedPolicy.Status.LastDrill).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.RunName).To(Equal("run-fail-new"))
		Expect(updatedPolicy.Status.LastDrill.LastSuccessAt).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.LastSuccessAt.UTC()).To(Equal(tSuccNew))
	})

	It("does not prune failed RecoveryRuns while retainUntil is in the future even when historyLimit.failed is 0", func() {
		ns := createTestNamespace("policy-retain-prune")
		policy := newTestPolicy(ns, "retain-prune-db", "0 2 * * *")
		policy.Spec.Suspend = true
		policy.Spec.HistoryLimit = v1alpha1.HistoryLimitSpec{
			Successful: new(int32(0)),
			Failed:     new(int32(0)),
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		now := time.Date(2026, 6, 1, 14, 0, 0, 0, time.UTC)
		retainUntil := now.Add(30 * time.Minute)

		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "retained-fail-run",
				Namespace: ns,
				Labels:    map[string]string{naming.LabelPolicy: policy.Name},
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())
		run.Status.Phase = v1alpha1.RecoveryRunPhaseFailed
		run.Status.CompletedAt = &metav1.Time{Time: now.Add(-5 * time.Minute)}
		run.Status.RetainUntil = &metav1.Time{Time: retainUntil}
		run.Status.Message = recoveryTimeoutMsg
		Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())

		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}

		By("keeping retained failed RecoveryRun while now < retainUntil")
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, &v1alpha1.RecoveryRun{})).To(Succeed())

		By("pruning failed RecoveryRun once now advances past retainUntil")
		now = retainUntil.Add(time.Minute)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
	})

	It("enforces CEL validation rejecting negative retainFailedFor while accepting zero and positive durations", func() {
		ns := createTestNamespace("policy-retain-cel")

		negPolicy := newTestPolicy(ns, "neg-retain-db", "0 3 * * *")
		negPolicy.Spec.Recovery.RetainFailedFor = &metav1.Duration{Duration: -5 * time.Minute}
		err := k8sClient.Create(ctx, negPolicy)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("retainFailedFor must be a non-negative duration"))

		zeroPolicy := newTestPolicy(ns, "zero-retain-db", "0 3 * * *")
		zeroPolicy.Spec.Recovery.RetainFailedFor = &metav1.Duration{Duration: 0}
		Expect(k8sClient.Create(ctx, zeroPolicy)).To(Succeed())

		posPolicy := newTestPolicy(ns, "pos-retain-db", "0 3 * * *")
		posPolicy.Spec.Recovery.RetainFailedFor = &metav1.Duration{Duration: time.Hour}
		Expect(k8sClient.Create(ctx, posPolicy)).To(Succeed())
	})

	It("requeues quietly without error on 409 Conflict during status update", func() {
		ns := createTestNamespace("policy-status-conflict")
		policy := newTestPolicy(ns, "conflict-policy", "0 3 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		conflictClient := &conflictInjectingClient{
			Client:                k8sClient,
			statusUpdateConflicts: 1,
		}
		reconciler := &RecoveryPolicyReconciler{
			Client: conflictClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return time.Date(2026, 6, 1, 1, 0, 0, 0, time.UTC) },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(time.Second))
		Expect(conflictClient.statusUpdateConflicts).To(Equal(0))
	})
})
