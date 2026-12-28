package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

func drainEvents(rec *events.FakeRecorder) []string {
	var recorded []string
	for {
		select {
		case ev := <-rec.Events:
			recorded = append(recorded, ev)
		default:
			return recorded
		}
	}
}

type countingStatusClient struct {
	client.Client
	statusUpdates int
}

func (c *countingStatusClient) Status() client.SubResourceWriter {
	return &countingStatusWriter{
		SubResourceWriter: c.Client.Status(),
		parent:            c,
	}
}

type countingStatusWriter struct {
	client.SubResourceWriter
	parent *countingStatusClient
}

func (w *countingStatusWriter) Update(
	callCtx context.Context,
	obj client.Object,
	opts ...client.SubResourceUpdateOption,
) error {
	w.parent.statusUpdates++
	return w.SubResourceWriter.Update(callCtx, obj, opts...)
}

func createTestNamespace(prefix string) string {
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: prefix + "-",
		},
	}
	Expect(k8sClient.Create(ctx, ns)).To(Succeed())
	return ns.Name
}

const (
	testObjectStoreName = "prod-ro-store"
	testServerName      = "prod-pg"
	testPVCRoleLabel    = "cnpg.io/pvcRole"
	testPVCRolePGData   = "PG_DATA"
	testPVCRolePGWal    = "PG_WAL"
	testAppLabel        = "app"
)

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
					ObjectStoreName: testObjectStoreName,
					ServerName:      testServerName,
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

	It("supports in-place upgrade compatibility across DrillOnlySucceeded and Succeeded in LastDrill and pruneHistory", func() {
		ns := createTestNamespace("policy-upgrade-compat")
		policy := newTestPolicy(ns, "upgrade-db", "0 2 * * *")
		policy.Spec.Suspend = true
		policy.Spec.HistoryLimit = v1alpha1.HistoryLimitSpec{
			Successful: new(int32(2)),
			Failed:     new(int32(2)),
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
		createSucceededRun := func(name string, phase v1alpha1.RecoveryRunPhase, completedAt time.Time, rto int64, msg string) {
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
			run.Status.CompletedAt = &metav1.Time{Time: completedAt}
			run.Status.Message = msg
			run.Status.Drill = &v1alpha1.DrillStatus{
				Passed:     true,
				RTOSeconds: new(rto),
				Message:    msg,
			}
			Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())
		}

		tLegacyOldest := baseTime.Add(-30 * time.Minute)
		tLegacyNewest := baseTime.Add(-20 * time.Minute)
		tNewLatest := baseTime.Add(-10 * time.Minute)

		createSucceededRun("legacy-succ-oldest", v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, tLegacyOldest, 30, "Legacy oldest")
		createSucceededRun("legacy-succ-newest", v1alpha1.RecoveryRunPhaseDrillOnlySucceeded, tLegacyNewest, 22, "Legacy newest")
		createSucceededRun("new-succ-latest", v1alpha1.RecoveryRunPhaseSucceeded, tNewLatest, 15, "New latest")

		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return baseTime },
		}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())

		var updatedPolicy v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, &updatedPolicy)).To(Succeed())
		Expect(updatedPolicy.Status.LastDrill).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.RunName).To(Equal("new-succ-latest"))
		Expect(updatedPolicy.Status.LastDrill.Passed).To(BeTrue())
		Expect(updatedPolicy.Status.LastDrill.LastSuccessAt).NotTo(BeNil())
		Expect(updatedPolicy.Status.LastDrill.LastSuccessAt.UTC()).To(Equal(tNewLatest))

		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "legacy-succ-oldest"}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "legacy-succ-newest"}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "new-succ-latest"}, &v1alpha1.RecoveryRun{})).To(Succeed())

		var remainingRuns v1alpha1.RecoveryRunList
		Expect(k8sClient.List(ctx, &remainingRuns, client.InNamespace(ns))).To(Succeed())
		Expect(remainingRuns.Items).To(HaveLen(2))
	})

	It("sets controller OwnerReference on scheduled RecoveryRuns and errors on cross-policy name collision", func() {
		By("setting controller OwnerReference on cron-scheduled RecoveryRun")
		ns1 := createTestNamespace("policy-ownerref")
		policy := newTestPolicy(ns1, "owner-db", "* * * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns1, Name: policy.Name}, policy)).To(Succeed())

		now := policy.CreationTimestamp.UTC().Add(5 * time.Minute)
		expectedSlot := now.Truncate(time.Minute)
		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}

		_, err := reconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns1, Name: policy.Name},
		})
		Expect(err).NotTo(HaveOccurred())

		var createdRun v1alpha1.RecoveryRun
		Expect(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: ns1,
			Name:      naming.CronRunName(policy.Name, expectedSlot),
		}, &createdRun)).To(Succeed())
		Expect(metav1.IsControlledBy(&createdRun, policy)).To(BeTrue())

		By("returning an error without advancing LastScheduledTime when target RecoveryRun belongs to another policy")
		ns2 := createTestNamespace("policy-collision")
		collidingPolicy := newTestPolicy(ns2, "collide-db", "* * * * *")
		Expect(k8sClient.Create(ctx, collidingPolicy)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns2, Name: collidingPolicy.Name}, collidingPolicy)).To(Succeed())

		collideNow := collidingPolicy.CreationTimestamp.UTC().Add(5 * time.Minute)
		collideSlot := collideNow.Truncate(time.Minute)
		foreignRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      naming.CronRunName(collidingPolicy.Name, collideSlot),
				Namespace: ns2,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: "other-policy"},
			},
		}
		Expect(k8sClient.Create(ctx, foreignRun)).To(Succeed())

		collideReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return collideNow },
		}
		_, err = collideReconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: ns2, Name: collidingPolicy.Name},
		})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("other-policy"))

		var updatedColliding v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns2, Name: collidingPolicy.Name}, &updatedColliding)).To(Succeed())
		Expect(updatedColliding.Status.LastScheduledTime).To(BeNil())
	})

	It("tracks Suspended condition and never triggers a retroactive run on un-suspend even within 2h", func() {
		ns := createTestNamespace("policy-unsuspend")
		policy := newTestPolicy(ns, "unsuspend-db", "0 * * * *")
		policy.Spec.Suspend = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, policy)).To(Succeed())

		baseDay := policy.CreationTimestamp.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
		suspendedSlot := baseDay.Add(10*time.Hour + 15*time.Minute) // 10:15:00 UTC
		now := suspendedSlot.Add(250 * time.Millisecond)
		countingClient := &countingStatusClient{Client: k8sClient}
		reconciler := &RecoveryPolicyReconciler{
			Client: countingClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}

		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))
		initialStatusUpdates := countingClient.statusUpdates
		Expect(initialStatusUpdates).To(BeNumerically(">", 0))

		var suspendedPolicy v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, req.NamespacedName, &suspendedPolicy)).To(Succeed())
		suspCond := meta.FindStatusCondition(suspendedPolicy.Status.Conditions, conditionPolicySuspended)
		Expect(suspCond).NotTo(BeNil())
		Expect(suspCond.Status).To(Equal(metav1.ConditionTrue))
		Expect(suspCond.Reason).To(Equal("PolicySuspended"))
		Expect(suspendedPolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(suspendedPolicy.Status.LastScheduledTime.UTC()).To(Equal(suspendedSlot))
		initialRV := suspendedPolicy.ResourceVersion

		By("reconciling an already-suspended policy with sub-second and multi-second clock progression without status writes")
		now = suspendedSlot.Add(500 * time.Millisecond)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		now = suspendedSlot.Add(5 * time.Second)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		Expect(countingClient.statusUpdates).To(Equal(initialStatusUpdates))
		Expect(k8sClient.Get(ctx, req.NamespacedName, &suspendedPolicy)).To(Succeed())
		Expect(suspendedPolicy.ResourceVersion).To(Equal(initialRV))
		Expect(suspendedPolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(suspendedPolicy.Status.LastScheduledTime.UTC()).To(Equal(suspendedSlot))

		// Advance clock to 11:10 (10 minutes after the 11:00 slot) and un-suspend.
		now = baseDay.Add(11*time.Hour + 10*time.Minute)
		suspendedPolicy.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, &suspendedPolicy)).To(Succeed())

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(50 * time.Minute))

		var runList v1alpha1.RecoveryRunList
		Expect(k8sClient.List(ctx, &runList, client.InNamespace(ns))).To(Succeed())
		Expect(runList.Items).To(BeEmpty())

		var activePolicy v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, req.NamespacedName, &activePolicy)).To(Succeed())
		activeCond := meta.FindStatusCondition(activePolicy.Status.Conditions, conditionPolicySuspended)
		Expect(activeCond).NotTo(BeNil())
		Expect(activeCond.Status).To(Equal(metav1.ConditionFalse))
		Expect(activeCond.Reason).To(Equal("PolicyActive"))
		Expect(activePolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(activePolicy.Status.LastScheduledTime.UTC()).To(Equal(now))

		By("transitioning active Suspended=False policy back to Suspend=True advances LastScheduledTime and avoids redundant status writes")
		resuspendSlot := baseDay.Add(11*time.Hour + 25*time.Minute) // 11:25:00 UTC
		now = resuspendSlot.Add(300 * time.Millisecond)
		activePolicy.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, &activePolicy)).To(Succeed())

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))
		afterResuspendUpdates := countingClient.statusUpdates

		Expect(k8sClient.Get(ctx, req.NamespacedName, &suspendedPolicy)).To(Succeed())
		suspCond = meta.FindStatusCondition(suspendedPolicy.Status.Conditions, conditionPolicySuspended)
		Expect(suspCond).NotTo(BeNil())
		Expect(suspCond.Status).To(Equal(metav1.ConditionTrue))
		Expect(suspCond.Reason).To(Equal("PolicySuspended"))
		Expect(suspendedPolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(suspendedPolicy.Status.LastScheduledTime.UTC()).To(Equal(resuspendSlot))
		resuspendRV := suspendedPolicy.ResourceVersion

		now = resuspendSlot.Add(800 * time.Millisecond)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		now = resuspendSlot.Add(5 * time.Second)
		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(reconcile.Result{}))

		Expect(countingClient.statusUpdates).To(Equal(afterResuspendUpdates))
		Expect(k8sClient.Get(ctx, req.NamespacedName, &suspendedPolicy)).To(Succeed())
		Expect(suspendedPolicy.ResourceVersion).To(Equal(resuspendRV))
		Expect(suspendedPolicy.Status.LastScheduledTime.UTC()).To(Equal(resuspendSlot))

		// Un-suspend at 12:10 (10 minutes after the 12:00 slot): still zero retroactive runs.
		now = baseDay.Add(12*time.Hour + 10*time.Minute)
		suspendedPolicy.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, &suspendedPolicy)).To(Succeed())

		res, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(50 * time.Minute))

		Expect(k8sClient.List(ctx, &runList, client.InNamespace(ns))).To(Succeed())
		Expect(runList.Items).To(BeEmpty())

		Expect(k8sClient.Get(ctx, req.NamespacedName, &activePolicy)).To(Succeed())
		activeCond = meta.FindStatusCondition(activePolicy.Status.Conditions, conditionPolicySuspended)
		Expect(activeCond).NotTo(BeNil())
		Expect(activeCond.Status).To(Equal(metav1.ConditionFalse))
		Expect(activePolicy.Status.LastScheduledTime.UTC()).To(Equal(now))
	})

	It("skips stale missed schedules outside 2h window and fast-forwards >10000 missed steps", func() {
		By("fast-forwarding daily 0 3 * * * schedule missed >2h ago without creating a run at 14:37")
		nsDaily := createTestNamespace("policy-missed-daily")
		dailyPolicy := newTestPolicy(nsDaily, "daily-missed-db", "0 3 * * *")
		Expect(k8sClient.Create(ctx, dailyPolicy)).To(Succeed())

		nowDaily := time.Date(2026, 6, 16, 14, 37, 0, 0, time.UTC)
		lastDaily := time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC)
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsDaily, Name: dailyPolicy.Name}, dailyPolicy)).To(Succeed())
		dailyPolicy.Status.LastScheduledTime = &metav1.Time{Time: lastDaily}
		Expect(k8sClient.Status().Update(ctx, dailyPolicy)).To(Succeed())

		dailyReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return nowDaily },
		}
		res, err := dailyReconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: nsDaily, Name: dailyPolicy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		nextMorning := time.Date(2026, 6, 17, 3, 0, 0, 0, time.UTC)
		Expect(res.RequeueAfter).To(Equal(nextMorning.Sub(nowDaily)))

		var dailyRuns v1alpha1.RecoveryRunList
		Expect(k8sClient.List(ctx, &dailyRuns, client.InNamespace(nsDaily))).To(Succeed())
		Expect(dailyRuns.Items).To(BeEmpty())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsDaily, Name: dailyPolicy.Name}, dailyPolicy)).To(Succeed())
		Expect(dailyPolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(dailyPolicy.Status.LastScheduledTime.UTC()).To(Equal(nowDaily))

		By("fast-forwarding * * * * * policy >20000 steps (15 days) within 2h window to latest due slot")
		nsMin := createTestNamespace("policy-missed-min")
		minPolicy := newTestPolicy(nsMin, "minutely-missed-db", "* * * * *")
		Expect(k8sClient.Create(ctx, minPolicy)).To(Succeed())

		nowMin := time.Date(2026, 6, 16, 14, 37, 42, 0, time.UTC)
		expectedSlot := time.Date(2026, 6, 16, 14, 37, 0, 0, time.UTC)
		lastMin := expectedSlot.Add(-15 * 24 * time.Hour)
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsMin, Name: minPolicy.Name}, minPolicy)).To(Succeed())
		minPolicy.Status.LastScheduledTime = &metav1.Time{Time: lastMin}
		Expect(k8sClient.Status().Update(ctx, minPolicy)).To(Succeed())

		minReconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return nowMin },
		}
		res, err = minReconciler.Reconcile(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: nsMin, Name: minPolicy.Name},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(18 * time.Second))

		var minRuns v1alpha1.RecoveryRunList
		Expect(k8sClient.List(ctx, &minRuns, client.InNamespace(nsMin))).To(Succeed())
		Expect(minRuns.Items).To(HaveLen(1))
		Expect(minRuns.Items[0].Name).To(Equal(naming.CronRunName(minPolicy.Name, expectedSlot)))
		Expect(metav1.IsControlledBy(&minRuns.Items[0], minPolicy)).To(BeTrue())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: nsMin, Name: minPolicy.Name}, minPolicy)).To(Succeed())
		Expect(minPolicy.Status.LastScheduledTime).NotTo(BeNil())
		Expect(minPolicy.Status.LastScheduledTime.UTC()).To(Equal(expectedSlot))
	})

	It("populates Status.NextScheduleTime when active and clears it when suspended or schedule is invalid", func() {
		ns := createTestNamespace("policy-next-sched")
		policy := newTestPolicy(ns, "next-sched-db", "0 4 * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, policy)).To(Succeed())

		baseDay := policy.CreationTimestamp.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
		policy.Status.LastScheduledTime = &metav1.Time{Time: baseDay}
		Expect(k8sClient.Status().Update(ctx, policy)).To(Succeed())

		now := baseDay.Add(2 * time.Hour)
		expectedNext := baseDay.Add(4 * time.Hour)
		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}

		By("populating NextScheduleTime when active and valid")
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.NextScheduleTime).NotTo(BeNil())
		Expect(policy.Status.NextScheduleTime.UTC()).To(Equal(expectedNext))

		By("clearing NextScheduleTime when suspend is true")
		policy.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.NextScheduleTime).To(BeNil())

		By("re-populating NextScheduleTime on resume and clearing when schedule becomes invalid")
		policy.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.NextScheduleTime).NotTo(BeNil())

		policy.Spec.Schedule = "invalid-cron-expr"
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.NextScheduleTime).To(BeNil())
	})

	It("isolates forensic override RecoveryRuns from LastDrill while updating LastDrill (with RPOSource) on standard manual runs", func() {
		ns := createTestNamespace("policy-forensic-sla")
		policy := newTestPolicy(ns, "forensic-sla-db", "0 3 * * *")
		policy.Spec.Suspend = true
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		t0 := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)

		createCompletedRun := func(
			name string,
			spec v1alpha1.RecoveryRunSpec,
			phase v1alpha1.RecoveryRunPhase,
			completedAt time.Time,
			rto, rpo int64,
			rpoSource v1alpha1.RPOSource,
			msg string,
		) {
			run := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    map[string]string{naming.LabelPolicy: policy.Name},
				},
				Spec: spec,
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			run.Status.Phase = phase
			run.Status.CompletedAt = &metav1.Time{Time: completedAt}
			run.Status.Message = msg
			run.Status.Drill = &v1alpha1.DrillStatus{
				Passed:     phase.IsSucceeded(),
				RTOSeconds: new(rto),
				RPOSeconds: new(rpo),
				RPOSource:  rpoSource,
				Message:    msg,
			}
			Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())
		}

		// Initial scheduled drill succeeds.
		createCompletedRun(
			"scheduled-succ-1",
			v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
			v1alpha1.RecoveryRunPhaseSucceeded,
			t0,
			35,
			12,
			v1alpha1.RPOSourceTransaction,
			"Scheduled drill passed",
		)

		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return t0.Add(time.Hour) },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal("scheduled-succ-1"))
		Expect(policy.Status.LastDrill.RPOSource).To(Equal(v1alpha1.RPOSourceTransaction))

		By("ignoring newer forensic RecoveryRuns with recoveryTarget, volumeSnapshots, skipVerify, or keepClusterFor overrides")
		createCompletedRun(
			"forensic-target-fail",
			v1alpha1.RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: policy.Name},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{TargetTime: testCELTargetTime},
			},
			v1alpha1.RecoveryRunPhaseFailed,
			t0.Add(10*time.Minute),
			50,
			86400,
			v1alpha1.RPOSourceTransaction,
			"Forensic PITR failed",
		)
		createCompletedRun(
			"forensic-offset-fail",
			v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 2 * time.Hour},
				},
			},
			v1alpha1.RecoveryRunPhaseFailed,
			t0.Add(15*time.Minute),
			45,
			1800,
			v1alpha1.RPOSourceTransaction,
			"Forensic rolling offset failed",
		)
		createCompletedRun(
			"forensic-volumesnapshot-fail",
			v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
				VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
					Storage: v1alpha1.VolumeSnapshotRef{Name: "manual-snap-1"},
				},
			},
			v1alpha1.RecoveryRunPhaseFailed,
			t0.Add(18*time.Minute),
			40,
			7200,
			v1alpha1.RPOSourceVolumeSnapshot,
			"Forensic snapshot override failed",
		)
		createCompletedRun(
			"forensic-skipverify-succ",
			v1alpha1.RecoveryRunSpec{
				PolicyRef:  corev1.LocalObjectReference{Name: policy.Name},
				SkipVerify: true,
			},
			v1alpha1.RecoveryRunPhaseSucceeded,
			t0.Add(20*time.Minute),
			20,
			5,
			v1alpha1.RPOSourceTransaction,
			"Forensic skipVerify succeeded",
		)
		createCompletedRun(
			"forensic-keepcluster-succ",
			v1alpha1.RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: policy.Name},
				KeepClusterFor: &metav1.Duration{Duration: time.Hour},
			},
			v1alpha1.RecoveryRunPhaseSucceeded,
			t0.Add(30*time.Minute),
			22,
			6,
			v1alpha1.RPOSourceTransaction,
			"Forensic keepClusterFor succeeded",
		)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal("scheduled-succ-1"))
		Expect(policy.Status.LastDrill.Passed).To(BeTrue())
		Expect(policy.Status.LastDrill.LastSuccessAt).NotTo(BeNil())
		Expect(policy.Status.LastDrill.LastSuccessAt.UTC()).To(Equal(t0))

		By("updating LastDrill and RPOSource when a manual RecoveryRun without overrides completes")
		tManual := t0.Add(40 * time.Minute)
		createCompletedRun(
			"manual-standard-run",
			v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
			v1alpha1.RecoveryRunPhaseSucceeded,
			tManual,
			28,
			3600,
			v1alpha1.RPOSourceBaseBackup,
			"Manual quiet DB drill passed",
		)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal("manual-standard-run"))
		Expect(policy.Status.LastDrill.Passed).To(BeTrue())
		Expect(policy.Status.LastDrill.RPOSource).To(Equal(v1alpha1.RPOSourceBaseBackup))
		Expect(policy.Status.LastDrill.RPOSeconds).To(Equal(new(int64(3600))))
		Expect(policy.Status.LastDrill.LastSuccessAt.UTC()).To(Equal(tManual))

		By("updating LastDrill with RPOSourceVolumeSnapshot when a pure CSI snapshot policy drill completes")
		tSnapshot := t0.Add(50 * time.Minute)
		createCompletedRun(
			"scheduled-snapshot-run",
			v1alpha1.RecoveryRunSpec{PolicyRef: corev1.LocalObjectReference{Name: policy.Name}},
			v1alpha1.RecoveryRunPhaseSucceeded,
			tSnapshot,
			19,
			900,
			v1alpha1.RPOSourceVolumeSnapshot,
			"Snapshot drill passed",
		)

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		Expect(policy.Status.LastDrill).NotTo(BeNil())
		Expect(policy.Status.LastDrill.RunName).To(Equal("scheduled-snapshot-run"))
		Expect(policy.Status.LastDrill.Passed).To(BeTrue())
		Expect(policy.Status.LastDrill.RPOSource).To(Equal(v1alpha1.RPOSourceVolumeSnapshot))
		Expect(policy.Status.LastDrill.RPOSeconds).To(Equal(new(int64(900))))
		Expect(policy.Status.LastDrill.LastSuccessAt.UTC()).To(Equal(tSnapshot))
	})

	It("preserves Succeeded forensic runs before RetainUntil and buckets expired forensic pruning separately from scheduled drills", func() {
		ns := createTestNamespace("policy-forensic-prune")
		policy := newTestPolicy(ns, "forensic-prune-db", "0 3 * * *")
		policy.Spec.Suspend = true
		policy.Spec.HistoryLimit = v1alpha1.HistoryLimitSpec{
			Successful: new(int32(1)),
			Failed:     new(int32(1)),
		}
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())

		now := time.Date(2026, 6, 12, 10, 0, 0, 0, time.UTC)
		retainUntil := now.Add(2 * time.Hour)

		createSuccRun := func(name string, completedAt time.Time, keepFor time.Duration, retain *time.Time) {
			spec := v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
			}
			if keepFor > 0 {
				spec.KeepClusterFor = &metav1.Duration{Duration: keepFor}
			}
			run := &v1alpha1.RecoveryRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
					Labels:    map[string]string{naming.LabelPolicy: policy.Name},
				},
				Spec: spec,
			}
			Expect(k8sClient.Create(ctx, run)).To(Succeed())
			run.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
			run.Status.CompletedAt = &metav1.Time{Time: completedAt}
			if retain != nil {
				run.Status.RetainUntil = &metav1.Time{Time: *retain}
			}
			Expect(k8sClient.Status().Update(ctx, run)).To(Succeed())
		}

		const (
			schedKeepName    = "sched-succ-keep"
			forensicOldName  = "forensic-succ-old"
			forensicNewName  = "forensic-succ-new"
			forensicZeroName = "forensic-zero-limit"
		)

		// One scheduled succeeded run, plus two newer forensic succeeded runs with active RetainUntil.
		createSuccRun(schedKeepName, now.Add(-30*time.Minute), 0, nil)
		createSuccRun(forensicOldName, now.Add(-20*time.Minute), 2*time.Hour, &retainUntil)
		createSuccRun(forensicNewName, now.Add(-10*time.Minute), 2*time.Hour, &retainUntil)

		reconciler := &RecoveryPolicyReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
			Clock:  func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}

		By("preserving both active-retention forensic runs and the scheduled run while now < RetainUntil")
		res, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(res.RequeueAfter).To(Equal(2 * time.Hour))

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: schedKeepName}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicOldName}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicNewName}, &v1alpha1.RecoveryRun{})).To(Succeed())

		By("pruning excess expired forensic runs to historyLimit.successful=1 without evicting scheduled drill history")
		now = retainUntil.Add(time.Minute)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())

		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: schedKeepName}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicNewName}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicOldName}, &v1alpha1.RecoveryRun{}))).To(BeTrue())

		By("preserving an active-retention Succeeded forensic run even when historyLimit.successful is 0, then pruning after expiry")
		futureRetain := now.Add(time.Hour)
		createSuccRun(forensicZeroName, now, time.Hour, &futureRetain)

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		policy.Spec.HistoryLimit.Successful = new(int32(0))
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicZeroName}, &v1alpha1.RecoveryRun{})).To(Succeed())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: schedKeepName}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicNewName}, &v1alpha1.RecoveryRun{}))).To(BeTrue())

		now = futureRetain.Add(time.Minute)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: forensicZeroName}, &v1alpha1.RecoveryRun{}))).To(BeTrue())
	})

	It("emits RecoveryPolicy Events on RunScheduled, ScheduleSkipped, InvalidSchedule, PolicySuspended, and PolicyResumed without duplicate spam", func() {
		ns := createTestNamespace("policy-events")
		rec := events.NewFakeRecorder(32)

		policy := newTestPolicy(ns, "events-db", "* * * * *")
		Expect(k8sClient.Create(ctx, policy)).To(Succeed())
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: policy.Name}, policy)).To(Succeed())

		now := policy.CreationTimestamp.UTC().Add(2 * time.Minute)
		slot1 := now.Truncate(time.Minute)
		reconciler := &RecoveryPolicyReconciler{
			Client:   k8sClient,
			Scheme:   k8sClient.Scheme(),
			Recorder: rec,
			Clock:    func() time.Time { return now },
		}
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: policy.Name}}

		By("emitting RunScheduled when creating a scheduled RecoveryRun")
		_, err := reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		evs := drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Normal RunScheduled Scheduled RecoveryRun " + naming.CronRunName(policy.Name, slot1)))

		By("emitting zero events on steady-state reconcile when no new slot is due")
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).To(BeEmpty())

		By("emitting ScheduleSkipped when an active RecoveryRun blocks the next cron slot")
		now = slot1.Add(time.Minute)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Normal ScheduleSkipped Skipped scheduled slot"))

		By("emitting PolicySuspended once on suspend transition and PolicyResumed once on resume")
		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		policy.Spec.Suspend = true
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Normal PolicySuspended"))

		// Steady-state while suspended emits no duplicate event.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).To(BeEmpty())

		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		policy.Spec.Suspend = false
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		now = now.Add(10 * time.Second)
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Normal PolicyResumed"))

		By("emitting Warning InvalidSchedule once when schedule transitions to invalid, and not on 409 Conflict")
		Expect(k8sClient.Get(ctx, req.NamespacedName, policy)).To(Succeed())
		policy.Spec.Schedule = "bad-schedule"
		Expect(k8sClient.Update(ctx, policy)).To(Succeed())

		conflictClient := &conflictInjectingClient{
			Client:                k8sClient,
			statusUpdateConflicts: 1,
		}
		reconciler.Client = conflictClient
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).To(BeEmpty())

		reconciler.Client = k8sClient
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		evs = drainEvents(rec)
		Expect(evs).To(HaveLen(1))
		Expect(evs[0]).To(ContainSubstring("Warning InvalidSchedule Invalid cron schedule"))

		// Subsequent reconcile of unchanged invalid schedule emits no duplicate event.
		_, err = reconciler.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(drainEvents(rec)).To(BeEmpty())
	})
})
