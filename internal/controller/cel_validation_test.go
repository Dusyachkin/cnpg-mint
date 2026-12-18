package controller

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	testCELPolicyName = "policy-a"
	testCELTargetTime = "2026-12-14T00:00:00Z"
	testOrdersDBName  = "orders"
)

func newUnstructuredStorageSizePolicy(namespace, name string, storageSize any) *unstructured.Unstructured {
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": v1alpha1.GroupVersion.String(),
			"kind":       "RecoveryPolicy",
			"metadata": map[string]any{
				"name":      name,
				"namespace": namespace,
			},
			"spec": map[string]any{
				"schedule": "0 3 * * *",
				"source": map[string]any{
					"barmanObjectStore": map[string]any{
						"objectStoreName": "prod-ro-store",
						"serverName":      "prod-pg",
					},
				},
				"recovery": map[string]any{
					"imageName":   testPostgresImage,
					"storageSize": storageSize,
				},
			},
		},
	}
}

var _ = Describe("CRD CEL Validation", func() {
	It("rejects mutating RecoveryRun.spec.policyRef after creation while allowing metadata updates", func() {
		ns := createTestNamespace("cel-run-immutable")
		run := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "immutable-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testCELPolicyName},
			},
		}
		Expect(k8sClient.Create(ctx, run)).To(Succeed())

		// Metadata updates without changing policyRef remain valid.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, run)).To(Succeed())
		run.Labels = map[string]string{"example.com/tag": "keep"}
		Expect(k8sClient.Update(ctx, run)).To(Succeed())

		// Mutating policyRef.name must be rejected by CEL transition rule.
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: run.Name}, run)).To(Succeed())
		run.Spec.PolicyRef.Name = "policy-b"
		err := k8sClient.Update(ctx, run)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("policyRef is immutable"))
	})

	It("accepts both Succeeded and deprecated DrillOnlySucceeded in RecoveryRun status", func() {
		ns := createTestNamespace("cel-run-phases")

		runSucceeded := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "run-succeeded",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testCELPolicyName},
			},
		}
		Expect(k8sClient.Create(ctx, runSucceeded)).To(Succeed())
		runSucceeded.Status.Phase = v1alpha1.RecoveryRunPhaseSucceeded
		runSucceeded.Status.TerminalPhase = v1alpha1.RecoveryRunPhaseSucceeded
		Expect(k8sClient.Status().Update(ctx, runSucceeded)).To(Succeed())

		runLegacy := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "run-drill-only-succeeded",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testCELPolicyName},
			},
		}
		Expect(k8sClient.Create(ctx, runLegacy)).To(Succeed())
		runLegacy.Status.Phase = v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		runLegacy.Status.TerminalPhase = v1alpha1.RecoveryRunPhaseDrillOnlySucceeded
		Expect(k8sClient.Status().Update(ctx, runLegacy)).To(Succeed())
	})

	It("enforces recoveryTarget mutual exclusion while allowing backupID with targetTime", func() {
		ns := createTestNamespace("cel-target-mutex")

		invalid := newTestPolicy(ns, "invalid-target-mutex", "0 3 * * *")
		invalid.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTime: testCELTargetTime,
			TargetLSN:  "0/16B3748",
		}
		err := k8sClient.Create(ctx, invalid)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("at most one of targetTime, targetLSN, targetName, or targetXID may be specified"))

		valid := newTestPolicy(ns, "valid-backup-target-time", "0 3 * * *")
		valid.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			BackupID:   "20261214T000000",
			TargetTime: testCELTargetTime,
		}
		Expect(k8sClient.Create(ctx, valid)).To(Succeed())
	})

	It("requires targetTime, targetLSN, or targetXID when recoveryTarget.exclusive is true", func() {
		ns := createTestNamespace("cel-target-exclusive")

		invalidWithName := newTestPolicy(ns, "exclusive-target-name", "0 3 * * *")
		invalidWithName.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetName: "rp1",
			Exclusive:  new(true),
		}
		err := k8sClient.Create(ctx, invalidWithName)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exclusive requires targetTime, targetLSN, or targetXID"))

		invalidEmpty := newTestPolicy(ns, "exclusive-empty", "0 3 * * *")
		invalidEmpty.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			Exclusive: new(true),
		}
		err = k8sClient.Create(ctx, invalidEmpty)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exclusive requires targetTime, targetLSN, or targetXID"))

		validFalse := newTestPolicy(ns, "exclusive-false-target-name", "0 3 * * *")
		validFalse.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetName: "rp1",
			Exclusive:  new(false),
		}
		Expect(k8sClient.Create(ctx, validFalse)).To(Succeed())

		validTrue := newTestPolicy(ns, "exclusive-true-target-time", "0 3 * * *")
		validTrue.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTime: testCELTargetTime,
			Exclusive:  new(true),
		}
		Expect(k8sClient.Create(ctx, validTrue)).To(Succeed())
	})

	It("rejects zero and negative recovery.storageSize", func() {
		ns := createTestNamespace("cel-storage-size")

		zeroQty := newTestPolicy(ns, "zero-storage-qty", "0 3 * * *")
		zeroQty.Spec.Recovery.StorageSize = resource.MustParse("0")
		err := k8sClient.Create(ctx, zeroQty)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("storageSize must be greater than zero"))

		negQty := newTestPolicy(ns, "neg-storage-qty", "0 3 * * *")
		negQty.Spec.Recovery.StorageSize = resource.MustParse("-1Gi")
		err = k8sClient.Create(ctx, negQty)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("storageSize must be greater than zero"))

		zeroInt := newUnstructuredStorageSizePolicy(ns, "zero-storage-int", int64(0))
		err = k8sClient.Create(ctx, zeroInt)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("storageSize must be greater than zero"))

		posInt := newUnstructuredStorageSizePolicy(ns, "pos-storage-int", int64(1073741824))
		Expect(k8sClient.Create(ctx, posInt)).To(Succeed())
	})

	It("requires timeouts.total to be greater than or equal to recovery and verify timeouts", func() {
		ns := createTestNamespace("cel-timeouts")

		badRecovery := newTestPolicy(ns, "bad-recovery-timeout", "0 3 * * *")
		badRecovery.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 45 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		err := k8sClient.Create(ctx, badRecovery)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("total timeout must be greater than or equal to recovery and verify timeouts"))

		badVerify := newTestPolicy(ns, "bad-verify-timeout", "0 3 * * *")
		badVerify.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Verify: &metav1.Duration{Duration: 40 * time.Minute},
			Total:  &metav1.Duration{Duration: 30 * time.Minute},
		}
		err = k8sClient.Create(ctx, badVerify)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("total timeout must be greater than or equal to recovery and verify timeouts"))

		validEqual := newTestPolicy(ns, "valid-equal-timeout", "0 3 * * *")
		validEqual.Spec.Timeouts = v1alpha1.TimeoutsSpec{
			Recovery: &metav1.Duration{Duration: 30 * time.Minute},
			Verify:   &metav1.Duration{Duration: 20 * time.Minute},
			Total:    &metav1.Duration{Duration: 30 * time.Minute},
		}
		Expect(k8sClient.Create(ctx, validEqual)).To(Succeed())
	})

	It("persists spec.verify.requireRPO and defaults it to false when omitted", func() {
		ns := createTestNamespace("cel-require-rpo")

		withTrue := newTestPolicy(ns, "require-rpo-true", "0 3 * * *")
		withTrue.Spec.Verify.RequireRPO = true
		Expect(k8sClient.Create(ctx, withTrue)).To(Succeed())

		var gotTrue v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: withTrue.Name}, &gotTrue)).To(Succeed())
		Expect(gotTrue.Spec.Verify.RequireRPO).To(BeTrue())

		withOmitted := newTestPolicy(ns, "require-rpo-default", "0 3 * * *")
		Expect(k8sClient.Create(ctx, withOmitted)).To(Succeed())

		var gotOmitted v1alpha1.RecoveryPolicy
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: withOmitted.Name}, &gotOmitted)).To(Succeed())
		Expect(gotOmitted.Spec.Verify.RequireRPO).To(BeFalse())

		rawOmitted := &unstructured.Unstructured{}
		rawOmitted.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("RecoveryPolicy"))
		Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: withOmitted.Name}, rawOmitted)).To(Succeed())
		val, found, err := unstructured.NestedBool(rawOmitted.Object, "spec", "verify", "requireRPO")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(val).To(BeFalse())
	})

	It("validates RecoveryRun v0.2.0 override fields, enforces immutability, and allows finalizer patches", func() {
		ns := createTestNamespace("cel-run-overrides")

		By("rejecting negative keepClusterFor on RecoveryRun")
		negKeepRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "neg-keep-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef:      corev1.LocalObjectReference{Name: testCELPolicyName},
				KeepClusterFor: &metav1.Duration{Duration: -5 * time.Minute},
			},
		}
		err := k8sClient.Create(ctx, negKeepRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("keepClusterFor must be a non-negative duration"))

		By("rejecting conflicting recoveryTarget (targetTime + targetLSN) on RecoveryRun")
		conflictTargetRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "conflict-target-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testCELPolicyName},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTime: testCELTargetTime,
					TargetLSN:  "0/16B3748",
				},
			},
		}
		err = k8sClient.Create(ctx, conflictTargetRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("at most one of targetTime, targetLSN, targetName, or targetXID may be specified"))

		By("accepting valid recoveryTarget, skipVerify: true, and keepClusterFor: 2h")
		forensicRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "valid-forensic-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: testCELPolicyName},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTime: testCELTargetTime,
				},
				SkipVerify:     true,
				KeepClusterFor: &metav1.Duration{Duration: 2 * time.Hour},
			},
		}
		Expect(k8sClient.Create(ctx, forensicRun)).To(Succeed())

		runKey := types.NamespacedName{Namespace: ns, Name: forensicRun.Name}

		By("allowing finalizer patches on an existing RecoveryRun with overrides")
		Expect(k8sClient.Get(ctx, runKey, forensicRun)).To(Succeed())
		patchBase := forensicRun.DeepCopy()
		controllerutil.AddFinalizer(forensicRun, naming.FinalizerName)
		Expect(k8sClient.Patch(ctx, forensicRun, client.MergeFrom(patchBase))).To(Succeed())

		Expect(k8sClient.Get(ctx, runKey, forensicRun)).To(Succeed())
		Expect(controllerutil.ContainsFinalizer(forensicRun, naming.FinalizerName)).To(BeTrue())

		patchBase = forensicRun.DeepCopy()
		controllerutil.RemoveFinalizer(forensicRun, naming.FinalizerName)
		Expect(k8sClient.Patch(ctx, forensicRun, client.MergeFrom(patchBase))).To(Succeed())

		By("rejecting mutations to recoveryTarget after creation")
		Expect(k8sClient.Get(ctx, runKey, forensicRun)).To(Succeed())
		forensicRun.Spec.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTime: "2026-12-15T00:00:00Z",
		}
		err = k8sClient.Update(ctx, forensicRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("recoveryTarget is immutable"))

		By("rejecting mutations to skipVerify after creation")
		Expect(k8sClient.Get(ctx, runKey, forensicRun)).To(Succeed())
		forensicRun.Spec.SkipVerify = false
		err = k8sClient.Update(ctx, forensicRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("skipVerify is immutable"))

		By("rejecting mutations to keepClusterFor after creation")
		Expect(k8sClient.Get(ctx, runKey, forensicRun)).To(Succeed())
		forensicRun.Spec.KeepClusterFor = &metav1.Duration{Duration: time.Hour}
		err = k8sClient.Update(ctx, forensicRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("keepClusterFor is immutable"))
	})

	It("validates verify statementTimeout, amcheck filters, schemaCheck, and healthChecks rules", func() {
		ns := createTestNamespace("cel-verify-v021")

		basePolicy := func(name string) *v1alpha1.RecoveryPolicy {
			return &v1alpha1.RecoveryPolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: ns,
				},
				Spec: v1alpha1.RecoveryPolicySpec{
					Schedule: "0 3 * * *",
					Source: v1alpha1.SourceSpec{
						BarmanObjectStore: &v1alpha1.BarmanObjectStoreSource{
							ObjectStoreName: "cel-ro-store",
							ServerName:      "cel-pg",
						},
					},
					Recovery: v1alpha1.RecoverySpec{
						ImageName:   testPostgresImage,
						StorageSize: resource.MustParse("10Gi"),
					},
				},
			}
		}

		By("rejecting zero verify.statementTimeout")
		zeroTimeout := basePolicy("zero-stmt-timeout")
		zeroTimeout.Spec.Verify.StatementTimeout = &metav1.Duration{Duration: 0}
		err := k8sClient.Create(ctx, zeroTimeout)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("statementTimeout must be between 1ms and 24h"))

		By("rejecting >24h verify.statementTimeout")
		hugeTimeout := basePolicy("huge-stmt-timeout")
		hugeTimeout.Spec.Verify.StatementTimeout = &metav1.Duration{Duration: 25 * time.Hour}
		err = k8sClient.Create(ctx, hugeTimeout)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("statementTimeout must be between 1ms and 24h"))

		By("rejecting invalid per-assertion statementTimeout")
		badAssertTimeout := basePolicy("bad-assert-timeout")
		badAssertTimeout.Spec.Verify.Assertions = []v1alpha1.SQLAssertion{
			{
				Name:             "orders-exists",
				Database:         testOrdersDBName,
				Query:            "SELECT true",
				StatementTimeout: &metav1.Duration{Duration: -1 * time.Second},
			},
		}
		err = k8sClient.Create(ctx, badAssertTimeout)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("statementTimeout must be between 1ms and 24h"))

		By("rejecting blank or control-char amcheck filter entries")
		blankFilter := basePolicy("blank-amcheck-filter")
		blankFilter.Spec.Verify.Amcheck.IncludeSchemas = []string{"   "}
		err = k8sClient.Create(ctx, blankFilter)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("includeSchemas entries must be non-blank and free of control characters"))

		ctrlCharFilter := basePolicy("ctrl-amcheck-filter")
		ctrlCharFilter.Spec.Verify.Amcheck.ExcludeTables = []string{"public.orders\n--bad"}
		err = k8sClient.Create(ctx, ctrlCharFilter)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("excludeTables entries must be non-blank and free of control characters"))

		By("rejecting blank schemaCheck.excludeDatabases entries")
		blankSchemaExcl := basePolicy("blank-schema-excl")
		blankSchemaExcl.Spec.Verify.SchemaCheck = &v1alpha1.SchemaCheckSpec{
			Enabled:          true,
			ExcludeDatabases: []string{""},
		}
		err = k8sClient.Create(ctx, blankSchemaExcl)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("excludeDatabases entries must be non-blank and free of control characters"))

		By("rejecting expectedExtensions with empty names list")
		emptyExtNames := basePolicy("empty-ext-names")
		emptyExtNames.Spec.Verify.HealthChecks = &v1alpha1.HealthChecksSpec{
			ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
				{Database: testOrdersDBName, Names: []string{}},
			},
		}
		err = k8sClient.Create(ctx, emptyExtNames)
		Expect(err).To(HaveOccurred())

		By("rejecting expectedExtensions with blank database name")
		blankExtDB := basePolicy("blank-ext-db")
		blankExtDB.Spec.Verify.HealthChecks = &v1alpha1.HealthChecksSpec{
			ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
				{Database: "   ", Names: []string{"pg_trgm"}},
			},
		}
		err = k8sClient.Create(ctx, blankExtDB)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("database must be non-blank and free of control characters"))

		By("accepting valid v0.2.1 verify configuration")
		validPolicy := basePolicy("valid-v021-verify")
		validPolicy.Spec.Verify = v1alpha1.VerifySpec{
			StatementTimeout: &metav1.Duration{Duration: 45 * time.Second},
			Amcheck: v1alpha1.AmcheckSpec{
				Mode:             v1alpha1.AmcheckModeBtree,
				Jobs:             2,
				ExcludeDatabases: []string{postgresContainer},
				IncludeSchemas:   []string{"public"},
				ExcludeSchemas:   []string{"archive"},
				IncludeTables:    []string{"public.orders*"},
				ExcludeTables:    []string{"public.orders_tmp"},
			},
			SchemaCheck: &v1alpha1.SchemaCheckSpec{
				Enabled:          true,
				ExcludeDatabases: []string{postgresContainer},
			},
			HealthChecks: &v1alpha1.HealthChecksSpec{
				InvalidIndexes:   true,
				DataChecksums:    true,
				ExcludeDatabases: []string{postgresContainer},
				ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
					{Database: testOrdersDBName, Names: []string{"pg_trgm", "uuid-ossp"}},
				},
			},
			Assertions: []v1alpha1.SQLAssertion{
				{
					Name:             "orders-exists",
					Database:         testOrdersDBName,
					Query:            "SELECT EXISTS (SELECT 1 FROM public.orders)",
					StatementTimeout: &metav1.Duration{Duration: 2 * time.Minute},
				},
			},
		}
		Expect(k8sClient.Create(ctx, validPolicy)).To(Succeed())
	})
})
