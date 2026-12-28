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
	testCELPolicyName  = "policy-a"
	testCELTargetTime  = "2026-12-14T00:00:00Z"
	testCELTargetLSN   = "0/16B3748"
	testCELBlankSpaces = "   "
	testCELSnapName1   = "snap-1"
	testOrdersDBName   = "orders"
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
						"objectStoreName": testObjectStoreName,
						"serverName":      testServerName,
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
			TargetLSN:  testCELTargetLSN,
		}
		err := k8sClient.Create(ctx, invalid)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("at most one of targetTime, targetTimeOffset, targetLSN, targetName, or targetXID may be specified"))

		valid := newTestPolicy(ns, "valid-backup-target-time", "0 3 * * *")
		valid.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			BackupID:   "20261214T000000",
			TargetTime: testCELTargetTime,
		}
		Expect(k8sClient.Create(ctx, valid)).To(Succeed())
	})

	It("requires targetTime, targetTimeOffset, targetLSN, or targetXID when recoveryTarget.exclusive is true", func() {
		ns := createTestNamespace("cel-target-exclusive")

		invalidWithName := newTestPolicy(ns, "exclusive-target-name", "0 3 * * *")
		invalidWithName.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetName: "rp1",
			Exclusive:  new(true),
		}
		err := k8sClient.Create(ctx, invalidWithName)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exclusive requires targetTime, targetTimeOffset, targetLSN, or targetXID"))

		invalidEmpty := newTestPolicy(ns, "exclusive-empty", "0 3 * * *")
		invalidEmpty.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			Exclusive: new(true),
		}
		err = k8sClient.Create(ctx, invalidEmpty)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exclusive requires targetTime, targetTimeOffset, targetLSN, or targetXID"))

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
					TargetLSN:  testCELTargetLSN,
				},
			},
		}
		err = k8sClient.Create(ctx, conflictTargetRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("at most one of targetTime, targetTimeOffset, targetLSN, targetName, or targetXID may be specified"))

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
		blankFilter.Spec.Verify.Amcheck.IncludeSchemas = []string{testCELBlankSpaces}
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
				{Database: testCELBlankSpaces, Names: []string{"pg_trgm"}},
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

	It("validates targetTimeOffset positive duration, mutual exclusion, backupID/exclusive pairing, and RecoveryRun immutability", func() {
		ns := createTestNamespace("cel-target-offset")
		const mutexMsg = "at most one of targetTime, targetTimeOffset, targetLSN, targetName, or targetXID may be specified"

		By("rejecting zero and negative targetTimeOffset")
		zeroOffset := newTestPolicy(ns, "zero-offset", "0 3 * * *")
		zeroOffset.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: 0},
		}
		err := k8sClient.Create(ctx, zeroOffset)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("targetTimeOffset must be a positive duration"))

		negOffset := newTestPolicy(ns, "neg-offset", "0 3 * * *")
		negOffset.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			TargetTimeOffset: &metav1.Duration{Duration: -time.Hour},
		}
		err = k8sClient.Create(ctx, negOffset)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("targetTimeOffset must be a positive duration"))

		By("rejecting targetTimeOffset combined with targetTime, targetLSN, targetName, or targetXID")
		for _, tc := range []struct {
			name   string
			target *v1alpha1.RecoveryTargetSpec
		}{
			{
				name: "offset-plus-time",
				target: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
					TargetTime:       testCELTargetTime,
				},
			},
			{
				name: "offset-plus-lsn",
				target: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
					TargetLSN:        testCELTargetLSN,
				},
			},
			{
				name: "offset-plus-name",
				target: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
					TargetName:       "before-migration",
				},
			},
			{
				name: "offset-plus-xid",
				target: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
					TargetXID:        "424242",
				},
			},
		} {
			p := newTestPolicy(ns, tc.name, "0 3 * * *")
			p.Spec.Source.RecoveryTarget = tc.target
			err = k8sClient.Create(ctx, p)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(mutexMsg))
		}

		By("accepting targetTimeOffset with backupID and exclusive: true on RecoveryPolicy and RecoveryRun")
		validPolicy := newTestPolicy(ns, "valid-offset-policy", "0 3 * * *")
		validPolicy.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
			BackupID:         "20261227T010000",
			TargetTimeOffset: &metav1.Duration{Duration: 25 * time.Hour},
			Exclusive:        new(true),
		}
		Expect(k8sClient.Create(ctx, validPolicy)).To(Succeed())

		validRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "valid-offset-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: validPolicy.Name},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					BackupID:         "20261227T010000",
					TargetTimeOffset: &metav1.Duration{Duration: 2 * time.Hour},
					Exclusive:        new(true),
				},
			},
		}
		Expect(k8sClient.Create(ctx, validRun)).To(Succeed())

		By("enforcing RecoveryRun.spec.recoveryTarget immutability when targetTimeOffset is mutated")
		runKey := types.NamespacedName{Namespace: ns, Name: validRun.Name}
		Expect(k8sClient.Get(ctx, runKey, validRun)).To(Succeed())
		validRun.Spec.RecoveryTarget.TargetTimeOffset = &metav1.Duration{Duration: 6 * time.Hour}
		err = k8sClient.Update(ctx, validRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("recoveryTarget is immutable"))
	})

	It("validates SourceSpec topologies and VolumeSnapshotsSource selector, name, and groupByLabel rules", func() {
		ns := createTestNamespace("cel-source-vs")

		newPolicyWithSource := func(name string, src v1alpha1.SourceSpec) *v1alpha1.RecoveryPolicy {
			p := newTestPolicy(ns, name, "0 3 * * *")
			p.Spec.Source = src
			return p
		}

		barmanSrc := &v1alpha1.BarmanObjectStoreSource{
			ObjectStoreName: testObjectStoreName,
			ServerName:      testServerName,
		}
		pluginSrc := &v1alpha1.CNPGPluginSource{
			Name:       "pgbackrest.cnpg.opera.com",
			Parameters: map[string]string{"pgbackrestObjectName": "prod-repo", "stanza": "main"},
		}
		selectorVS := &v1alpha1.VolumeSnapshotsSource{
			Storage: v1alpha1.VolumeSnapshotRef{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{cnpgClusterLabel: testServerName, testPVCRoleLabel: testPVCRolePGData},
				},
			},
		}

		By("accepting pure barmanObjectStore, pure plugin, pure volumeSnapshots, and hybrid volumeSnapshots + archive")
		Expect(k8sClient.Create(ctx, newPolicyWithSource("pure-barman", v1alpha1.SourceSpec{
			BarmanObjectStore: barmanSrc,
		}))).To(Succeed())
		Expect(k8sClient.Create(ctx, newPolicyWithSource("pure-plugin", v1alpha1.SourceSpec{
			Plugin: pluginSrc,
		}))).To(Succeed())
		Expect(k8sClient.Create(ctx, newPolicyWithSource("pure-vs-selector", v1alpha1.SourceSpec{
			VolumeSnapshots: selectorVS,
		}))).To(Succeed())
		Expect(k8sClient.Create(ctx, newPolicyWithSource("pure-vs-expr", v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{Key: cnpgClusterLabel, Operator: metav1.LabelSelectorOpIn, Values: []string{testServerName}},
						},
					},
				},
				GroupByLabel: "velero.io/backup-name",
			},
		}))).To(Succeed())
		Expect(k8sClient.Create(ctx, newPolicyWithSource("hybrid-vs-barman", v1alpha1.SourceSpec{
			BarmanObjectStore: barmanSrc,
			VolumeSnapshots:   selectorVS,
			RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
			},
		}))).To(Succeed())
		Expect(k8sClient.Create(ctx, newPolicyWithSource("hybrid-vs-plugin", v1alpha1.SourceSpec{
			Plugin:          pluginSrc,
			VolumeSnapshots: selectorVS,
			RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
			},
		}))).To(Succeed())

		By("rejecting empty source, barmanObjectStore + plugin, and recoveryTarget on pure volumeSnapshots")
		err := k8sClient.Create(ctx, newPolicyWithSource("empty-source", v1alpha1.SourceSpec{}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("at least one of barmanObjectStore, plugin, or volumeSnapshots must be specified"))

		err = k8sClient.Create(ctx, newPolicyWithSource("both-archives", v1alpha1.SourceSpec{
			BarmanObjectStore: barmanSrc,
			Plugin:            pluginSrc,
			VolumeSnapshots:   selectorVS,
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("barmanObjectStore and plugin are mutually exclusive"))

		err = k8sClient.Create(ctx, newPolicyWithSource("pure-vs-with-target", v1alpha1.SourceSpec{
			VolumeSnapshots: selectorVS,
			RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: time.Hour},
			},
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("recoveryTarget requires barmanObjectStore or plugin for WAL archive recovery"))

		By("rejecting empty selector, name + selector together, empty VolumeSnapshotRef, and blank/control-char groupByLabel")
		err = k8sClient.Create(ctx, newPolicyWithSource("vs-empty-selector", v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{},
				},
			},
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("selector must specify at least one of matchLabels or matchExpressions"))

		err = k8sClient.Create(ctx, newPolicyWithSource("vs-name-and-selector", v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Name: testCELSnapName1,
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{testAppLabel: "pg"},
					},
				},
			},
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exactly one of name or selector must be specified"))

		err = k8sClient.Create(ctx, newPolicyWithSource("vs-neither-name-nor-selector", v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{},
			},
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("exactly one of name or selector must be specified"))

		err = k8sClient.Create(ctx, newPolicyWithSource("vs-blank-group", v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage:      v1alpha1.VolumeSnapshotRef{Name: testCELSnapName1},
				GroupByLabel: testCELBlankSpaces,
			},
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("groupByLabel must be non-blank and free of control characters"))

		err = k8sClient.Create(ctx, newPolicyWithSource("vs-ctrl-group", v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage:      v1alpha1.VolumeSnapshotRef{Name: testCELSnapName1},
				GroupByLabel: "cnpg.io/backup\nname",
			},
		}))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("groupByLabel must be non-blank and free of control characters"))
	})

	It("validates walStorageSize, tablespaces, cross-field volumeSnapshots rules, and RecoveryRun.spec.volumeSnapshots immutability", func() {
		ns := createTestNamespace("cel-vs-recovery")

		By("rejecting volumeSnapshots.walStorage when recovery.walStorageSize is omitted")
		missingWalSize := newTestPolicy(ns, "missing-wal-size", "0 3 * * *")
		missingWalSize.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage:    v1alpha1.VolumeSnapshotRef{Name: "pgdata-snap"},
				WalStorage: &v1alpha1.VolumeSnapshotRef{Name: "pgwal-snap"},
			},
		}
		err := k8sClient.Create(ctx, missingWalSize)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("recovery.walStorageSize is required when source.volumeSnapshots.walStorage is specified"))

		By("rejecting non-positive recovery.walStorageSize")
		zeroWal := newTestPolicy(ns, "zero-wal-size", "0 3 * * *")
		zeroQty := resource.MustParse("0")
		zeroWal.Spec.Recovery.WalStorageSize = &zeroQty
		err = k8sClient.Create(ctx, zeroWal)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("walStorageSize must be greater than zero"))

		negWal := newTestPolicy(ns, "neg-wal-size", "0 3 * * *")
		negQty := resource.MustParse("-1Gi")
		negWal.Spec.Recovery.WalStorageSize = &negQty
		err = k8sClient.Create(ctx, negWal)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("walStorageSize must be greater than zero"))

		By("rejecting volumeSnapshots.tablespaceStorage key missing from recovery.tablespaces")
		missingTbs := newTestPolicy(ns, "missing-tbs", "0 3 * * *")
		missingTbs.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{Name: "pgdata-snap"},
				TablespaceStorage: map[string]v1alpha1.VolumeSnapshotRef{
					"fast_ssd": {Name: "tbs-fast-snap"},
				},
			},
		}
		err = k8sClient.Create(ctx, missingTbs)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("every tablespace in source.volumeSnapshots.tablespaceStorage must be configured in recovery.tablespaces"))

		By("rejecting reserved pg_ tablespace prefix")
		reservedTbs := newTestPolicy(ns, "reserved-pg-tbs", "0 3 * * *")
		reservedTbs.Spec.Recovery.Tablespaces = []v1alpha1.TablespaceRecoverySpec{
			{
				Name:        "pg_custom",
				StorageSize: resource.MustParse("5Gi"),
			},
		}
		err = k8sClient.Create(ctx, reservedTbs)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("must not start with reserved prefix pg_"))

		By("accepting valid multi-volume CSI VolumeSnapshot policy with walStorageSize and tablespaces")
		validMulti := newTestPolicy(ns, "valid-multi-vs", "0 3 * * *")
		walQty := resource.MustParse("2Gi")
		validMulti.Spec.Recovery.WalStorageSize = &walQty
		validMulti.Spec.Recovery.Tablespaces = []v1alpha1.TablespaceRecoverySpec{
			{Name: "archive_tbs", StorageSize: resource.MustParse("20Gi")},
		}
		validMulti.Spec.Source = v1alpha1.SourceSpec{
			VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage:    v1alpha1.VolumeSnapshotRef{Name: "pgdata-snap-1"},
				WalStorage: &v1alpha1.VolumeSnapshotRef{Name: "pgwal-snap-1"},
				TablespaceStorage: map[string]v1alpha1.VolumeSnapshotRef{
					"archive_tbs": {Name: "tbs-archive-snap-1"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, validMulti)).To(Succeed())

		By("enforcing RecoveryRun.spec.volumeSnapshots immutability while allowing finalizer patches")
		snapRun := &v1alpha1.RecoveryRun{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "immutable-vs-run",
				Namespace: ns,
			},
			Spec: v1alpha1.RecoveryRunSpec{
				PolicyRef: corev1.LocalObjectReference{Name: validMulti.Name},
				VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
					Storage: v1alpha1.VolumeSnapshotRef{Name: "pgdata-snap-override-1"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, snapRun)).To(Succeed())

		runKey := types.NamespacedName{Namespace: ns, Name: snapRun.Name}
		Expect(k8sClient.Get(ctx, runKey, snapRun)).To(Succeed())
		patchBase := snapRun.DeepCopy()
		controllerutil.AddFinalizer(snapRun, naming.FinalizerName)
		Expect(k8sClient.Patch(ctx, snapRun, client.MergeFrom(patchBase))).To(Succeed())

		Expect(k8sClient.Get(ctx, runKey, snapRun)).To(Succeed())
		snapRun.Spec.VolumeSnapshots.Storage.Name = "pgdata-snap-override-2"
		err = k8sClient.Update(ctx, snapRun)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("volumeSnapshots is immutable"))

		patchBase = snapRun.DeepCopy()
		controllerutil.RemoveFinalizer(snapRun, naming.FinalizerName)
		Expect(k8sClient.Patch(ctx, snapRun, client.MergeFrom(patchBase))).To(Succeed())
	})
})
