package cnpg

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

const (
	testOrdersDB   = "orders"
	testPostgresDB = "postgres"
)

func TestBuildVerifyJob(t *testing.T) {
	policy, run := basePolicyAndRun()
	policy.Spec.Verify = v1alpha1.VerifySpec{
		Amcheck: v1alpha1.AmcheckSpec{
			Mode:             v1alpha1.AmcheckModeHeapAllIndexed,
			Jobs:             4,
			ExcludeDatabases: []string{"template0", "scratch"},
		},
		Assertions: []v1alpha1.SQLAssertion{
			{
				Name:     "orders-not-empty",
				Database: testOrdersDB,
				Query:    "SELECT count(*) > 0 FROM orders",
			},
		},
	}

	const (
		clusterName = "mint-prod-orders-abc123"
		jobName     = "mint-prod-orders-abc123-verify"
		workerImage = "ghcr.io/dusyachkin/cnpg-mint-worker:v0.1.0"
	)

	job, err := BuildVerifyJob(policy, run, clusterName, jobName, workerImage)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertVerifyJobMeta(t, job, policy, run, jobName)
	assertVerifyJobSecurityContext(t, job.Spec.Template.Spec, workerImage)
	assertVerifyJobVolumes(t, job.Spec.Template.Spec, clusterName)
	assertVerifyJobEnv(t, job.Spec.Template.Spec.Containers[0], clusterName)
}

func assertVerifyJobMeta(
	t *testing.T,
	job *batchv1.Job,
	policy *v1alpha1.RecoveryPolicy,
	run *v1alpha1.RecoveryRun,
	jobName string,
) {
	t.Helper()

	if job.Name != jobName {
		t.Errorf("Job.Name = %q, want %q", job.Name, jobName)
	}
	if job.Namespace != run.Namespace {
		t.Errorf("Job.Namespace = %q, want %q", job.Namespace, run.Namespace)
	}

	wantLabels := map[string]string{
		"cnpg-mint.io/policy": policy.Name,
		"cnpg-mint.io/run":    run.Name,
		"cnpg-mint.io/role":   "verify",
	}
	if !reflect.DeepEqual(job.Labels, wantLabels) {
		t.Errorf("Job.Labels = %v, want %v", job.Labels, wantLabels)
	}
	if !reflect.DeepEqual(job.Spec.Template.Labels, wantLabels) {
		t.Errorf("PodTemplate.Labels = %v, want %v", job.Spec.Template.Labels, wantLabels)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("BackoffLimit = %v, want 0", job.Spec.BackoffLimit)
	}
	wantDeadline := int64(policy.Spec.Timeouts.GetVerifyTimeout().Seconds())
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != wantDeadline {
		t.Errorf("ActiveDeadlineSeconds = %v, want %d", job.Spec.ActiveDeadlineSeconds, wantDeadline)
	}
}

func assertVerifyJobSecurityContext(t *testing.T, podSpec corev1.PodSpec, workerImage string) {
	t.Helper()

	if podSpec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("RestartPolicy = %q, want Never", podSpec.RestartPolicy)
	}
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken != false {
		t.Errorf("AutomountServiceAccountToken = %v, want false", podSpec.AutomountServiceAccountToken)
	}

	psc := podSpec.SecurityContext
	if psc == nil {
		t.Fatalf("PodSecurityContext must not be nil")
	}
	if psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot {
		t.Errorf("RunAsNonRoot = %v, want true", psc.RunAsNonRoot)
	}
	if psc.RunAsUser != nil {
		t.Errorf("RunAsUser = %v, want nil (OpenShift restricted-v2 arbitrary UID compatibility)", *psc.RunAsUser)
	}
	if psc.RunAsGroup != nil {
		t.Errorf("RunAsGroup = %v, want nil (OpenShift restricted-v2 arbitrary UID compatibility)", *psc.RunAsGroup)
	}
	if psc.FSGroup != nil {
		t.Errorf("FSGroup = %v, want nil (OpenShift restricted-v2 arbitrary UID compatibility)", *psc.FSGroup)
	}
	if psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("SeccompProfile = %+v, want RuntimeDefault", psc.SeccompProfile)
	}

	if len(podSpec.Containers) != 1 {
		t.Fatalf("len(Containers) = %d, want 1", len(podSpec.Containers))
	}
	assertVerifyContainerSecurityContext(t, podSpec.Containers[0], workerImage)
}

func assertVerifyContainerSecurityContext(t *testing.T, c corev1.Container, workerImage string) {
	t.Helper()

	if c.Image != workerImage {
		t.Errorf("Container.Image = %q, want %q", c.Image, workerImage)
	}
	if c.SecurityContext == nil {
		t.Fatalf("Container.SecurityContext must not be nil")
	}
	if c.SecurityContext.AllowPrivilegeEscalation == nil || *c.SecurityContext.AllowPrivilegeEscalation != false {
		t.Errorf("AllowPrivilegeEscalation = %v, want false", c.SecurityContext.AllowPrivilegeEscalation)
	}
	if c.SecurityContext.ReadOnlyRootFilesystem == nil || !*c.SecurityContext.ReadOnlyRootFilesystem {
		t.Errorf("ReadOnlyRootFilesystem = %v, want true", c.SecurityContext.ReadOnlyRootFilesystem)
	}
	if c.SecurityContext.Capabilities == nil || !reflect.DeepEqual(c.SecurityContext.Capabilities.Drop, []corev1.Capability{"ALL"}) {
		t.Errorf("Capabilities = %+v, want Drop=[ALL]", c.SecurityContext.Capabilities)
	}
	if c.TerminationMessagePath != worker.DefaultTerminationLogPath {
		t.Errorf("TerminationMessagePath = %q, want %q", c.TerminationMessagePath, worker.DefaultTerminationLogPath)
	}
	if c.TerminationMessagePolicy != corev1.TerminationMessageReadFile {
		t.Errorf("TerminationMessagePolicy = %q, want File", c.TerminationMessagePolicy)
	}
}

func assertVerifyJobVolumes(t *testing.T, podSpec corev1.PodSpec, clusterName string) {
	t.Helper()

	volByName := make(map[string]corev1.Volume, len(podSpec.Volumes))
	for _, v := range podSpec.Volumes {
		volByName[v.Name] = v
	}
	tmpVol, ok := volByName["tmp"]
	if !ok || tmpVol.EmptyDir == nil {
		t.Errorf("tmp volume must be EmptyDir, got %+v", tmpVol)
	}
	caVol, ok := volByName["pg-ca"]
	if !ok || caVol.Secret == nil {
		t.Fatalf("pg-ca volume must be Secret, got %+v", caVol)
	}
	if caVol.Secret.SecretName != clusterName+"-ca" {
		t.Errorf("pg-ca SecretName = %q, want %q", caVol.Secret.SecretName, clusterName+"-ca")
	}
	wantItems := []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}
	if !reflect.DeepEqual(caVol.Secret.Items, wantItems) {
		t.Errorf("pg-ca Items = %+v, want strictly %+v (no ca.key)", caVol.Secret.Items, wantItems)
	}

	c := podSpec.Containers[0]
	mountByName := make(map[string]corev1.VolumeMount, len(c.VolumeMounts))
	for _, m := range c.VolumeMounts {
		mountByName[m.Name] = m
	}
	if m, ok := mountByName["tmp"]; !ok || m.MountPath != "/tmp" || m.ReadOnly {
		t.Errorf("tmp mount = %+v, want /tmp writable", m)
	}
	if m, ok := mountByName["pg-ca"]; !ok || m.MountPath != "/certs" || !m.ReadOnly {
		t.Errorf("pg-ca mount = %+v, want /certs ReadOnly=true", m)
	}
}

func assertVerifyJobEnv(t *testing.T, c corev1.Container, clusterName string) {
	t.Helper()

	envByName := make(map[string]corev1.EnvVar, len(c.Env))
	for _, e := range c.Env {
		envByName[e.Name] = e
	}
	assertEnvVal := func(name, want string) {
		t.Helper()
		e, ok := envByName[name]
		if !ok {
			t.Errorf("missing env var %q", name)
			return
		}
		if e.Value != want {
			t.Errorf("env %s = %q, want %q", name, e.Value, want)
		}
	}
	assertEnvSecret := func(name, secretName, key string) {
		t.Helper()
		e, ok := envByName[name]
		if !ok || e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
			t.Errorf("env %s must use SecretKeyRef", name)
			return
		}
		ref := e.ValueFrom.SecretKeyRef
		if ref.Name != secretName || ref.Key != key {
			t.Errorf("env %s SecretKeyRef = %s/%s, want %s/%s", name, ref.Name, ref.Key, secretName, key)
		}
	}

	assertEnvVal("HOME", "/tmp")
	assertEnvVal("PGHOST", clusterName+"-rw")
	assertEnvVal("PGPORT", "5432")
	assertEnvSecret("PGUSER", clusterName+"-superuser", "username")
	assertEnvSecret("PGPASSWORD", clusterName+"-superuser", "password")
	assertEnvVal("PGSSLMODE", "verify-ca")
	assertEnvVal("PGSSLROOTCERT", "/certs/ca.crt")

	cfgEnv, ok := envByName[worker.EnvVerifyConfig]
	if !ok {
		t.Fatalf("missing env var %q", worker.EnvVerifyConfig)
	}
	var gotCfg worker.Config
	if err := json.Unmarshal([]byte(cfgEnv.Value), &gotCfg); err != nil {
		t.Fatalf("failed to unmarshal %s: %v", worker.EnvVerifyConfig, err)
	}
	wantCfg := worker.Config{
		Amcheck: worker.AmcheckConfig{
			Mode:             v1alpha1.AmcheckModeHeapAllIndexed,
			Jobs:             4,
			ExcludeDatabases: []string{"template0", "scratch"},
		},
		Assertions: []v1alpha1.SQLAssertion{
			{
				Name:     "orders-not-empty",
				Database: "orders",
				Query:    "SELECT count(*) > 0 FROM orders",
			},
		},
		StatementTimeout: "30s",
	}
	if !reflect.DeepEqual(gotCfg, wantCfg) {
		t.Errorf("worker.Config = %+v, want %+v", gotCfg, wantCfg)
	}
}

func TestBuildVerifyJob_Defaults(t *testing.T) {
	policy, run := basePolicyAndRun()
	policy.Spec.Verify = v1alpha1.VerifySpec{}

	job, err := BuildVerifyJob(policy, run, "mint-c1", "mint-c1-verify", "worker:latest")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var cfgJSON string
	for _, e := range job.Spec.Template.Spec.Containers[0].Env {
		if e.Name == worker.EnvVerifyConfig {
			cfgJSON = e.Value
			break
		}
	}
	var cfg worker.Config
	if err := json.Unmarshal([]byte(cfgJSON), &cfg); err != nil {
		t.Fatalf("failed to unmarshal config: %v", err)
	}
	if cfg.Amcheck.Mode != v1alpha1.AmcheckModeBtree {
		t.Errorf("default Amcheck.Mode = %q, want %q", cfg.Amcheck.Mode, v1alpha1.AmcheckModeBtree)
	}
	if cfg.Amcheck.Jobs != 2 {
		t.Errorf("default Amcheck.Jobs = %d, want 2", cfg.Amcheck.Jobs)
	}
	if cfg.StatementTimeout != "30s" {
		t.Errorf("StatementTimeout = %q, want 30s", cfg.StatementTimeout)
	}
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 1200 {
		t.Errorf("default ActiveDeadlineSeconds = %v, want 1200", job.Spec.ActiveDeadlineSeconds)
	}
}

func TestBuildVerifyJob_CustomVerifyTimeout(t *testing.T) {
	policy, run := basePolicyAndRun()
	policy.Spec.Timeouts.Verify = &metav1.Duration{Duration: 7 * time.Minute}

	job, err := BuildVerifyJob(policy, run, "mint-c1", "mint-c1-verify", "worker:latest")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 420 {
		t.Errorf("ActiveDeadlineSeconds = %v, want 420", job.Spec.ActiveDeadlineSeconds)
	}
}

func TestBuildVerifyJob_Errors(t *testing.T) {
	policy, run := basePolicyAndRun()

	const testErrWorkerImage = "img"
	cases := []struct {
		name        string
		policy      *v1alpha1.RecoveryPolicy
		run         *v1alpha1.RecoveryRun
		clusterName string
		jobName     string
		workerImage string
	}{
		{"nil policy", nil, run, "c1", "j1", testErrWorkerImage},
		{"nil run", policy, nil, "c1", "j1", testErrWorkerImage},
		{"empty clusterName", policy, run, "", "j1", testErrWorkerImage},
		{"empty jobName", policy, run, "c1", "", testErrWorkerImage},
		{"empty workerImage", policy, run, "c1", "j1", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildVerifyJob(tc.policy, tc.run, tc.clusterName, tc.jobName, tc.workerImage); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestBuildVerifyJob_SchedulingAndResources(t *testing.T) {
	defaultResources := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
	}

	const (
		workerImage     = "ghcr.io/dusyachkin/cnpg-mint-worker:v0.1.0"
		testPoolKey     = "pool"
		testDRPool      = "dr"
		testVerifyPool  = "verify-pool"
		testVerifyTaint = "verify-taint"
	)

	cases := []struct {
		name               string
		recoverySelector   map[string]string
		recoveryTolerate   []corev1.Toleration
		verifySelector     map[string]string
		verifyTolerate     []corev1.Toleration
		verifyResources    corev1.ResourceRequirements
		mutateAfterBuild   bool
		checkPSSRestricted bool
		wantSelector       map[string]string
		wantTolerations    []corev1.Toleration
		wantResources      corev1.ResourceRequirements
	}{
		{
			name:             "inherits scheduling from recoverySpec and applies default resources",
			recoverySelector: map[string]string{testPoolKey: testDRPool},
			recoveryTolerate: []corev1.Toleration{
				{Key: testDRPool, Effect: corev1.TaintEffectNoSchedule},
			},
			wantSelector: map[string]string{testPoolKey: testDRPool},
			wantTolerations: []corev1.Toleration{
				{Key: testDRPool, Effect: corev1.TaintEffectNoSchedule},
			},
			wantResources: defaultResources,
		},
		{
			name:             "explicit verifySpec overrides recoverySpec and defaults",
			recoverySelector: map[string]string{testPoolKey: testDRPool},
			recoveryTolerate: []corev1.Toleration{
				{Key: testDRPool, Effect: corev1.TaintEffectNoSchedule},
			},
			verifySelector: map[string]string{testPoolKey: testVerifyPool},
			verifyTolerate: []corev1.Toleration{
				{Key: testVerifyTaint, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
			},
			verifyResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
			wantSelector: map[string]string{testPoolKey: testVerifyPool},
			wantTolerations: []corev1.Toleration{
				{Key: testVerifyTaint, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute},
			},
			wantResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
		},
		{
			name:             "partial resources override preserves nil limits without merging defaults",
			recoverySelector: nil,
			recoveryTolerate: nil,
			verifyResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
			},
			wantSelector:    nil,
			wantTolerations: nil,
			wantResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
			},
		},
		{
			name:             "claims-only resources override preserves claims without merging defaults",
			recoverySelector: nil,
			recoveryTolerate: nil,
			verifyResources: corev1.ResourceRequirements{
				Claims: []corev1.ResourceClaim{{Name: "gpu"}},
			},
			wantSelector:    nil,
			wantTolerations: nil,
			wantResources: corev1.ResourceRequirements{
				Claims: []corev1.ResourceClaim{{Name: "gpu"}},
			},
		},
		{
			name:               "neither verifySpec nor recoverySpec sets scheduling, defaults and PSS remain",
			recoverySelector:   nil,
			recoveryTolerate:   nil,
			checkPSSRestricted: true,
			wantSelector:       nil,
			wantTolerations:    nil,
			wantResources:      defaultResources,
		},
		{
			name:             "mutating verify policy after build does not mutate job",
			recoverySelector: map[string]string{testPoolKey: testDRPool},
			recoveryTolerate: []corev1.Toleration{
				{Key: testDRPool, Effect: corev1.TaintEffectNoSchedule, TolerationSeconds: new(int64(30))},
			},
			verifySelector: map[string]string{"zone": "a"},
			verifyTolerate: []corev1.Toleration{
				{Key: "verify-node", Effect: corev1.TaintEffectNoSchedule, TolerationSeconds: new(int64(60))},
			},
			verifyResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("200m"),
					corev1.ResourceMemory: resource.MustParse("256Mi"),
				},
			},
			mutateAfterBuild: true,
			wantSelector:     map[string]string{"zone": "a"},
			wantTolerations: []corev1.Toleration{
				{Key: "verify-node", Effect: corev1.TaintEffectNoSchedule, TolerationSeconds: new(int64(60))},
			},
			wantResources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("200m"),
					corev1.ResourceMemory: resource.MustParse("256Mi"),
				},
			},
		},
		{
			name:             "mutating inherited recovery policy after build does not mutate job",
			recoverySelector: map[string]string{testPoolKey: testDRPool},
			recoveryTolerate: []corev1.Toleration{
				{Key: testDRPool, Effect: corev1.TaintEffectNoSchedule, TolerationSeconds: new(int64(45))},
			},
			mutateAfterBuild: true,
			wantSelector:     map[string]string{testPoolKey: testDRPool},
			wantTolerations: []corev1.Toleration{
				{Key: testDRPool, Effect: corev1.TaintEffectNoSchedule, TolerationSeconds: new(int64(45))},
			},
			wantResources: defaultResources,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Recovery.NodeSelector = tc.recoverySelector
			policy.Spec.Recovery.Tolerations = tc.recoveryTolerate
			policy.Spec.Verify.NodeSelector = tc.verifySelector
			policy.Spec.Verify.Tolerations = tc.verifyTolerate
			policy.Spec.Verify.Resources = tc.verifyResources

			job, err := BuildVerifyJob(policy, run, "mint-c1", "mint-c1-verify", workerImage)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.mutateAfterBuild {
				if policy.Spec.Recovery.NodeSelector != nil {
					policy.Spec.Recovery.NodeSelector[testPoolKey] = "changed-pool"
				}
				if len(policy.Spec.Recovery.Tolerations) > 0 {
					policy.Spec.Recovery.Tolerations[0].Key = "changed-recovery-key"
					if policy.Spec.Recovery.Tolerations[0].TolerationSeconds != nil {
						*policy.Spec.Recovery.Tolerations[0].TolerationSeconds = 999
					}
				}
				if policy.Spec.Verify.NodeSelector != nil {
					policy.Spec.Verify.NodeSelector["zone"] = "changed-zone"
				}
				if len(policy.Spec.Verify.Tolerations) > 0 {
					policy.Spec.Verify.Tolerations[0].Key = "changed-verify-key"
					if policy.Spec.Verify.Tolerations[0].TolerationSeconds != nil {
						*policy.Spec.Verify.Tolerations[0].TolerationSeconds = 999
					}
				}
				if policy.Spec.Verify.Resources.Requests != nil {
					policy.Spec.Verify.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("9")
				}
			}

			podSpec := job.Spec.Template.Spec
			if !reflect.DeepEqual(podSpec.NodeSelector, tc.wantSelector) {
				t.Errorf("NodeSelector = %v, want %v", podSpec.NodeSelector, tc.wantSelector)
			}
			if !reflect.DeepEqual(podSpec.Tolerations, tc.wantTolerations) {
				t.Errorf("Tolerations = %#v, want %#v", podSpec.Tolerations, tc.wantTolerations)
			}
			if len(podSpec.Containers) != 1 {
				t.Fatalf("len(Containers) = %d, want 1", len(podSpec.Containers))
			}
			gotResources := podSpec.Containers[0].Resources
			if !reflect.DeepEqual(gotResources, tc.wantResources) {
				t.Errorf("Resources = %#v, want %#v", gotResources, tc.wantResources)
			}
			if tc.checkPSSRestricted {
				assertVerifyJobSecurityContext(t, podSpec, workerImage)
			}
		})
	}
}

func decodeVerifyJobConfig(t *testing.T, job *batchv1.Job) worker.Config {
	t.Helper()

	var rawCfg string
	for _, env := range job.Spec.Template.Spec.Containers[0].Env {
		if env.Name == worker.EnvVerifyConfig {
			rawCfg = env.Value
			break
		}
	}
	if rawCfg == "" {
		t.Fatalf("missing %s env var", worker.EnvVerifyConfig)
	}
	var cfg worker.Config
	if err := json.Unmarshal([]byte(rawCfg), &cfg); err != nil {
		t.Fatalf("unmarshal verify config: %v", err)
	}
	return cfg
}

func TestBuildVerifyJob_V021VerifyConfig(t *testing.T) {
	policy, run := basePolicyAndRun()
	policy.Spec.Verify = v1alpha1.VerifySpec{
		StatementTimeout: &metav1.Duration{Duration: 45 * time.Second},
		Amcheck: v1alpha1.AmcheckSpec{
			Mode:             v1alpha1.AmcheckModeHeapAllIndexed,
			Jobs:             3,
			ExcludeDatabases: []string{testPostgresDB},
			IncludeSchemas:   []string{"public"},
			ExcludeSchemas:   []string{"archive"},
			IncludeTables:    []string{"public.orders*"},
			ExcludeTables:    []string{"public.orders_tmp"},
		},
		SchemaCheck: &v1alpha1.SchemaCheckSpec{
			Enabled:          true,
			ExcludeDatabases: []string{testPostgresDB},
		},
		HealthChecks: &v1alpha1.HealthChecksSpec{
			InvalidIndexes:   true,
			DataChecksums:    true,
			ExcludeDatabases: []string{testPostgresDB},
			ExpectedExtensions: []v1alpha1.ExpectedExtensionSpec{
				{Database: testOrdersDB, Names: []string{"pg_trgm", "uuid-ossp"}},
			},
		},
		Assertions: []v1alpha1.SQLAssertion{
			{
				Name:             "orders-exists",
				Database:         testOrdersDB,
				Query:            "SELECT EXISTS (SELECT 1 FROM public.orders)",
				StatementTimeout: &metav1.Duration{Duration: 90 * time.Second},
			},
		},
	}

	job, err := BuildVerifyJob(policy, run, "mint-c1", "mint-c1-verify", "ghcr.io/dusyachkin/cnpg-mint-worker:v0.2.1")
	if err != nil {
		t.Fatalf("BuildVerifyJob: %v", err)
	}

	cfg := decodeVerifyJobConfig(t, job)
	assertV021VerifyConfig(t, cfg)

	// Disabled SchemaCheck and empty HealthChecks must be omitted from JSON.
	policy.Spec.Verify.SchemaCheck = &v1alpha1.SchemaCheckSpec{Enabled: false}
	policy.Spec.Verify.HealthChecks = &v1alpha1.HealthChecksSpec{}
	jobDisabled, err := BuildVerifyJob(policy, run, "mint-c1", "mint-c1-verify", "ghcr.io/dusyachkin/cnpg-mint-worker:v0.2.1")
	if err != nil {
		t.Fatalf("BuildVerifyJob (disabled): %v", err)
	}
	cfgDisabled := decodeVerifyJobConfig(t, jobDisabled)
	if cfgDisabled.SchemaCheck != nil || cfgDisabled.HealthChecks != nil {
		t.Errorf("expected disabled SchemaCheck/HealthChecks to be omitted, got schema=%+v health=%+v",
			cfgDisabled.SchemaCheck, cfgDisabled.HealthChecks)
	}
}

func assertV021VerifyConfig(t *testing.T, cfg worker.Config) {
	t.Helper()

	if cfg.StatementTimeout != "45s" {
		t.Errorf("StatementTimeout = %q, want 45s", cfg.StatementTimeout)
	}
	if !reflect.DeepEqual(cfg.Amcheck.IncludeSchemas, []string{"public"}) ||
		!reflect.DeepEqual(cfg.Amcheck.ExcludeSchemas, []string{"archive"}) ||
		!reflect.DeepEqual(cfg.Amcheck.IncludeTables, []string{"public.orders*"}) ||
		!reflect.DeepEqual(cfg.Amcheck.ExcludeTables, []string{"public.orders_tmp"}) {
		t.Errorf("Amcheck filters mismatch: %+v", cfg.Amcheck)
	}
	if cfg.SchemaCheck == nil || !cfg.SchemaCheck.Enabled || !reflect.DeepEqual(cfg.SchemaCheck.ExcludeDatabases, []string{testPostgresDB}) {
		t.Errorf("SchemaCheck mismatch: %+v", cfg.SchemaCheck)
	}
	if cfg.HealthChecks == nil || !cfg.HealthChecks.InvalidIndexes || !cfg.HealthChecks.DataChecksums || len(cfg.HealthChecks.ExpectedExtensions) != 1 {
		t.Errorf("HealthChecks mismatch: %+v", cfg.HealthChecks)
	}
	if len(cfg.Assertions) != 1 || cfg.Assertions[0].StatementTimeout == nil || cfg.Assertions[0].StatementTimeout.Duration != 90*time.Second {
		t.Errorf("Assertion StatementTimeout mismatch: %+v", cfg.Assertions)
	}
}
