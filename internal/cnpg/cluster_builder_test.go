package cnpg

import (
	"reflect"
	"testing"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const (
	testWALLevelLogical = "logical"
	testExtLibPath      = "/lib"
	testBackupBucket    = "pg-backups-ro"
	testPullSecretName  = "acr-pull"
	testTolerationKey   = "dr-pool"
	testTolerationValue = "true"
)

func basePolicyAndRun() (*v1alpha1.RecoveryPolicy, *v1alpha1.RecoveryRun) {
	policy := &v1alpha1.RecoveryPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "prod-orders",
			Namespace: "dr-quarantine",
		},
		Spec: v1alpha1.RecoveryPolicySpec{
			Schedule: "0 3 * * *",
			Source: v1alpha1.SourceSpec{
				BarmanObjectStore: &v1alpha1.BarmanObjectStoreSource{
					ObjectStoreName: "prod-orders-ro",
					ServerName:      "orders-pg",
				},
			},
			Recovery: v1alpha1.RecoverySpec{
				ImageName:        "ghcr.io/cloudnative-pg/postgresql:18.1",
				StorageSize:      resource.MustParse("50Gi"),
				StorageClassName: new("fast-nvme"),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("2"),
						corev1.ResourceMemory: resource.MustParse("4Gi"),
					},
				},
				NodeSelector: map[string]string{
					"workload": "dr-drill",
				},
				SharedPreloadLibraries: []string{"pg_stat_statements", "pgaudit"},
				PostgreSQLParameters: map[string]string{
					"wal_level":       testWALLevelLogical,
					"max_wal_senders": "16",
					"shared_buffers":  "1GB",
				},
				Extensions: []v1alpha1.ExtensionSpec{
					{
						Name:                 "postgis",
						Image:                "ghcr.io/example/postgis-ext:3.5",
						ExtensionControlPath: []string{"/share"},
						DynamicLibraryPath:   []string{testExtLibPath},
						LdLibraryPath:        []string{testExtLibPath, "/usr/lib"},
					},
				},
			},
		},
	}

	run := &v1alpha1.RecoveryRun{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "prod-orders-20261211-0300",
			Namespace: "dr-quarantine",
		},
		Spec: v1alpha1.RecoveryRunSpec{
			PolicyRef: corev1.LocalObjectReference{Name: policy.Name},
		},
	}

	return policy, run
}

func TestBuildQuarantineCluster_BarmanObjectStore(t *testing.T) {
	policy, run := basePolicyAndRun()

	cluster, err := BuildQuarantineCluster(policy, run, "mint-prod-orders-abc123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertClusterMetaAndStorage(t, cluster, policy, run, "mint-prod-orders-abc123")
	assertClusterPostgresConfig(t, cluster)
	assertClusterBootstrapAndBarmanSource(t, cluster)

	// Mutating policy maps after build must not affect cluster.
	policy.Spec.Recovery.PostgreSQLParameters["wal_level"] = "minimal"
	policy.Spec.Recovery.NodeSelector["workload"] = "mutated"
	if cluster.Spec.PostgresConfiguration.Parameters["wal_level"] != testWALLevelLogical {
		t.Errorf("cluster parameters were mutated via policy")
	}
	if cluster.Spec.Affinity.NodeSelector["workload"] != "dr-drill" {
		t.Errorf("cluster nodeSelector was mutated via policy")
	}
}

func assertClusterMetaAndStorage(
	t *testing.T,
	cluster *cnpgv1.Cluster,
	policy *v1alpha1.RecoveryPolicy,
	run *v1alpha1.RecoveryRun,
	wantName string,
) {
	t.Helper()

	if cluster.Name != wantName {
		t.Errorf("Name = %q, want %q", cluster.Name, wantName)
	}
	if cluster.Namespace != run.Namespace {
		t.Errorf("Namespace = %q, want %q", cluster.Namespace, run.Namespace)
	}
	wantLabels := map[string]string{
		"cnpg-mint.io/policy": policy.Name,
		"cnpg-mint.io/run":    run.Name,
	}
	if !reflect.DeepEqual(cluster.Labels, wantLabels) {
		t.Errorf("Labels = %v, want %v", cluster.Labels, wantLabels)
	}
	if cluster.Spec.Instances != 1 {
		t.Errorf("Instances = %d, want 1", cluster.Spec.Instances)
	}
	if cluster.Spec.ImageName != policy.Spec.Recovery.ImageName {
		t.Errorf("ImageName = %q, want %q", cluster.Spec.ImageName, policy.Spec.Recovery.ImageName)
	}
	if cluster.Spec.EnablePDB == nil || *cluster.Spec.EnablePDB != false {
		t.Errorf("EnablePDB = %v, want false", cluster.Spec.EnablePDB)
	}
	if cluster.Spec.EnableSuperuserAccess == nil || *cluster.Spec.EnableSuperuserAccess != true {
		t.Errorf("EnableSuperuserAccess = %v, want true", cluster.Spec.EnableSuperuserAccess)
	}
	if cluster.Spec.StorageConfiguration.Size != "50Gi" {
		t.Errorf("StorageConfiguration.Size = %q, want 50Gi", cluster.Spec.StorageConfiguration.Size)
	}
	if cluster.Spec.StorageConfiguration.StorageClass == nil || *cluster.Spec.StorageConfiguration.StorageClass != "fast-nvme" {
		t.Errorf("StorageConfiguration.StorageClass = %v, want fast-nvme", cluster.Spec.StorageConfiguration.StorageClass)
	}
	if cluster.Spec.WalStorage != nil {
		t.Errorf("WalStorage must be nil, got %+v", cluster.Spec.WalStorage)
	}
	if !reflect.DeepEqual(cluster.Spec.Resources, policy.Spec.Recovery.Resources) {
		t.Errorf("Resources = %+v, want %+v", cluster.Spec.Resources, policy.Spec.Recovery.Resources)
	}
	if !reflect.DeepEqual(cluster.Spec.Affinity.NodeSelector, policy.Spec.Recovery.NodeSelector) {
		t.Errorf("Affinity.NodeSelector = %v, want %v", cluster.Spec.Affinity.NodeSelector, policy.Spec.Recovery.NodeSelector)
	}
}

func assertClusterPostgresConfig(t *testing.T, cluster *cnpgv1.Cluster) {
	t.Helper()

	if cluster.Spec.PostgresConfiguration.Parameters["wal_level"] != testWALLevelLogical {
		t.Errorf("wal_level = %q, want %s", cluster.Spec.PostgresConfiguration.Parameters["wal_level"], testWALLevelLogical)
	}
	if cluster.Spec.PostgresConfiguration.Parameters["max_wal_senders"] != "16" {
		t.Errorf("max_wal_senders = %q, want 16", cluster.Spec.PostgresConfiguration.Parameters["max_wal_senders"])
	}
	if !reflect.DeepEqual(cluster.Spec.PostgresConfiguration.AdditionalLibraries, []string{"pg_stat_statements", "pgaudit"}) {
		t.Errorf("AdditionalLibraries = %v, want [pg_stat_statements pgaudit]", cluster.Spec.PostgresConfiguration.AdditionalLibraries)
	}
	if len(cluster.Spec.PostgresConfiguration.Extensions) != 1 {
		t.Fatalf("len(Extensions) = %d, want 1", len(cluster.Spec.PostgresConfiguration.Extensions))
	}
	ext := cluster.Spec.PostgresConfiguration.Extensions[0]
	if ext.Name != "postgis" || ext.ImageVolumeSource.Reference != "ghcr.io/example/postgis-ext:3.5" {
		t.Errorf("Extension = %+v, unexpected name/image", ext)
	}
	if !reflect.DeepEqual(ext.ExtensionControlPath, []string{"/share"}) ||
		!reflect.DeepEqual(ext.DynamicLibraryPath, []string{testExtLibPath}) ||
		!reflect.DeepEqual(ext.LdLibraryPath, []string{testExtLibPath, "/usr/lib"}) {
		t.Errorf("Extension paths = %+v, unexpected", ext)
	}
}

func assertClusterBootstrapAndBarmanSource(t *testing.T, cluster *cnpgv1.Cluster) {
	t.Helper()

	if cluster.Spec.Bootstrap == nil || cluster.Spec.Bootstrap.Recovery == nil {
		t.Fatalf("Bootstrap.Recovery must be set")
	}
	if cluster.Spec.Bootstrap.Recovery.Source != "origin" {
		t.Errorf("Bootstrap.Recovery.Source = %q, want origin", cluster.Spec.Bootstrap.Recovery.Source)
	}
	if cluster.Spec.Bootstrap.Recovery.RecoveryTarget != nil {
		t.Errorf("Bootstrap.Recovery.RecoveryTarget = %+v, want nil", cluster.Spec.Bootstrap.Recovery.RecoveryTarget)
	}
	if len(cluster.Spec.ExternalClusters) != 1 {
		t.Fatalf("len(ExternalClusters) = %d, want 1", len(cluster.Spec.ExternalClusters))
	}
	ec := cluster.Spec.ExternalClusters[0]
	if ec.Name != "origin" {
		t.Errorf("ExternalCluster.Name = %q, want origin", ec.Name)
	}
	if ec.PluginConfiguration == nil {
		t.Fatalf("ExternalCluster.PluginConfiguration must not be nil")
	}
	if ec.PluginConfiguration.Name != BarmanCloudPluginName {
		t.Errorf("Plugin.Name = %q, want %q", ec.PluginConfiguration.Name, BarmanCloudPluginName)
	}
	if ec.PluginConfiguration.IsWALArchiver != nil {
		t.Errorf("ExternalCluster Plugin.IsWALArchiver must be nil, got %v", *ec.PluginConfiguration.IsWALArchiver)
	}
	wantParams := map[string]string{
		"barmanObjectName": "prod-orders-ro",
		"serverName":       "orders-pg",
	}
	if !reflect.DeepEqual(ec.PluginConfiguration.Parameters, wantParams) {
		t.Errorf("Plugin.Parameters = %v, want %v", ec.PluginConfiguration.Parameters, wantParams)
	}
	if len(cluster.Spec.Plugins) != 0 {
		t.Errorf("Cluster.Spec.Plugins must be empty, got %+v", cluster.Spec.Plugins)
	}
	if cluster.Spec.Backup != nil {
		t.Errorf("Cluster.Spec.Backup must be nil, got %+v", cluster.Spec.Backup)
	}
}

func TestBuildQuarantineCluster_PluginSourceAndRecoveryTarget(t *testing.T) {
	policy, run := basePolicyAndRun()
	policy.Spec.Source = v1alpha1.SourceSpec{
		Plugin: &v1alpha1.CNPGPluginSource{
			Name: "custom-backup.example.io",
			Parameters: map[string]string{
				"bucket": testBackupBucket,
				"prefix": "prod",
			},
		},
		RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
			BackupID:   "20261211T010000",
			TargetTime: "2026-12-11T02:30:00Z",
			TargetLSN:  "0/16B3748",
			TargetName: "before-migration",
			TargetXID:  "42000",
			TargetTLI:  "latest",
			Exclusive:  new(true),
		},
	}

	cluster, err := BuildQuarantineCluster(policy, run, "mint-custom-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(cluster.Spec.ExternalClusters) != 1 {
		t.Fatalf("len(ExternalClusters) = %d, want 1", len(cluster.Spec.ExternalClusters))
	}
	plugin := cluster.Spec.ExternalClusters[0].PluginConfiguration
	if plugin == nil {
		t.Fatalf("PluginConfiguration must not be nil")
	}
	if plugin.Name != "custom-backup.example.io" {
		t.Errorf("Plugin.Name = %q, want custom-backup.example.io", plugin.Name)
	}
	if plugin.IsWALArchiver != nil {
		t.Errorf("Plugin.IsWALArchiver must be nil, got %v", *plugin.IsWALArchiver)
	}
	if !reflect.DeepEqual(plugin.Parameters, map[string]string{"bucket": testBackupBucket, "prefix": "prod"}) {
		t.Errorf("Plugin.Parameters = %v", plugin.Parameters)
	}

	// Ensure Parameters map was copied.
	policy.Spec.Source.Plugin.Parameters["bucket"] = "mutated"
	if plugin.Parameters["bucket"] != testBackupBucket {
		t.Errorf("Plugin.Parameters was not deep-copied")
	}

	rt := cluster.Spec.Bootstrap.Recovery.RecoveryTarget
	if rt == nil {
		t.Fatalf("RecoveryTarget must not be nil")
	}
	if rt.BackupID != "20261211T010000" ||
		rt.TargetTime != "2026-12-11T02:30:00Z" ||
		rt.TargetLSN != "0/16B3748" ||
		rt.TargetName != "before-migration" ||
		rt.TargetXID != "42000" ||
		rt.TargetTLI != "latest" ||
		rt.Exclusive == nil || !*rt.Exclusive {
		t.Errorf("RecoveryTarget mismatch: %+v", rt)
	}

	if len(cluster.Spec.Plugins) != 0 {
		t.Errorf("Cluster.Spec.Plugins must be empty")
	}
}

func TestBuildQuarantineCluster_Errors(t *testing.T) {
	policy, run := basePolicyAndRun()

	t.Run("nil policy", func(t *testing.T) {
		if _, err := BuildQuarantineCluster(nil, run, "c1"); err == nil {
			t.Fatal("expected error for nil policy")
		}
	})

	t.Run("nil run", func(t *testing.T) {
		if _, err := BuildQuarantineCluster(policy, nil, "c1"); err == nil {
			t.Fatal("expected error for nil run")
		}
	})

	t.Run("empty clusterName", func(t *testing.T) {
		if _, err := BuildQuarantineCluster(policy, run, ""); err == nil {
			t.Fatal("expected error for empty clusterName")
		}
	})

	t.Run("no source configured", func(t *testing.T) {
		p := policy.DeepCopy()
		p.Spec.Source = v1alpha1.SourceSpec{}
		if _, err := BuildQuarantineCluster(p, run, "c1"); err == nil {
			t.Fatal("expected error when both BarmanObjectStore and Plugin are nil")
		}
	})

	t.Run("both sources configured", func(t *testing.T) {
		p := policy.DeepCopy()
		p.Spec.Source.Plugin = &v1alpha1.CNPGPluginSource{Name: "other"}
		if _, err := BuildQuarantineCluster(p, run, "c1"); err == nil {
			t.Fatal("expected error when both BarmanObjectStore and Plugin are set")
		}
	})
}

func TestBuildQuarantineCluster_ImagePullSecretsAndTolerations(t *testing.T) {
	tests := []struct {
		name             string
		imagePullSecrets []corev1.LocalObjectReference
		tolerations      []corev1.Toleration
		mutateAfterBuild bool
		wantPullSecrets  []cnpgv1.LocalObjectReference
		wantTolerations  []corev1.Toleration
	}{
		{
			name: "sets imagePullSecrets and tolerations",
			imagePullSecrets: []corev1.LocalObjectReference{
				{Name: testPullSecretName},
				{Name: "ghcr-pull"},
			},
			tolerations: []corev1.Toleration{
				{
					Key:      testTolerationKey,
					Operator: corev1.TolerationOpEqual,
					Value:    testTolerationValue,
					Effect:   corev1.TaintEffectNoSchedule,
				},
			},
			wantPullSecrets: []cnpgv1.LocalObjectReference{
				{Name: testPullSecretName},
				{Name: "ghcr-pull"},
			},
			wantTolerations: []corev1.Toleration{
				{
					Key:      testTolerationKey,
					Operator: corev1.TolerationOpEqual,
					Value:    testTolerationValue,
					Effect:   corev1.TaintEffectNoSchedule,
				},
			},
		},
		{
			name: "deep copies imagePullSecrets and tolerations",
			imagePullSecrets: []corev1.LocalObjectReference{
				{Name: testPullSecretName},
			},
			tolerations: []corev1.Toleration{
				{
					Key:               testTolerationKey,
					Operator:          corev1.TolerationOpEqual,
					Value:             testTolerationValue,
					Effect:            corev1.TaintEffectNoSchedule,
					TolerationSeconds: new(int64(60)),
				},
			},
			mutateAfterBuild: true,
			wantPullSecrets: []cnpgv1.LocalObjectReference{
				{Name: testPullSecretName},
			},
			wantTolerations: []corev1.Toleration{
				{
					Key:               testTolerationKey,
					Operator:          corev1.TolerationOpEqual,
					Value:             testTolerationValue,
					Effect:            corev1.TaintEffectNoSchedule,
					TolerationSeconds: new(int64(60)),
				},
			},
		},
		{
			name:             "nil imagePullSecrets and tolerations remain nil",
			imagePullSecrets: nil,
			tolerations:      nil,
			wantPullSecrets:  nil,
			wantTolerations:  nil,
		},
		{
			name:             "empty imagePullSecrets and tolerations remain nil",
			imagePullSecrets: []corev1.LocalObjectReference{},
			tolerations:      []corev1.Toleration{},
			wantPullSecrets:  nil,
			wantTolerations:  nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Recovery.ImagePullSecrets = tc.imagePullSecrets
			policy.Spec.Recovery.Tolerations = tc.tolerations

			cluster, err := BuildQuarantineCluster(policy, run, "mint-pull-toleration")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.mutateAfterBuild {
				policy.Spec.Recovery.ImagePullSecrets[0].Name = "mutated-secret"
				policy.Spec.Recovery.Tolerations[0].Key = "mutated-key"
				if policy.Spec.Recovery.Tolerations[0].TolerationSeconds != nil {
					*policy.Spec.Recovery.Tolerations[0].TolerationSeconds = 999
				}
			}

			if !reflect.DeepEqual(cluster.Spec.ImagePullSecrets, tc.wantPullSecrets) {
				t.Errorf("ImagePullSecrets = %#v, want %#v", cluster.Spec.ImagePullSecrets, tc.wantPullSecrets)
			}
			if !reflect.DeepEqual(cluster.Spec.Affinity.Tolerations, tc.wantTolerations) {
				t.Errorf("Affinity.Tolerations = %#v, want %#v", cluster.Spec.Affinity.Tolerations, tc.wantTolerations)
			}
		})
	}
}

func TestBuildQuarantineCluster_EnableSuperuserAccess(t *testing.T) {
	cases := []struct {
		name       string
		enabled    *bool
		skipVerify bool
		want       bool
	}{
		{name: "nil defaults to true", enabled: nil, skipVerify: false, want: true},
		{name: "explicit true", enabled: new(true), skipVerify: false, want: true},
		{name: "explicit false", enabled: new(false), skipVerify: false, want: false},
		{name: "skipVerify overrides nil verify.enabled", enabled: nil, skipVerify: true, want: false},
		{name: "skipVerify overrides explicit true verify.enabled", enabled: new(true), skipVerify: true, want: false},
		{name: "skipVerify with explicit false verify.enabled", enabled: new(false), skipVerify: true, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Verify.Enabled = tc.enabled
			run.Spec.SkipVerify = tc.skipVerify

			cluster, err := BuildQuarantineCluster(policy, run, "mint-superuser-test")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cluster.Spec.EnableSuperuserAccess == nil || *cluster.Spec.EnableSuperuserAccess != tc.want {
				t.Errorf("EnableSuperuserAccess = %v, want %v", cluster.Spec.EnableSuperuserAccess, tc.want)
			}
		})
	}
}

func TestBuildQuarantineCluster_RecoveryTargetOverride(t *testing.T) {
	const (
		policyBackupID   = "20261211T000000"
		policyTargetTime = "2026-12-11T02:00:00Z"
		runTargetTime    = "2026-12-11T01:15:00Z"
	)

	cases := []struct {
		name         string
		policyTarget *v1alpha1.RecoveryTargetSpec
		runTarget    *v1alpha1.RecoveryTargetSpec
		wantTarget   *cnpgv1.RecoveryTarget
	}{
		{
			name:         "both nil leaves recoveryTarget nil",
			policyTarget: nil,
			runTarget:    nil,
			wantTarget:   nil,
		},
		{
			name: "nil run recoveryTarget preserves policy recoveryTarget",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				BackupID:   policyBackupID,
				TargetTime: policyTargetTime,
				Exclusive:  new(true),
			},
			runTarget: nil,
			wantTarget: &cnpgv1.RecoveryTarget{
				BackupID:   policyBackupID,
				TargetTime: policyTargetTime,
				Exclusive:  new(true),
			},
		},
		{
			name:         "run recoveryTarget overrides nil policy recoveryTarget",
			policyTarget: nil,
			runTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTime: runTargetTime,
				TargetTLI:  "2",
			},
			wantTarget: &cnpgv1.RecoveryTarget{
				TargetTime: runTargetTime,
				TargetTLI:  "2",
			},
		},
		{
			name: "run recoveryTarget overrides non-nil policy recoveryTarget",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				BackupID:   policyBackupID,
				TargetTime: policyTargetTime,
				Exclusive:  new(true),
			},
			runTarget: &v1alpha1.RecoveryTargetSpec{
				TargetLSN: "0/2A00000",
				Exclusive: new(false),
			},
			wantTarget: &cnpgv1.RecoveryTarget{
				TargetLSN: "0/2A00000",
				Exclusive: new(false),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Source.RecoveryTarget = tc.policyTarget
			run.Spec.RecoveryTarget = tc.runTarget

			cluster, err := BuildQuarantineCluster(policy, run, "mint-target-override")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			got := cluster.Spec.Bootstrap.Recovery.RecoveryTarget
			if !reflect.DeepEqual(got, tc.wantTarget) {
				t.Errorf("RecoveryTarget = %+v, want %+v", got, tc.wantTarget)
			}
		})
	}
}
