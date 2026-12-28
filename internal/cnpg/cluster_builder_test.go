package cnpg

import (
	"reflect"
	"strings"
	"testing"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const (
	testWALLevelLogical    = "logical"
	testExtLibPath         = "/lib"
	testBackupBucket       = "pg-backups-ro"
	testPullSecretName     = "acr-pull"
	testTolerationKey      = "dr-pool"
	testTolerationValue    = "true"
	testObjectStoreName    = "prod-orders-ro"
	testServerName         = "orders-pg"
	testTimelineLatest     = "latest"
	testOverrideTargetTime = "2026-12-28T01:00:00Z"
	testDefaultSC          = "fast-nvme"
	testWalSC              = "ultra-wal-nvme"
	testArchiveSC          = "cold-ssd"
	testSnapData           = "orders-pgdata-20261228"
	testSnapWal            = "orders-pgwal-20261228"
	testSnapTbsLedger      = "orders-tbs-ledger-20261228"
	testSnapTbsArchive     = "orders-tbs-archive-20261228"
	testTbsLedger          = "ledger_tbs"
	testTbsArchive         = "archive_tbs"
	testCustomPluginName   = "custom-backup.example.io"
	testClusterBuildTarget = "mint-test-cluster"
	testErrUnresolvedSel   = "volumeSnapshots selector must be resolved into run.Status.VolumeSnapshots before building Cluster"
	testErrEmptyStorage    = "volumeSnapshots storage name must not be empty"
	testErrTargetNeedsWAL  = "recoveryTarget requires barmanObjectStore or plugin for WAL archive recovery"
	testErrPositiveOffset  = "targetTimeOffset must be a positive duration"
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
					ObjectStoreName: testObjectStoreName,
					ServerName:      testServerName,
				},
			},
			Recovery: v1alpha1.RecoverySpec{
				ImageName:        "ghcr.io/cloudnative-pg/postgresql:18.1",
				StorageSize:      resource.MustParse("50Gi"),
				StorageClassName: new(testDefaultSC),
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

func wantSnapshotRef(name string) corev1.TypedLocalObjectReference {
	return corev1.TypedLocalObjectReference{
		APIGroup: new(VolumeSnapshotAPIGroup),
		Kind:     VolumeSnapshotKind,
		Name:     name,
	}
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
	if cluster.Spec.StorageConfiguration.StorageClass == nil || *cluster.Spec.StorageConfiguration.StorageClass != testDefaultSC {
		t.Errorf("StorageConfiguration.StorageClass = %v, want %s", cluster.Spec.StorageConfiguration.StorageClass, testDefaultSC)
	}
	if cluster.Spec.WalStorage != nil {
		t.Errorf("WalStorage must be nil, got %+v", cluster.Spec.WalStorage)
	}
	if cluster.Spec.Tablespaces != nil {
		t.Errorf("Tablespaces must be nil, got %+v", cluster.Spec.Tablespaces)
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
	if cluster.Spec.Bootstrap.Recovery.Source != originExternalClusterName {
		t.Errorf("Bootstrap.Recovery.Source = %q, want %s", cluster.Spec.Bootstrap.Recovery.Source, originExternalClusterName)
	}
	if cluster.Spec.Bootstrap.Recovery.VolumeSnapshots != nil {
		t.Errorf("Bootstrap.Recovery.VolumeSnapshots = %+v, want nil", cluster.Spec.Bootstrap.Recovery.VolumeSnapshots)
	}
	if cluster.Spec.Bootstrap.Recovery.RecoveryTarget != nil {
		t.Errorf("Bootstrap.Recovery.RecoveryTarget = %+v, want nil", cluster.Spec.Bootstrap.Recovery.RecoveryTarget)
	}
	if len(cluster.Spec.ExternalClusters) != 1 {
		t.Fatalf("len(ExternalClusters) = %d, want 1", len(cluster.Spec.ExternalClusters))
	}
	ec := cluster.Spec.ExternalClusters[0]
	if ec.Name != originExternalClusterName {
		t.Errorf("ExternalCluster.Name = %q, want %s", ec.Name, originExternalClusterName)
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
		"barmanObjectName": testObjectStoreName,
		"serverName":       testServerName,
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
			Name: testCustomPluginName,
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
			TargetTLI:  testTimelineLatest,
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
	if plugin.Name != testCustomPluginName {
		t.Errorf("Plugin.Name = %q, want %s", plugin.Name, testCustomPluginName)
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
		rt.TargetTLI != testTimelineLatest ||
		rt.Exclusive == nil || !*rt.Exclusive {
		t.Errorf("RecoveryTarget mismatch: %+v", rt)
	}

	if len(cluster.Spec.Plugins) != 0 {
		t.Errorf("Cluster.Spec.Plugins must be empty")
	}
}

func TestBuildQuarantineCluster_PureVolumeSnapshots(t *testing.T) {
	tests := []struct {
		name               string
		policySnapshots    *v1alpha1.VolumeSnapshotsSource
		runSnapshots       *v1alpha1.VolumeSnapshotsSource
		resolvedSnapshots  *v1alpha1.ResolvedVolumeSnapshots
		walStorageSize     *resource.Quantity
		walStorageClass    *string
		tablespaces        []v1alpha1.TablespaceRecoverySpec
		wantDataSource     *cnpgv1.DataSource
		wantWalStorage     *cnpgv1.StorageConfiguration
		wantTablespaceCfgs []cnpgv1.TablespaceConfiguration
	}{
		{
			name: "storage only with static name",
			policySnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
			},
			wantDataSource: &cnpgv1.DataSource{
				Storage: wantSnapshotRef(testSnapData),
			},
		},
		{
			name: "storage and walStorage with static names",
			policySnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage:    v1alpha1.VolumeSnapshotRef{Name: testSnapData},
				WalStorage: &v1alpha1.VolumeSnapshotRef{Name: testSnapWal},
			},
			walStorageSize: new(resource.MustParse("10Gi")),
			wantDataSource: &cnpgv1.DataSource{
				Storage:    wantSnapshotRef(testSnapData),
				WalStorage: new(wantSnapshotRef(testSnapWal)),
			},
			wantWalStorage: &cnpgv1.StorageConfiguration{
				Size:         "10Gi",
				StorageClass: new(testDefaultSC),
			},
		},
		{
			name: "storage and tablespaceStorage with static names",
			policySnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
				TablespaceStorage: map[string]v1alpha1.VolumeSnapshotRef{
					testTbsLedger:  {Name: testSnapTbsLedger},
					testTbsArchive: {Name: testSnapTbsArchive},
				},
			},
			tablespaces: []v1alpha1.TablespaceRecoverySpec{
				{
					Name:        testTbsLedger,
					StorageSize: resource.MustParse("20Gi"),
				},
				{
					Name:             testTbsArchive,
					StorageSize:      resource.MustParse("100Gi"),
					StorageClassName: new(testArchiveSC),
				},
			},
			wantDataSource: &cnpgv1.DataSource{
				Storage: wantSnapshotRef(testSnapData),
				TablespaceStorage: map[string]corev1.TypedLocalObjectReference{
					testTbsLedger:  wantSnapshotRef(testSnapTbsLedger),
					testTbsArchive: wantSnapshotRef(testSnapTbsArchive),
				},
			},
			wantTablespaceCfgs: []cnpgv1.TablespaceConfiguration{
				{
					Name: testTbsLedger,
					Storage: cnpgv1.StorageConfiguration{
						Size:         "20Gi",
						StorageClass: new(testDefaultSC),
					},
				},
				{
					Name: testTbsArchive,
					Storage: cnpgv1.StorageConfiguration{
						Size:         "100Gi",
						StorageClass: new(testArchiveSC),
					},
				},
			},
		},
		{
			name: "resolved run.Status.VolumeSnapshots takes precedence over selector",
			policySnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"cnpg.io/pvcRole": "PG_DATA"},
					},
				},
				WalStorage: &v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"cnpg.io/pvcRole": "PG_WAL"},
					},
				},
				TablespaceStorage: map[string]v1alpha1.VolumeSnapshotRef{
					testTbsLedger: {
						Selector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"cnpg.io/tablespaceName": testTbsLedger},
						},
					},
				},
			},
			resolvedSnapshots: &v1alpha1.ResolvedVolumeSnapshots{
				Storage:    "resolved-pgdata-001",
				WalStorage: "resolved-pgwal-001",
				TablespaceStorage: map[string]string{
					testTbsLedger: "resolved-tbs-ledger-001",
				},
			},
			walStorageSize:  new(resource.MustParse("16Gi")),
			walStorageClass: new(testWalSC),
			tablespaces: []v1alpha1.TablespaceRecoverySpec{
				{
					Name:        testTbsLedger,
					StorageSize: resource.MustParse("30Gi"),
				},
			},
			wantDataSource: &cnpgv1.DataSource{
				Storage:    wantSnapshotRef("resolved-pgdata-001"),
				WalStorage: new(wantSnapshotRef("resolved-pgwal-001")),
				TablespaceStorage: map[string]corev1.TypedLocalObjectReference{
					testTbsLedger: wantSnapshotRef("resolved-tbs-ledger-001"),
				},
			},
			wantWalStorage: &cnpgv1.StorageConfiguration{
				Size:         "16Gi",
				StorageClass: new(testWalSC),
			},
			wantTablespaceCfgs: []cnpgv1.TablespaceConfiguration{
				{
					Name: testTbsLedger,
					Storage: cnpgv1.StorageConfiguration{
						Size:         "30Gi",
						StorageClass: new(testDefaultSC),
					},
				},
			},
		},
		{
			name: "run.Spec.VolumeSnapshots overrides policy volumeSnapshots",
			policySnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"cnpg.io/cluster": "prod-orders"},
					},
				},
			},
			runSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{Name: "forensic-snap-override"},
			},
			wantDataSource: &cnpgv1.DataSource{
				Storage: wantSnapshotRef("forensic-snap-override"),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Source = v1alpha1.SourceSpec{
				VolumeSnapshots: tc.policySnapshots,
			}
			policy.Spec.Recovery.WalStorageSize = tc.walStorageSize
			policy.Spec.Recovery.WalStorageClassName = tc.walStorageClass
			policy.Spec.Recovery.Tablespaces = tc.tablespaces
			run.Spec.VolumeSnapshots = tc.runSnapshots
			run.Status.VolumeSnapshots = tc.resolvedSnapshots

			cluster, err := BuildQuarantineCluster(policy, run, testClusterBuildTarget)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			rec := cluster.Spec.Bootstrap.Recovery
			if rec == nil {
				t.Fatalf("Bootstrap.Recovery must not be nil")
			}
			if rec.Source != "" {
				t.Errorf("Bootstrap.Recovery.Source = %q, want empty string for pure CSI snapshot", rec.Source)
			}
			if rec.RecoveryTarget != nil {
				t.Errorf("Bootstrap.Recovery.RecoveryTarget = %+v, want nil", rec.RecoveryTarget)
			}
			if !reflect.DeepEqual(rec.VolumeSnapshots, tc.wantDataSource) {
				t.Errorf("VolumeSnapshots = %#v, want %#v", rec.VolumeSnapshots, tc.wantDataSource)
			}
			if cluster.Spec.ExternalClusters != nil {
				t.Errorf("ExternalClusters = %#v, want nil", cluster.Spec.ExternalClusters)
			}
			if len(cluster.Spec.Plugins) != 0 {
				t.Errorf("Cluster.Spec.Plugins = %#v, want empty", cluster.Spec.Plugins)
			}
			if !reflect.DeepEqual(cluster.Spec.WalStorage, tc.wantWalStorage) {
				t.Errorf("WalStorage = %#v, want %#v", cluster.Spec.WalStorage, tc.wantWalStorage)
			}
			if !reflect.DeepEqual(cluster.Spec.Tablespaces, tc.wantTablespaceCfgs) {
				t.Errorf("Tablespaces = %#v, want %#v", cluster.Spec.Tablespaces, tc.wantTablespaceCfgs)
			}
		})
	}
}

func TestBuildQuarantineCluster_HybridVolumeSnapshotsAndArchive(t *testing.T) {
	startedAt := metav1.NewTime(time.Date(2026, 12, 28, 6, 0, 0, 0, time.UTC))

	tests := []struct {
		name               string
		source             v1alpha1.SourceSpec
		runSnapshots       *v1alpha1.VolumeSnapshotsSource
		walStorageSize     *resource.Quantity
		wantPluginName     string
		wantDataSource     *cnpgv1.DataSource
		wantWalStorage     *cnpgv1.StorageConfiguration
		wantRecoveryTarget *cnpgv1.RecoveryTarget
	}{
		{
			name: "hybrid online PG_DATA-only snapshot + barmanObjectStore with empty WalStorage PVC",
			source: v1alpha1.SourceSpec{
				BarmanObjectStore: &v1alpha1.BarmanObjectStoreSource{
					ObjectStoreName: testObjectStoreName,
					ServerName:      testServerName,
				},
				VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
					Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
				},
				RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 2 * time.Hour},
				},
			},
			walStorageSize: new(resource.MustParse("8Gi")),
			wantPluginName: BarmanCloudPluginName,
			wantDataSource: &cnpgv1.DataSource{
				Storage: wantSnapshotRef(testSnapData),
			},
			wantWalStorage: &cnpgv1.StorageConfiguration{
				Size:         "8Gi",
				StorageClass: new(testDefaultSC),
			},
			wantRecoveryTarget: &cnpgv1.RecoveryTarget{
				TargetTime: "2026-12-28T04:00:00Z",
			},
		},
		{
			name: "hybrid snapshot + CNPG-I plugin source",
			source: v1alpha1.SourceSpec{
				Plugin: &v1alpha1.CNPGPluginSource{
					Name: "pgbackrest.cnpg.opera.com",
					Parameters: map[string]string{
						"pgbackrestObjectName": "orders-stanza-ro",
					},
				},
				VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
					Storage:    v1alpha1.VolumeSnapshotRef{Name: testSnapData},
					WalStorage: &v1alpha1.VolumeSnapshotRef{Name: testSnapWal},
				},
			},
			walStorageSize: new(resource.MustParse("12Gi")),
			wantPluginName: "pgbackrest.cnpg.opera.com",
			wantDataSource: &cnpgv1.DataSource{
				Storage:    wantSnapshotRef(testSnapData),
				WalStorage: new(wantSnapshotRef(testSnapWal)),
			},
			wantWalStorage: &cnpgv1.StorageConfiguration{
				Size:         "12Gi",
				StorageClass: new(testDefaultSC),
			},
		},
		{
			name: "RecoveryRun.spec.volumeSnapshots adds snapshot bootstrap onto archive-only policy",
			source: v1alpha1.SourceSpec{
				BarmanObjectStore: &v1alpha1.BarmanObjectStoreSource{
					ObjectStoreName: testObjectStoreName,
					ServerName:      testServerName,
				},
			},
			runSnapshots: &v1alpha1.VolumeSnapshotsSource{
				Storage: v1alpha1.VolumeSnapshotRef{Name: "adhoc-hot-snap-01"},
			},
			wantPluginName: BarmanCloudPluginName,
			wantDataSource: &cnpgv1.DataSource{
				Storage: wantSnapshotRef("adhoc-hot-snap-01"),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Source = tc.source
			policy.Spec.Recovery.WalStorageSize = tc.walStorageSize
			run.Spec.VolumeSnapshots = tc.runSnapshots
			run.Status.RecoveryStartedAt = &startedAt

			cluster, err := BuildQuarantineCluster(policy, run, testClusterBuildTarget)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			rec := cluster.Spec.Bootstrap.Recovery
			if rec == nil {
				t.Fatalf("Bootstrap.Recovery must not be nil")
			}
			if rec.Source != originExternalClusterName {
				t.Errorf("Bootstrap.Recovery.Source = %q, want %s", rec.Source, originExternalClusterName)
			}
			if !reflect.DeepEqual(rec.VolumeSnapshots, tc.wantDataSource) {
				t.Errorf("VolumeSnapshots = %#v, want %#v", rec.VolumeSnapshots, tc.wantDataSource)
			}
			if !reflect.DeepEqual(rec.RecoveryTarget, tc.wantRecoveryTarget) {
				t.Errorf("RecoveryTarget = %#v, want %#v", rec.RecoveryTarget, tc.wantRecoveryTarget)
			}
			if len(cluster.Spec.ExternalClusters) != 1 {
				t.Fatalf("len(ExternalClusters) = %d, want 1", len(cluster.Spec.ExternalClusters))
			}
			ec := cluster.Spec.ExternalClusters[0]
			if ec.Name != originExternalClusterName || ec.PluginConfiguration == nil {
				t.Fatalf("ExternalCluster = %#v, unexpected", ec)
			}
			if ec.PluginConfiguration.Name != tc.wantPluginName {
				t.Errorf("Plugin.Name = %q, want %q", ec.PluginConfiguration.Name, tc.wantPluginName)
			}
			if ec.PluginConfiguration.IsWALArchiver != nil {
				t.Errorf("Plugin.IsWALArchiver must be nil, got %v", *ec.PluginConfiguration.IsWALArchiver)
			}
			if len(cluster.Spec.Plugins) != 0 {
				t.Errorf("Cluster.Spec.Plugins must be empty")
			}
			if !reflect.DeepEqual(cluster.Spec.WalStorage, tc.wantWalStorage) {
				t.Errorf("WalStorage = %#v, want %#v", cluster.Spec.WalStorage, tc.wantWalStorage)
			}
		})
	}
}

func TestBuildQuarantineCluster_WalAndTablespaceStorageClasses(t *testing.T) {
	tests := []struct {
		name             string
		baseStorageClass *string
		walStorageClass  *string
		tbsStorageClass1 *string
		tbsStorageClass2 *string
		wantWalSC        *string
		wantTbsSC1       *string
		wantTbsSC2       *string
		mutateAfterBuild bool
	}{
		{
			name:             "inherits base storageClassName when specific storageClassNames are nil",
			baseStorageClass: new(testDefaultSC),
			walStorageClass:  nil,
			tbsStorageClass1: nil,
			tbsStorageClass2: nil,
			wantWalSC:        new(testDefaultSC),
			wantTbsSC1:       new(testDefaultSC),
			wantTbsSC2:       new(testDefaultSC),
			mutateAfterBuild: true,
		},
		{
			name:             "explicit storageClassNames override base storageClassName and preserve order",
			baseStorageClass: new(testDefaultSC),
			walStorageClass:  new(testWalSC),
			tbsStorageClass1: new(testArchiveSC),
			tbsStorageClass2: nil,
			wantWalSC:        new(testWalSC),
			wantTbsSC1:       new(testArchiveSC),
			wantTbsSC2:       new(testDefaultSC),
			mutateAfterBuild: true,
		},
		{
			name:             "nil base storageClassName leaves unset classes nil",
			baseStorageClass: nil,
			walStorageClass:  nil,
			tbsStorageClass1: new(testArchiveSC),
			tbsStorageClass2: nil,
			wantWalSC:        nil,
			wantTbsSC1:       new(testArchiveSC),
			wantTbsSC2:       nil,
			mutateAfterBuild: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Recovery.StorageClassName = tc.baseStorageClass
			policy.Spec.Recovery.WalStorageSize = new(resource.MustParse("10Gi"))
			policy.Spec.Recovery.WalStorageClassName = tc.walStorageClass
			policy.Spec.Recovery.Tablespaces = []v1alpha1.TablespaceRecoverySpec{
				{
					Name:             testTbsArchive,
					StorageSize:      resource.MustParse("80Gi"),
					StorageClassName: tc.tbsStorageClass1,
				},
				{
					Name:             testTbsLedger,
					StorageSize:      resource.MustParse("25Gi"),
					StorageClassName: tc.tbsStorageClass2,
				},
			}

			cluster, err := BuildQuarantineCluster(policy, run, testClusterBuildTarget)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.mutateAfterBuild {
				if policy.Spec.Recovery.StorageClassName != nil {
					*policy.Spec.Recovery.StorageClassName = "mutated-base"
				}
				if policy.Spec.Recovery.WalStorageClassName != nil {
					*policy.Spec.Recovery.WalStorageClassName = "mutated-wal"
				}
				if policy.Spec.Recovery.Tablespaces[0].StorageClassName != nil {
					*policy.Spec.Recovery.Tablespaces[0].StorageClassName = "mutated-tbs1"
				}
			}

			if cluster.Spec.WalStorage == nil {
				t.Fatalf("WalStorage must not be nil")
			}
			if !reflect.DeepEqual(cluster.Spec.WalStorage.StorageClass, tc.wantWalSC) {
				t.Errorf("WalStorage.StorageClass = %v, want %v", cluster.Spec.WalStorage.StorageClass, tc.wantWalSC)
			}
			if len(cluster.Spec.Tablespaces) != 2 {
				t.Fatalf("len(Tablespaces) = %d, want 2", len(cluster.Spec.Tablespaces))
			}
			if cluster.Spec.Tablespaces[0].Name != testTbsArchive || cluster.Spec.Tablespaces[1].Name != testTbsLedger {
				t.Errorf("Tablespaces order = [%s, %s], want [%s, %s]",
					cluster.Spec.Tablespaces[0].Name, cluster.Spec.Tablespaces[1].Name, testTbsArchive, testTbsLedger)
			}
			if !reflect.DeepEqual(cluster.Spec.Tablespaces[0].Storage.StorageClass, tc.wantTbsSC1) {
				t.Errorf("Tablespaces[0].StorageClass = %v, want %v",
					cluster.Spec.Tablespaces[0].Storage.StorageClass, tc.wantTbsSC1)
			}
			if !reflect.DeepEqual(cluster.Spec.Tablespaces[1].Storage.StorageClass, tc.wantTbsSC2) {
				t.Errorf("Tablespaces[1].StorageClass = %v, want %v",
					cluster.Spec.Tablespaces[1].Storage.StorageClass, tc.wantTbsSC2)
			}
		})
	}
}

func TestBuildQuarantineCluster_TargetTimeOffset(t *testing.T) {
	locPlus3 := time.FixedZone("UTC+3", 3*3600)
	effectiveTime := metav1.NewTime(time.Date(2026, 12, 27, 5, 0, 0, 0, locPlus3)) // 2026-12-27T02:00:00Z
	startedAt := metav1.NewTime(time.Date(2026, 12, 28, 6, 30, 0, 0, locPlus3))    // 2026-12-28T03:30:00Z

	tests := []struct {
		name                string
		policyTarget        *v1alpha1.RecoveryTargetSpec
		runTarget           *v1alpha1.RecoveryTargetSpec
		effectiveTargetTime *metav1.Time
		recoveryStartedAt   *metav1.Time
		wantTarget          *cnpgv1.RecoveryTarget
	}{
		{
			name: "resolves from run.Status.EffectiveTargetTime first",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: 25 * time.Hour},
			},
			effectiveTargetTime: &effectiveTime,
			recoveryStartedAt:   &startedAt,
			wantTarget: &cnpgv1.RecoveryTarget{
				TargetTime: "2026-12-27T02:00:00Z",
			},
		},
		{
			name: "falls back to run.Status.RecoveryStartedAt minus offset",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				BackupID:         "20261226T010000",
				TargetTimeOffset: &metav1.Duration{Duration: 6 * time.Hour},
				TargetTLI:        testTimelineLatest,
				Exclusive:        new(true),
			},
			recoveryStartedAt: &startedAt,
			wantTarget: &cnpgv1.RecoveryTarget{
				BackupID:   "20261226T010000",
				TargetTime: "2026-12-27T21:30:00Z",
				TargetTLI:  testTimelineLatest,
				Exclusive:  new(true),
			},
		},
		{
			name: "run.Spec.RecoveryTarget with targetTimeOffset overrides policy static targetTime",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTime: "2026-12-25T00:00:00Z",
			},
			runTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: 90 * time.Minute},
			},
			recoveryStartedAt: &startedAt,
			wantTarget: &cnpgv1.RecoveryTarget{
				TargetTime: "2026-12-28T02:00:00Z",
			},
		},
		{
			name: "truncates sub-second targetTimeOffset to second precision consistently",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: 6*time.Hour + 500*time.Millisecond},
			},
			recoveryStartedAt: &startedAt,
			wantTarget: &cnpgv1.RecoveryTarget{
				TargetTime: "2026-12-27T21:29:59Z",
			},
		},
		{
			name: "run.Spec.RecoveryTarget with static targetTime overrides policy targetTimeOffset without anchor",
			policyTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTimeOffset: &metav1.Duration{Duration: 24 * time.Hour},
			},
			runTarget: &v1alpha1.RecoveryTargetSpec{
				TargetTime: testOverrideTargetTime,
			},
			wantTarget: &cnpgv1.RecoveryTarget{
				TargetTime: testOverrideTargetTime,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			policy, run := basePolicyAndRun()
			policy.Spec.Source.RecoveryTarget = tc.policyTarget
			run.Spec.RecoveryTarget = tc.runTarget
			run.Status.EffectiveTargetTime = tc.effectiveTargetTime
			run.Status.RecoveryStartedAt = tc.recoveryStartedAt

			cluster, err := BuildQuarantineCluster(policy, run, testClusterBuildTarget)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			got := cluster.Spec.Bootstrap.Recovery.RecoveryTarget
			if !reflect.DeepEqual(got, tc.wantTarget) {
				t.Errorf("RecoveryTarget = %#v, want %#v", got, tc.wantTarget)
			}
		})
	}
}

func TestBuildQuarantineCluster_Errors(t *testing.T) {
	basePolicy, baseRun := basePolicyAndRun()
	startedAt := metav1.NewTime(time.Date(2026, 12, 28, 3, 0, 0, 0, time.UTC))

	t.Run("nil policy", func(t *testing.T) {
		if _, err := BuildQuarantineCluster(nil, baseRun, "c1"); err == nil {
			t.Fatal("expected error for nil policy")
		}
	})

	t.Run("nil run", func(t *testing.T) {
		if _, err := BuildQuarantineCluster(basePolicy, nil, "c1"); err == nil {
			t.Fatal("expected error for nil run")
		}
	})

	t.Run("empty clusterName", func(t *testing.T) {
		if _, err := BuildQuarantineCluster(basePolicy, baseRun, ""); err == nil {
			t.Fatal("expected error for empty clusterName")
		}
	})

	tests := []struct {
		name        string
		mutate      func(p *v1alpha1.RecoveryPolicy, r *v1alpha1.RecoveryRun)
		wantErrPart string
	}{
		{
			name: "no source configured",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{}
			},
			wantErrPart: "at least one of barmanObjectStore, plugin, or volumeSnapshots",
		},
		{
			name: "both barmanObjectStore and plugin configured",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source.Plugin = &v1alpha1.CNPGPluginSource{Name: "other"}
			},
			wantErrPart: "not both",
		},
		{
			name: "empty barmanObjectStore fields",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source.BarmanObjectStore.ServerName = ""
			},
			wantErrPart: "non-empty objectStoreName and serverName",
		},
		{
			name: "empty plugin name",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					Plugin: &v1alpha1.CNPGPluginSource{},
				}
			},
			wantErrPart: "non-empty name",
		},
		{
			name: "unresolved storage selector without run.Status.VolumeSnapshots",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{
							Selector: &metav1.LabelSelector{
								MatchLabels: map[string]string{"app": testOrdersDB},
							},
						},
					},
				}
			},
			wantErrPart: testErrUnresolvedSel,
		},
		{
			name: "unresolved walStorage selector without run.Status.VolumeSnapshots",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
						WalStorage: &v1alpha1.VolumeSnapshotRef{
							Selector: &metav1.LabelSelector{
								MatchLabels: map[string]string{"role": "wal"},
							},
						},
					},
				}
				p.Spec.Recovery.WalStorageSize = new(resource.MustParse("10Gi"))
			},
			wantErrPart: testErrUnresolvedSel,
		},
		{
			name: "unresolved tablespaceStorage selector without run.Status.VolumeSnapshots",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
						TablespaceStorage: map[string]v1alpha1.VolumeSnapshotRef{
							testTbsLedger: {
								Selector: &metav1.LabelSelector{
									MatchLabels: map[string]string{"tbs": testTbsLedger},
								},
							},
						},
					},
				}
				p.Spec.Recovery.Tablespaces = []v1alpha1.TablespaceRecoverySpec{
					{Name: testTbsLedger, StorageSize: resource.MustParse("20Gi")},
				}
			},
			wantErrPart: testErrUnresolvedSel,
		},
		{
			name: "empty static volumeSnapshots storage name",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{},
					},
				}
			},
			wantErrPart: testErrEmptyStorage,
		},
		{
			name: "empty resolved run.Status.VolumeSnapshots.Storage",
			mutate: func(p *v1alpha1.RecoveryPolicy, r *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
					},
				}
				r.Status.VolumeSnapshots = &v1alpha1.ResolvedVolumeSnapshots{}
			},
			wantErrPart: testErrEmptyStorage,
		},
		{
			name: "recoveryTarget set on pure CSI snapshot policy",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
					},
					RecoveryTarget: &v1alpha1.RecoveryTargetSpec{
						TargetTime: testOverrideTargetTime,
					},
				}
			},
			wantErrPart: testErrTargetNeedsWAL,
		},
		{
			name: "RecoveryRun.spec.recoveryTarget override on pure CSI snapshot policy",
			mutate: func(p *v1alpha1.RecoveryPolicy, r *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
					},
				}
				r.Spec.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: time.Hour},
				}
				r.Status.RecoveryStartedAt = &startedAt
			},
			wantErrPart: testErrTargetNeedsWAL,
		},
		{
			name: "volumeSnapshots.walStorage without recovery.walStorageSize",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage:    v1alpha1.VolumeSnapshotRef{Name: testSnapData},
						WalStorage: &v1alpha1.VolumeSnapshotRef{Name: testSnapWal},
					},
				}
			},
			wantErrPart: "recovery.walStorageSize is required when volumeSnapshots.walStorage is specified",
		},
		{
			name: "non-positive recovery.walStorageSize",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Recovery.WalStorageSize = new(resource.MustParse("0"))
			},
			wantErrPart: "recovery.walStorageSize must be greater than zero",
		},
		{
			name: "volumeSnapshots.tablespaceStorage key missing from recovery.tablespaces",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source = v1alpha1.SourceSpec{
					VolumeSnapshots: &v1alpha1.VolumeSnapshotsSource{
						Storage: v1alpha1.VolumeSnapshotRef{Name: testSnapData},
						TablespaceStorage: map[string]v1alpha1.VolumeSnapshotRef{
							testTbsLedger: {Name: testSnapTbsLedger},
						},
					},
				}
			},
			wantErrPart: "is not configured in recovery.tablespaces",
		},
		{
			name: "reserved pg_ prefix in recovery.tablespaces",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Recovery.Tablespaces = []v1alpha1.TablespaceRecoverySpec{
					{Name: "pg_default", StorageSize: resource.MustParse("10Gi")},
				}
			},
			wantErrPart: "reserved prefix pg_",
		},
		{
			name: "zero targetTimeOffset",
			mutate: func(p *v1alpha1.RecoveryPolicy, r *v1alpha1.RecoveryRun) {
				p.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: 0},
				}
				r.Status.RecoveryStartedAt = &startedAt
			},
			wantErrPart: testErrPositiveOffset,
		},
		{
			name: "negative targetTimeOffset",
			mutate: func(p *v1alpha1.RecoveryPolicy, r *v1alpha1.RecoveryRun) {
				p.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: -2 * time.Hour},
				}
				r.Status.RecoveryStartedAt = &startedAt
			},
			wantErrPart: testErrPositiveOffset,
		},
		{
			name: "targetTimeOffset combined with targetTime",
			mutate: func(p *v1alpha1.RecoveryPolicy, r *v1alpha1.RecoveryRun) {
				p.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
					TargetTime:       testOverrideTargetTime,
					TargetTimeOffset: &metav1.Duration{Duration: time.Hour},
				}
				r.Status.RecoveryStartedAt = &startedAt
			},
			wantErrPart: "targetTimeOffset is mutually exclusive",
		},
		{
			name: "targetTimeOffset without EffectiveTargetTime or RecoveryStartedAt",
			mutate: func(p *v1alpha1.RecoveryPolicy, _ *v1alpha1.RecoveryRun) {
				p.Spec.Source.RecoveryTarget = &v1alpha1.RecoveryTargetSpec{
					TargetTimeOffset: &metav1.Duration{Duration: time.Hour},
				}
			},
			wantErrPart: "targetTimeOffset requires EffectiveTargetTime or RecoveryStartedAt",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, r := basePolicyAndRun()
			tc.mutate(p, r)

			_, err := BuildQuarantineCluster(p, r, testClusterBuildTarget)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErrPart)
			}
			if !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErrPart)
			}
		})
	}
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
