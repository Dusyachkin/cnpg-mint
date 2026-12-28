package cnpg

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	// BarmanCloudPluginName is the CNPG-I plugin name for barman-cloud object stores.
	BarmanCloudPluginName = "barman-cloud.cloudnative-pg.io"

	// VolumeSnapshotAPIGroup is the Kubernetes CSI VolumeSnapshot API group.
	VolumeSnapshotAPIGroup = "snapshot.storage.k8s.io"

	// VolumeSnapshotKind is the Kubernetes CSI VolumeSnapshot Kind.
	VolumeSnapshotKind = "VolumeSnapshot"

	originExternalClusterName = "origin"
)

// BuildQuarantineCluster constructs an isolated, read-only-source CloudNativePG Cluster
// for a DR restore drill. It intentionally omits WAL archiving plugins so the ephemeral
// cluster never writes back to the production archive, and only configures dedicated
// WalStorage or Tablespaces PVCs when explicitly requested in policy.Spec.Recovery.
func BuildQuarantineCluster(
	policy *v1alpha1.RecoveryPolicy,
	run *v1alpha1.RecoveryRun,
	clusterName string,
) (*cnpgv1.Cluster, error) {
	if policy == nil {
		return nil, fmt.Errorf("policy must not be nil")
	}
	if run == nil {
		return nil, fmt.Errorf("run must not be nil")
	}
	if clusterName == "" {
		return nil, fmt.Errorf("clusterName must not be empty")
	}

	bootstrap, externalClusters, dataSource, err := buildRecoveryBootstrapAndExternals(policy, run)
	if err != nil {
		return nil, err
	}

	walCfg, err := buildWalStorageConfig(policy.Spec.Recovery, dataSource)
	if err != nil {
		return nil, err
	}

	tablespaces, err := buildTablespaceConfigs(policy.Spec.Recovery, dataSource)
	if err != nil {
		return nil, err
	}

	storageCfg := buildStorageConfig(policy.Spec.Recovery)
	pgCfg := buildPostgresConfig(policy.Spec.Recovery)
	affinity := buildAffinityConfig(policy.Spec.Recovery)
	imagePullSecrets := buildImagePullSecrets(policy.Spec.Recovery.ImagePullSecrets)
	verifyEnabled := policy.Spec.Verify.IsEnabled() && !run.Spec.SkipVerify

	cluster := &cnpgv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clusterName,
			Namespace: run.Namespace,
			Labels: map[string]string{
				naming.LabelPolicy: policy.Name,
				naming.LabelRun:    run.Name,
			},
		},
		Spec: cnpgv1.ClusterSpec{
			Instances:             1,
			ImageName:             policy.Spec.Recovery.ImageName,
			ImagePullSecrets:      imagePullSecrets,
			EnablePDB:             new(false),
			EnableSuperuserAccess: new(verifyEnabled),
			StorageConfiguration:  storageCfg,
			WalStorage:            walCfg,
			Tablespaces:           tablespaces,
			Resources:             *policy.Spec.Recovery.Resources.DeepCopy(),
			Affinity:              affinity,
			PostgresConfiguration: pgCfg,
			Bootstrap:             bootstrap,
			ExternalClusters:      externalClusters,
		},
	}

	return cluster, nil
}

func buildRecoveryBootstrapAndExternals(
	policy *v1alpha1.RecoveryPolicy,
	run *v1alpha1.RecoveryRun,
) (*cnpgv1.BootstrapConfiguration, []cnpgv1.ExternalCluster, *cnpgv1.DataSource, error) {
	source := policy.Spec.Source
	hasBarman := source.BarmanObjectStore != nil
	hasPlugin := source.Plugin != nil
	if hasBarman && hasPlugin {
		return nil, nil, nil, fmt.Errorf("source must specify at most one of barmanObjectStore or plugin, not both")
	}
	hasArchive := hasBarman || hasPlugin

	effectiveVS := source.VolumeSnapshots
	if run.Spec.VolumeSnapshots != nil {
		effectiveVS = run.Spec.VolumeSnapshots
	}
	if !hasArchive && effectiveVS == nil {
		return nil, nil, nil, fmt.Errorf("source must specify at least one of barmanObjectStore, plugin, or volumeSnapshots")
	}

	effectiveTarget := source.RecoveryTarget
	if run.Spec.RecoveryTarget != nil {
		effectiveTarget = run.Spec.RecoveryTarget
	}
	if !hasArchive && effectiveTarget != nil {
		return nil, nil, nil, fmt.Errorf("recoveryTarget requires barmanObjectStore or plugin for WAL archive recovery")
	}

	var dataSource *cnpgv1.DataSource
	if effectiveVS != nil {
		var err error
		dataSource, err = buildVolumeSnapshotsDataSource(effectiveVS, run.Status.VolumeSnapshots)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	recovery := &cnpgv1.BootstrapRecovery{
		VolumeSnapshots: dataSource,
	}

	var externalClusters []cnpgv1.ExternalCluster
	if hasArchive {
		pluginCfg, err := buildOriginPluginConfig(source)
		if err != nil {
			return nil, nil, nil, err
		}
		resolvedTarget, err := buildRecoveryTarget(effectiveTarget, run)
		if err != nil {
			return nil, nil, nil, err
		}
		recovery.Source = originExternalClusterName
		recovery.RecoveryTarget = resolvedTarget
		externalClusters = []cnpgv1.ExternalCluster{
			{
				Name:                originExternalClusterName,
				PluginConfiguration: pluginCfg,
			},
		}
	}

	return &cnpgv1.BootstrapConfiguration{Recovery: recovery}, externalClusters, dataSource, nil
}

func buildOriginPluginConfig(source v1alpha1.SourceSpec) (*cnpgv1.PluginConfiguration, error) {
	switch {
	case source.BarmanObjectStore != nil && source.Plugin != nil:
		return nil, fmt.Errorf("source must specify at most one of barmanObjectStore or plugin, not both")
	case source.BarmanObjectStore != nil:
		b := source.BarmanObjectStore
		if b.ObjectStoreName == "" || b.ServerName == "" {
			return nil, fmt.Errorf("barmanObjectStore requires non-empty objectStoreName and serverName")
		}
		return &cnpgv1.PluginConfiguration{
			Name: BarmanCloudPluginName,
			Parameters: map[string]string{
				"barmanObjectName": b.ObjectStoreName,
				"serverName":       b.ServerName,
			},
		}, nil
	case source.Plugin != nil:
		p := source.Plugin
		if p.Name == "" {
			return nil, fmt.Errorf("plugin source requires non-empty name")
		}
		var params map[string]string
		if len(p.Parameters) > 0 {
			params = maps.Clone(p.Parameters)
		}
		return &cnpgv1.PluginConfiguration{
			Name:       p.Name,
			Parameters: params,
		}, nil
	default:
		return nil, fmt.Errorf("source must specify either barmanObjectStore or plugin")
	}
}

func buildVolumeSnapshotsDataSource(
	vs *v1alpha1.VolumeSnapshotsSource,
	resolved *v1alpha1.ResolvedVolumeSnapshots,
) (*cnpgv1.DataSource, error) {
	if resolved != nil {
		return buildDataSourceFromResolved(resolved)
	}
	return buildDataSourceFromStatic(vs)
}

func buildDataSourceFromResolved(resolved *v1alpha1.ResolvedVolumeSnapshots) (*cnpgv1.DataSource, error) {
	if strings.TrimSpace(resolved.Storage) == "" {
		return nil, fmt.Errorf("volumeSnapshots storage name must not be empty")
	}
	ds := &cnpgv1.DataSource{
		Storage: newVolumeSnapshotTypedRef(resolved.Storage),
	}
	if resolved.WalStorage != "" {
		if strings.TrimSpace(resolved.WalStorage) == "" {
			return nil, fmt.Errorf("volumeSnapshots walStorage name must not be empty")
		}
		ds.WalStorage = new(newVolumeSnapshotTypedRef(resolved.WalStorage))
	}
	if len(resolved.TablespaceStorage) > 0 {
		ds.TablespaceStorage = make(map[string]corev1.TypedLocalObjectReference, len(resolved.TablespaceStorage))
		for _, tbsName := range slices.Sorted(maps.Keys(resolved.TablespaceStorage)) {
			snapName := resolved.TablespaceStorage[tbsName]
			if strings.TrimSpace(tbsName) == "" || strings.TrimSpace(snapName) == "" {
				return nil, fmt.Errorf("volumeSnapshots tablespaceStorage requires non-empty tablespace and snapshot names")
			}
			ds.TablespaceStorage[tbsName] = newVolumeSnapshotTypedRef(snapName)
		}
	}
	return ds, nil
}

func buildDataSourceFromStatic(vs *v1alpha1.VolumeSnapshotsSource) (*cnpgv1.DataSource, error) {
	storageName, err := resolveStaticSnapshotName(vs.Storage, "storage")
	if err != nil {
		return nil, err
	}
	ds := &cnpgv1.DataSource{
		Storage: newVolumeSnapshotTypedRef(storageName),
	}
	if vs.WalStorage != nil {
		walName, err := resolveStaticSnapshotName(*vs.WalStorage, "walStorage")
		if err != nil {
			return nil, err
		}
		ds.WalStorage = new(newVolumeSnapshotTypedRef(walName))
	}
	if len(vs.TablespaceStorage) > 0 {
		ds.TablespaceStorage = make(map[string]corev1.TypedLocalObjectReference, len(vs.TablespaceStorage))
		for _, tbsName := range slices.Sorted(maps.Keys(vs.TablespaceStorage)) {
			if strings.TrimSpace(tbsName) == "" {
				return nil, fmt.Errorf("volumeSnapshots tablespaceStorage tablespace name must not be empty")
			}
			snapName, err := resolveStaticSnapshotName(vs.TablespaceStorage[tbsName], fmt.Sprintf("tablespaceStorage[%q]", tbsName))
			if err != nil {
				return nil, err
			}
			ds.TablespaceStorage[tbsName] = newVolumeSnapshotTypedRef(snapName)
		}
	}
	return ds, nil
}

func resolveStaticSnapshotName(ref v1alpha1.VolumeSnapshotRef, field string) (string, error) {
	if ref.Selector != nil {
		return "", fmt.Errorf("volumeSnapshots selector must be resolved into run.Status.VolumeSnapshots before building Cluster (%s)", field)
	}
	if strings.TrimSpace(ref.Name) == "" {
		return "", fmt.Errorf("volumeSnapshots %s name must not be empty", field)
	}
	return ref.Name, nil
}

func newVolumeSnapshotTypedRef(name string) corev1.TypedLocalObjectReference {
	return corev1.TypedLocalObjectReference{
		APIGroup: new(VolumeSnapshotAPIGroup),
		Kind:     VolumeSnapshotKind,
		Name:     name,
	}
}

func buildStorageConfig(recovery v1alpha1.RecoverySpec) cnpgv1.StorageConfiguration {
	storageCfg := cnpgv1.StorageConfiguration{
		Size: recovery.StorageSize.String(),
	}
	if recovery.StorageClassName != nil {
		storageCfg.StorageClass = new(*recovery.StorageClassName)
	}
	return storageCfg
}

func buildWalStorageConfig(
	recovery v1alpha1.RecoverySpec,
	dataSource *cnpgv1.DataSource,
) (*cnpgv1.StorageConfiguration, error) {
	var walCfg *cnpgv1.StorageConfiguration
	if recovery.WalStorageSize != nil {
		if recovery.WalStorageSize.IsZero() || recovery.WalStorageSize.Sign() <= 0 {
			return nil, fmt.Errorf("recovery.walStorageSize must be greater than zero")
		}
		walCfg = &cnpgv1.StorageConfiguration{
			Size: recovery.WalStorageSize.String(),
		}
		switch {
		case recovery.WalStorageClassName != nil:
			walCfg.StorageClass = new(*recovery.WalStorageClassName)
		case recovery.StorageClassName != nil:
			walCfg.StorageClass = new(*recovery.StorageClassName)
		}
	}
	if dataSource != nil && dataSource.WalStorage != nil && walCfg == nil {
		return nil, fmt.Errorf("recovery.walStorageSize is required when volumeSnapshots.walStorage is specified")
	}
	return walCfg, nil
}

func buildTablespaceConfigs(
	recovery v1alpha1.RecoverySpec,
	dataSource *cnpgv1.DataSource,
) ([]cnpgv1.TablespaceConfiguration, error) {
	var tablespaces []cnpgv1.TablespaceConfiguration
	if len(recovery.Tablespaces) > 0 {
		tablespaces = make([]cnpgv1.TablespaceConfiguration, 0, len(recovery.Tablespaces))
		for _, tbs := range recovery.Tablespaces {
			if strings.TrimSpace(tbs.Name) == "" {
				return nil, fmt.Errorf("recovery.tablespaces entry name must not be empty")
			}
			if strings.HasPrefix(tbs.Name, "pg_") {
				return nil, fmt.Errorf("recovery.tablespaces name %q must not start with reserved prefix pg_", tbs.Name)
			}
			if slices.ContainsFunc(tablespaces, func(existing cnpgv1.TablespaceConfiguration) bool {
				return existing.Name == tbs.Name
			}) {
				return nil, fmt.Errorf("duplicate tablespace %q in recovery.tablespaces", tbs.Name)
			}
			if tbs.StorageSize.IsZero() || tbs.StorageSize.Sign() <= 0 {
				return nil, fmt.Errorf("recovery.tablespaces[%q].storageSize must be greater than zero", tbs.Name)
			}
			tbsStorage := cnpgv1.StorageConfiguration{
				Size: tbs.StorageSize.String(),
			}
			switch {
			case tbs.StorageClassName != nil:
				tbsStorage.StorageClass = new(*tbs.StorageClassName)
			case recovery.StorageClassName != nil:
				tbsStorage.StorageClass = new(*recovery.StorageClassName)
			}
			tablespaces = append(tablespaces, cnpgv1.TablespaceConfiguration{
				Name:    tbs.Name,
				Storage: tbsStorage,
			})
		}
	}

	if dataSource != nil && len(dataSource.TablespaceStorage) > 0 {
		for _, tbsName := range slices.Sorted(maps.Keys(dataSource.TablespaceStorage)) {
			if !slices.ContainsFunc(tablespaces, func(t cnpgv1.TablespaceConfiguration) bool {
				return t.Name == tbsName
			}) {
				return nil, fmt.Errorf("tablespace %q in volumeSnapshots.tablespaceStorage is not configured in recovery.tablespaces", tbsName)
			}
		}
	}

	return tablespaces, nil
}

func buildPostgresConfig(recovery v1alpha1.RecoverySpec) cnpgv1.PostgresConfiguration {
	pgCfg := cnpgv1.PostgresConfiguration{}
	if len(recovery.PostgreSQLParameters) > 0 {
		pgCfg.Parameters = maps.Clone(recovery.PostgreSQLParameters)
	}
	if len(recovery.SharedPreloadLibraries) > 0 {
		pgCfg.AdditionalLibraries = slices.Clone(recovery.SharedPreloadLibraries)
	}
	if len(recovery.Extensions) > 0 {
		pgCfg.Extensions = make([]cnpgv1.ExtensionConfiguration, len(recovery.Extensions))
		for i, ext := range recovery.Extensions {
			pgCfg.Extensions[i] = cnpgv1.ExtensionConfiguration{
				Name: ext.Name,
				ImageVolumeSource: corev1.ImageVolumeSource{
					Reference: ext.Image,
				},
				ExtensionControlPath: slices.Clone(ext.ExtensionControlPath),
				DynamicLibraryPath:   slices.Clone(ext.DynamicLibraryPath),
				LdLibraryPath:        slices.Clone(ext.LdLibraryPath),
			}
		}
	}
	return pgCfg
}

func buildAffinityConfig(recovery v1alpha1.RecoverySpec) cnpgv1.AffinityConfiguration {
	var affinity cnpgv1.AffinityConfiguration
	if len(recovery.NodeSelector) > 0 {
		affinity.NodeSelector = maps.Clone(recovery.NodeSelector)
	}
	if len(recovery.Tolerations) > 0 {
		affinity.Tolerations = make([]corev1.Toleration, len(recovery.Tolerations))
		for i, tol := range recovery.Tolerations {
			affinity.Tolerations[i] = *tol.DeepCopy()
		}
	}
	return affinity
}

func buildImagePullSecrets(secrets []corev1.LocalObjectReference) []cnpgv1.LocalObjectReference {
	if len(secrets) == 0 {
		return nil
	}
	imagePullSecrets := make([]cnpgv1.LocalObjectReference, len(secrets))
	for i, s := range secrets {
		imagePullSecrets[i] = cnpgv1.LocalObjectReference{Name: s.Name}
	}
	return imagePullSecrets
}

func buildRecoveryTarget(rt *v1alpha1.RecoveryTargetSpec, run *v1alpha1.RecoveryRun) (*cnpgv1.RecoveryTarget, error) {
	if rt == nil {
		return nil, nil
	}
	target := &cnpgv1.RecoveryTarget{
		BackupID:   rt.BackupID,
		TargetTime: rt.TargetTime,
		TargetLSN:  rt.TargetLSN,
		TargetName: rt.TargetName,
		TargetXID:  rt.TargetXID,
		TargetTLI:  rt.TargetTLI,
	}
	if rt.Exclusive != nil {
		target.Exclusive = new(*rt.Exclusive)
	}
	if rt.TargetTimeOffset != nil {
		if rt.TargetTimeOffset.Duration <= 0 {
			return nil, fmt.Errorf("targetTimeOffset must be a positive duration")
		}
		if rt.TargetTime != "" || rt.TargetLSN != "" || rt.TargetName != "" || rt.TargetXID != "" {
			return nil, fmt.Errorf("targetTimeOffset is mutually exclusive with targetTime, targetLSN, targetName, and targetXID")
		}
		switch {
		case run.Status.EffectiveTargetTime != nil && !run.Status.EffectiveTargetTime.IsZero():
			target.TargetTime = run.Status.EffectiveTargetTime.UTC().Truncate(time.Second).Format(time.RFC3339)
		case run.Status.RecoveryStartedAt != nil && !run.Status.RecoveryStartedAt.IsZero():
			effTime := run.Status.RecoveryStartedAt.UTC().Add(-rt.TargetTimeOffset.Duration).Truncate(time.Second).UTC()
			target.TargetTime = effTime.Format(time.RFC3339)
		default:
			return nil, fmt.Errorf("targetTimeOffset requires EffectiveTargetTime or RecoveryStartedAt on RecoveryRun.status")
		}
	}
	return target, nil
}
