package cnpg

import (
	"fmt"
	"maps"
	"slices"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
)

const (
	// BarmanCloudPluginName is the CNPG-I plugin name for barman-cloud object stores.
	BarmanCloudPluginName = "barman-cloud.cloudnative-pg.io"

	// LabelPolicy identifies the RecoveryPolicy that owns a quarantine resource.
	LabelPolicy = naming.LabelPolicy
	// LabelRun identifies the RecoveryRun that owns a quarantine resource.
	LabelRun = naming.LabelRun
	// LabelRole identifies the role of a quarantine workload (e.g. verify).
	LabelRole = naming.LabelRole

	originExternalClusterName = "origin"
)

// BuildQuarantineCluster constructs an isolated, read-only-source CloudNativePG Cluster
// for a DR restore drill. It intentionally omits WAL archiving plugins and WalStorage
// so the ephemeral cluster never writes back to the production archive.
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

	pluginCfg, err := buildOriginPluginConfig(policy.Spec.Source)
	if err != nil {
		return nil, err
	}

	storageCfg := cnpgv1.StorageConfiguration{
		Size: policy.Spec.Recovery.StorageSize.String(),
	}
	if policy.Spec.Recovery.StorageClassName != nil {
		storageCfg.StorageClass = new(*policy.Spec.Recovery.StorageClassName)
	}

	pgCfg := cnpgv1.PostgresConfiguration{}
	if len(policy.Spec.Recovery.PostgreSQLParameters) > 0 {
		pgCfg.Parameters = maps.Clone(policy.Spec.Recovery.PostgreSQLParameters)
	}
	if len(policy.Spec.Recovery.SharedPreloadLibraries) > 0 {
		pgCfg.AdditionalLibraries = slices.Clone(policy.Spec.Recovery.SharedPreloadLibraries)
	}
	if len(policy.Spec.Recovery.Extensions) > 0 {
		pgCfg.Extensions = make([]cnpgv1.ExtensionConfiguration, len(policy.Spec.Recovery.Extensions))
		for i, ext := range policy.Spec.Recovery.Extensions {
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

	var affinity cnpgv1.AffinityConfiguration
	if len(policy.Spec.Recovery.NodeSelector) > 0 {
		affinity.NodeSelector = maps.Clone(policy.Spec.Recovery.NodeSelector)
	}
	if len(policy.Spec.Recovery.Tolerations) > 0 {
		affinity.Tolerations = make([]corev1.Toleration, len(policy.Spec.Recovery.Tolerations))
		for i, tol := range policy.Spec.Recovery.Tolerations {
			affinity.Tolerations[i] = *tol.DeepCopy()
		}
	}

	var imagePullSecrets []cnpgv1.LocalObjectReference
	if len(policy.Spec.Recovery.ImagePullSecrets) > 0 {
		imagePullSecrets = make([]cnpgv1.LocalObjectReference, len(policy.Spec.Recovery.ImagePullSecrets))
		for i, s := range policy.Spec.Recovery.ImagePullSecrets {
			imagePullSecrets[i] = cnpgv1.LocalObjectReference{Name: s.Name}
		}
	}

	cluster := &cnpgv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clusterName,
			Namespace: run.Namespace,
			Labels: map[string]string{
				LabelPolicy: policy.Name,
				LabelRun:    run.Name,
			},
		},
		Spec: cnpgv1.ClusterSpec{
			Instances:             1,
			ImageName:             policy.Spec.Recovery.ImageName,
			ImagePullSecrets:      imagePullSecrets,
			EnablePDB:             new(false),
			EnableSuperuserAccess: new(policy.Spec.Verify.IsEnabled()),
			StorageConfiguration:  storageCfg,
			Resources:             *policy.Spec.Recovery.Resources.DeepCopy(),
			Affinity:              affinity,
			PostgresConfiguration: pgCfg,
			Bootstrap: &cnpgv1.BootstrapConfiguration{
				Recovery: &cnpgv1.BootstrapRecovery{
					Source:         originExternalClusterName,
					RecoveryTarget: buildRecoveryTarget(policy.Spec.Source.RecoveryTarget),
				},
			},
			ExternalClusters: []cnpgv1.ExternalCluster{
				{
					Name:                originExternalClusterName,
					PluginConfiguration: pluginCfg,
				},
			},
		},
	}

	return cluster, nil
}

func buildOriginPluginConfig(source v1alpha1.SourceSpec) (*cnpgv1.PluginConfiguration, error) {
	hasBarman := source.BarmanObjectStore != nil
	hasPlugin := source.Plugin != nil

	switch {
	case hasBarman && hasPlugin:
		return nil, fmt.Errorf("source must specify exactly one of barmanObjectStore or plugin, not both")
	case hasBarman:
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
	case hasPlugin:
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

func buildRecoveryTarget(rt *v1alpha1.RecoveryTargetSpec) *cnpgv1.RecoveryTarget {
	if rt == nil {
		return nil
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
	return target
}
