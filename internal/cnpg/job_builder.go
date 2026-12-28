package cnpg

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
	"github.com/Dusyachkin/cnpg-mint/internal/naming"
	"github.com/Dusyachkin/cnpg-mint/internal/worker"
)

const (
	verifyRoleLabelValue = "verify"
	verifyContainerName  = "verify"
	tmpVolumeName        = "tmp"
	pgCAVolumeName       = "pg-ca"
)

// BuildVerifyJob constructs a PSS-restricted batch/v1 Job that runs DR verification
// checks (pg_amcheck and read-only SQL assertions) against the quarantine Cluster.
func BuildVerifyJob(
	policy *v1alpha1.RecoveryPolicy,
	run *v1alpha1.RecoveryRun,
	clusterName, jobName, workerImage string,
) (*batchv1.Job, error) {
	if policy == nil {
		return nil, fmt.Errorf("policy must not be nil")
	}
	if run == nil {
		return nil, fmt.Errorf("run must not be nil")
	}
	if clusterName == "" {
		return nil, fmt.Errorf("clusterName must not be empty")
	}
	if jobName == "" {
		return nil, fmt.Errorf("jobName must not be empty")
	}
	if workerImage == "" {
		return nil, fmt.Errorf("workerImage must not be empty")
	}

	var assertions []v1alpha1.SQLAssertion
	if len(policy.Spec.Verify.Assertions) > 0 {
		assertions = make([]v1alpha1.SQLAssertion, len(policy.Spec.Verify.Assertions))
		for i := range policy.Spec.Verify.Assertions {
			policy.Spec.Verify.Assertions[i].DeepCopyInto(&assertions[i])
		}
	}

	cfg := worker.Config{
		Amcheck: worker.AmcheckConfig{
			Mode:             policy.Spec.Verify.GetAmcheckMode(),
			Jobs:             policy.Spec.Verify.GetAmcheckJobs(),
			ExcludeDatabases: slices.Clone(policy.Spec.Verify.Amcheck.ExcludeDatabases),
			IncludeSchemas:   slices.Clone(policy.Spec.Verify.Amcheck.IncludeSchemas),
			ExcludeSchemas:   slices.Clone(policy.Spec.Verify.Amcheck.ExcludeSchemas),
			IncludeTables:    slices.Clone(policy.Spec.Verify.Amcheck.IncludeTables),
			ExcludeTables:    slices.Clone(policy.Spec.Verify.Amcheck.ExcludeTables),
		},
		Assertions:       assertions,
		StatementTimeout: policy.Spec.Verify.GetStatementTimeout().String(),
	}
	if policy.Spec.Verify.SchemaCheck.IsEnabled() {
		cfg.SchemaCheck = policy.Spec.Verify.SchemaCheck.DeepCopy()
	}
	if policy.Spec.Verify.HealthChecks.IsEnabled() {
		cfg.HealthChecks = policy.Spec.Verify.HealthChecks.DeepCopy()
	}

	cfgJSON, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshal verify job config: %w", err)
	}

	superuserSecretName := clusterName + cnpgv1.SuperUserSecretSuffix
	caSecretName := clusterName + cnpgv1.DefaultServerCaSecretSuffix

	jobLabels := map[string]string{
		naming.LabelPolicy: policy.Name,
		naming.LabelRun:    run.Name,
		naming.LabelRole:   verifyRoleLabelValue,
	}
	podLabels := map[string]string{
		naming.LabelPolicy: policy.Name,
		naming.LabelRun:    run.Name,
		naming.LabelRole:   verifyRoleLabelValue,
	}

	nodeSelector := resolveVerifyNodeSelector(policy.Spec.Verify.NodeSelector, policy.Spec.Recovery.NodeSelector)
	tolerations := resolveVerifyTolerations(policy.Spec.Verify.Tolerations, policy.Spec.Recovery.Tolerations)
	resources := resolveVerifyResources(policy.Spec.Verify.Resources)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: run.Namespace,
			Labels:    jobLabels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:          new(int32(0)),
			ActiveDeadlineSeconds: new(max(int64(1), int64(policy.Spec.Timeouts.GetVerifyTimeout().Seconds()))),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: podLabels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					AutomountServiceAccountToken: new(false),
					NodeSelector:                 nodeSelector,
					Tolerations:                  tolerations,
					// Omit fixed RunAsUser/RunAsGroup/FSGroup: Dockerfile.worker sets numeric
					// USER 65532:65532 for Kubernetes PSS restricted, while leaving UID/GID unset
					// in PodSpec allows OpenShift restricted-v2 SCC (MustRunAsRange) to assign
					// namespace-scoped arbitrary UIDs.
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: new(true),
						SeccompProfile: &corev1.SeccompProfile{
							Type: corev1.SeccompProfileTypeRuntimeDefault,
						},
					},
					Containers: []corev1.Container{
						{
							Name:      verifyContainerName,
							Image:     workerImage,
							Resources: resources,
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: new(false),
								ReadOnlyRootFilesystem:   new(true),
								Capabilities: &corev1.Capabilities{
									Drop: []corev1.Capability{"ALL"},
								},
							},
							Env: []corev1.EnvVar{
								{
									Name:  "HOME",
									Value: "/tmp",
								},
								{
									Name:  "PGHOST",
									Value: clusterName + cnpgv1.ServiceReadWriteSuffix,
								},
								{
									Name:  "PGPORT",
									Value: "5432",
								},
								{
									Name: "PGUSER",
									ValueFrom: &corev1.EnvVarSource{
										SecretKeyRef: &corev1.SecretKeySelector{
											LocalObjectReference: corev1.LocalObjectReference{
												Name: superuserSecretName,
											},
											Key: "username",
										},
									},
								},
								{
									Name: "PGPASSWORD",
									ValueFrom: &corev1.EnvVarSource{
										SecretKeyRef: &corev1.SecretKeySelector{
											LocalObjectReference: corev1.LocalObjectReference{
												Name: superuserSecretName,
											},
											Key: "password",
										},
									},
								},
								{
									Name:  "PGSSLMODE",
									Value: "verify-ca",
								},
								{
									Name:  "PGSSLROOTCERT",
									Value: "/certs/ca.crt",
								},
								{
									Name:  worker.EnvVerifyConfig,
									Value: string(cfgJSON),
								},
							},
							VolumeMounts: []corev1.VolumeMount{
								{
									Name:      tmpVolumeName,
									MountPath: "/tmp",
								},
								{
									Name:      pgCAVolumeName,
									MountPath: "/certs",
									ReadOnly:  true,
								},
							},
							TerminationMessagePath:   worker.DefaultTerminationLogPath,
							TerminationMessagePolicy: corev1.TerminationMessageReadFile,
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: tmpVolumeName,
							VolumeSource: corev1.VolumeSource{
								EmptyDir: &corev1.EmptyDirVolumeSource{},
							},
						},
						{
							Name: pgCAVolumeName,
							VolumeSource: corev1.VolumeSource{
								Secret: &corev1.SecretVolumeSource{
									SecretName: caSecretName,
									Items: []corev1.KeyToPath{
										{
											Key:  "ca.crt",
											Path: "ca.crt",
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	return job, nil
}

func defaultVerifyResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
	}
}

func resolveVerifyResources(explicit corev1.ResourceRequirements) corev1.ResourceRequirements {
	if len(explicit.Requests) == 0 && len(explicit.Limits) == 0 && len(explicit.Claims) == 0 {
		return defaultVerifyResources()
	}
	return *explicit.DeepCopy()
}

func resolveVerifyNodeSelector(verify, recovery map[string]string) map[string]string {
	if len(verify) > 0 {
		return maps.Clone(verify)
	}
	if len(recovery) > 0 {
		return maps.Clone(recovery)
	}
	return nil
}

func resolveVerifyTolerations(verify, recovery []corev1.Toleration) []corev1.Toleration {
	src := verify
	if len(src) == 0 {
		src = recovery
	}
	if len(src) == 0 {
		return nil
	}
	out := make([]corev1.Toleration, len(src))
	for i, tol := range src {
		out[i] = *tol.DeepCopy()
	}
	return out
}
