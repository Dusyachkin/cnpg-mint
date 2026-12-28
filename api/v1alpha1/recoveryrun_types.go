package v1alpha1

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// RPOSource identifies how RecoveryPointTime and RPOSeconds were determined.
// +kubebuilder:validation:Enum=Transaction;BaseBackup;VolumeSnapshot
type RPOSource string

const (
	// RPOSourceTransaction indicates RPO was derived from the last recovered PostgreSQL transaction timestamp.
	RPOSourceTransaction RPOSource = "Transaction"
	// RPOSourceBaseBackup indicates RPO fell back to the base backup timestamp from backup_label.old.
	RPOSourceBaseBackup RPOSource = "BaseBackup"
	// RPOSourceVolumeSnapshot indicates RPO fell back to the CSI VolumeSnapshot creationTime.
	RPOSourceVolumeSnapshot RPOSource = "VolumeSnapshot"
)

// RecoveryRunPhase represents the lifecycle state of a RecoveryRun.
// +kubebuilder:validation:Enum="";Pending;Queued;Restoring;Verifying;CleaningUp;Succeeded;DrillOnlySucceeded;Failed
type RecoveryRunPhase string

const (
	RecoveryRunPhasePending    RecoveryRunPhase = "Pending"
	RecoveryRunPhaseQueued     RecoveryRunPhase = "Queued"
	RecoveryRunPhaseRestoring  RecoveryRunPhase = "Restoring"
	RecoveryRunPhaseVerifying  RecoveryRunPhase = "Verifying"
	RecoveryRunPhaseCleaningUp RecoveryRunPhase = "CleaningUp"
	RecoveryRunPhaseSucceeded  RecoveryRunPhase = "Succeeded"
	// RecoveryRunPhaseDrillOnlySucceeded is deprecated and retained for read-compatibility with v0.1.0-v0.1.4 RecoveryRun status objects.
	RecoveryRunPhaseDrillOnlySucceeded RecoveryRunPhase = "DrillOnlySucceeded"
	RecoveryRunPhaseFailed             RecoveryRunPhase = "Failed"
)

// IsSucceeded reports whether the RecoveryRun reached a successful terminal phase.
func (p RecoveryRunPhase) IsSucceeded() bool {
	return p == RecoveryRunPhaseSucceeded || p == RecoveryRunPhaseDrillOnlySucceeded
}

// IsTerminal reports whether the RecoveryRun has reached a final state.
func (p RecoveryRunPhase) IsTerminal() bool {
	return p.IsSucceeded() || p == RecoveryRunPhaseFailed
}

// IsExecuting reports whether the RecoveryRun currently holds a concurrency execution slot.
func (p RecoveryRunPhase) IsExecuting() bool {
	return p == RecoveryRunPhaseRestoring || p == RecoveryRunPhaseVerifying || p == RecoveryRunPhaseCleaningUp
}

// RecoveryRunSpec defines the desired state of RecoveryRun.
// +kubebuilder:validation:XValidation:rule="has(self.policyRef.name) && size(self.policyRef.name) > 0",message="policyRef.name must not be empty"
// +kubebuilder:validation:XValidation:rule="self.policyRef == oldSelf.policyRef",message="policyRef is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(self.recoveryTarget) && !has(oldSelf.recoveryTarget)) || (has(self.recoveryTarget) && has(oldSelf.recoveryTarget) && self.recoveryTarget == oldSelf.recoveryTarget)",message="recoveryTarget is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(self.volumeSnapshots) && !has(oldSelf.volumeSnapshots)) || (has(self.volumeSnapshots) && has(oldSelf.volumeSnapshots) && self.volumeSnapshots == oldSelf.volumeSnapshots)",message="volumeSnapshots is immutable"
// +kubebuilder:validation:XValidation:rule="(has(self.skipVerify) ? self.skipVerify : false) == (has(oldSelf.skipVerify) ? oldSelf.skipVerify : false)",message="skipVerify is immutable"
// +kubebuilder:validation:XValidation:rule="(!has(self.keepClusterFor) && !has(oldSelf.keepClusterFor)) || (has(self.keepClusterFor) && has(oldSelf.keepClusterFor) && self.keepClusterFor == oldSelf.keepClusterFor)",message="keepClusterFor is immutable"
type RecoveryRunSpec struct {
	// policyRef references the RecoveryPolicy in the same namespace.
	// +required
	PolicyRef corev1.LocalObjectReference `json:"policyRef"`

	// recoveryTarget optionally overrides policy.spec.source.recoveryTarget for on-demand PITR or forensics.
	// +optional
	RecoveryTarget *RecoveryTargetSpec `json:"recoveryTarget,omitempty"`

	// volumeSnapshots optionally overrides policy.spec.source.volumeSnapshots for on-demand snapshot restores.
	// +optional
	VolumeSnapshots *VolumeSnapshotsSource `json:"volumeSnapshots,omitempty"`

	// skipVerify bypasses the verification Job and RTO/RPO threshold checks for this run.
	// +kubebuilder:default=false
	// +optional
	SkipVerify bool `json:"skipVerify,omitempty"`

	// keepClusterFor retains the ephemeral quarantine Cluster for forensic inspection after completion.
	// Delete the RecoveryRun early to trigger immediate garbage collection.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="keepClusterFor must be a non-negative duration"
	// +optional
	KeepClusterFor *metav1.Duration `json:"keepClusterFor,omitempty"`
}

// GetKeepClusterFor returns the configured forensic cluster retention duration (0 if unset).
func (s RecoveryRunSpec) GetKeepClusterFor() time.Duration {
	if s.KeepClusterFor != nil && s.KeepClusterFor.Duration > 0 {
		return s.KeepClusterFor.Duration
	}
	return 0
}

// HasOverrides reports whether this RecoveryRun specifies on-demand forensic/PITR/snapshot overrides
// (recoveryTarget, volumeSnapshots, skipVerify, or positive keepClusterFor) and should therefore be isolated
// from RecoveryPolicy.status.lastDrill SLA metrics.
func (s RecoveryRunSpec) HasOverrides() bool {
	return s.RecoveryTarget != nil || s.VolumeSnapshots != nil || s.SkipVerify || s.GetKeepClusterFor() > 0
}

// AssertionResult records the sanitized outcome of a single read-only SQL assertion.
type AssertionResult struct {
	// name is the assertion identifier from spec.verify.assertions[].name.
	// +required
	Name string `json:"name"`

	// database is the target database name.
	// +required
	Database string `json:"database"`

	// passed indicates whether the assertion returned 1 row x 1 boolean == true.
	Passed bool `json:"passed"`

	// durationMillis is the execution wall time of this assertion in milliseconds.
	DurationMillis int64 `json:"durationMillis"`

	// message contains a sanitized error reason (SQLSTATE or contract error) when passed is false.
	// Never contains column values or Postgres DETAIL.
	// +optional
	Message string `json:"message,omitempty"`
}

// PhaseTimings records per-phase and total execution durations in seconds for a RecoveryRun.
type PhaseTimings struct {
	// queueSeconds is the time spent waiting in Queued before acquiring an execution slot.
	// +optional
	QueueSeconds *int64 `json:"queueSeconds,omitempty"`

	// restoreSeconds is the time spent restoring the quarantine Cluster until healthy.
	// +optional
	RestoreSeconds *int64 `json:"restoreSeconds,omitempty"`

	// verifySeconds is the time spent executing the verification Job (nil when verification is disabled or skipped).
	// +optional
	VerifySeconds *int64 `json:"verifySeconds,omitempty"`

	// cleanupSeconds is the time spent in CleaningUp before reaching a terminal phase.
	// +optional
	CleanupSeconds *int64 `json:"cleanupSeconds,omitempty"`

	// totalSeconds is the active execution duration from recoveryStartedAt to completedAt (excludes queue wait).
	// +optional
	TotalSeconds *int64 `json:"totalSeconds,omitempty"`
}

// DrillStatus records the outcome of the DR restore verification phase.
// Messages must strictly contain sanitized metadata (no raw PII values or Postgres DETAIL).
type DrillStatus struct {
	// passed indicates whether recovery, RTO/RPO, amcheck, and assertions all passed.
	Passed bool `json:"passed"`

	// rtoSeconds is the recovery time from Cluster creation to healthy state in seconds.
	// +optional
	RTOSeconds *int64 `json:"rtoSeconds,omitempty"`

	// rpoSeconds is the technical RPO in seconds (nil if no Transaction, BaseBackup, or VolumeSnapshot status.creationTime timestamp is available).
	// +optional
	RPOSeconds *int64 `json:"rpoSeconds,omitempty"`

	// rpoSource identifies whether rpoSeconds came from a recovered Transaction, BaseBackup metadata, or VolumeSnapshot status.creationTime.
	// +optional
	RPOSource RPOSource `json:"rpoSource,omitempty"`

	// amcheckPassed indicates whether pg_amcheck passed (true if amcheck mode is none).
	// +optional
	AmcheckPassed *bool `json:"amcheckPassed,omitempty"`

	// amcheckDurationMillis is the execution wall time of pg_amcheck in milliseconds (nil when skipped or mode is none).
	// +optional
	AmcheckDurationMillis *int64 `json:"amcheckDurationMillis,omitempty"`

	// schemaCheckPassed indicates whether optional pg_dump --schema-only verification passed (nil when disabled).
	// +optional
	SchemaCheckPassed *bool `json:"schemaCheckPassed,omitempty"`

	// schemaCheckDurationMillis is the execution wall time of pg_dump --schema-only verification in milliseconds (nil when disabled).
	// +optional
	SchemaCheckDurationMillis *int64 `json:"schemaCheckDurationMillis,omitempty"`

	// healthChecksPassed indicates whether all enabled built-in health checks passed (nil when disabled).
	// +optional
	HealthChecksPassed *bool `json:"healthChecksPassed,omitempty"`

	// healthChecks records sanitized per-check outcomes and timings for enabled built-in health presets.
	// +optional
	HealthChecks []AssertionResult `json:"healthChecks,omitempty"`

	// assertionsPassed indicates whether all read-only SQL assertions passed.
	// +optional
	AssertionsPassed *bool `json:"assertionsPassed,omitempty"`

	// assertions records sanitized per-assertion execution outcomes and timings.
	// +optional
	Assertions []AssertionResult `json:"assertions,omitempty"`

	// message is a sanitized summary (<= 4 KiB) without raw PII or Postgres DETAIL.
	// +optional
	Message string `json:"message,omitempty"`
}

// ResolvedVolumeSnapshots records the concrete CSI VolumeSnapshot names and storage snapshot
// creation timestamp resolved when the quarantine Cluster started restoring.
type ResolvedVolumeSnapshots struct {
	// storage is the resolved PGDATA VolumeSnapshot name.
	// +optional
	Storage string `json:"storage,omitempty"`

	// walStorage is the resolved PG_WAL VolumeSnapshot name, when configured.
	// +optional
	WalStorage string `json:"walStorage,omitempty"`

	// tablespaceStorage maps PostgreSQL tablespace names to resolved VolumeSnapshot names.
	// +optional
	TablespaceStorage map[string]string `json:"tablespaceStorage,omitempty"`

	// creationTime is the CSI-reported status.creationTime of the resolved storage VolumeSnapshot.
	// +optional
	CreationTime *metav1.Time `json:"creationTime,omitempty"`
}

// RecoveryRunStatus defines the observed state of RecoveryRun.
type RecoveryRunStatus struct {
	// observedGeneration is the latest spec generation processed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// phase is the current state-machine phase.
	// +optional
	Phase RecoveryRunPhase `json:"phase,omitempty"`

	// clusterName is the deterministic name of the ephemeral quarantine CNPG Cluster.
	// +optional
	ClusterName string `json:"clusterName,omitempty"`

	// concurrencyGroup caches the policy concurrency group for fast queue checks.
	// +optional
	ConcurrencyGroup string `json:"concurrencyGroup,omitempty"`

	// queuedAt is when the RecoveryRun entered the Queued phase.
	// +optional
	QueuedAt *metav1.Time `json:"queuedAt,omitempty"`

	// recoveryStartedAt is when the RecoveryRun acquired a slot and started Restoring.
	// +optional
	RecoveryStartedAt *metav1.Time `json:"recoveryStartedAt,omitempty"`

	// effectiveTargetTime records the concrete UTC PITR target timestamp resolved from targetTimeOffset.
	// +optional
	EffectiveTargetTime *metav1.Time `json:"effectiveTargetTime,omitempty"`

	// volumeSnapshots records the concrete CSI VolumeSnapshot names and creationTime resolved for this run.
	// +optional
	VolumeSnapshots *ResolvedVolumeSnapshots `json:"volumeSnapshots,omitempty"`

	// recoveryCompletedAt is when the quarantine Cluster became healthy.
	// +optional
	RecoveryCompletedAt *metav1.Time `json:"recoveryCompletedAt,omitempty"`

	// verifyStartedAt is when the verification Job was created and Verifying began.
	// +optional
	VerifyStartedAt *metav1.Time `json:"verifyStartedAt,omitempty"`

	// verifyCompletedAt is when the verification Job completed.
	// +optional
	VerifyCompletedAt *metav1.Time `json:"verifyCompletedAt,omitempty"`

	// recoveryPointTime is the recovered Transaction, BaseBackup, or VolumeSnapshot status.creationTime timestamp.
	// +optional
	RecoveryPointTime *metav1.Time `json:"recoveryPointTime,omitempty"`

	// phaseStartedAt is when the current phase began.
	// +optional
	PhaseStartedAt *metav1.Time `json:"phaseStartedAt,omitempty"`

	// completedAt is when the RecoveryRun reached a terminal phase.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// retainUntil records when retained failed or forensic drill resources become eligible for cleanup.
	// +optional
	RetainUntil *metav1.Time `json:"retainUntil,omitempty"`

	// timings holds structured per-phase and total execution durations in seconds.
	// +optional
	Timings *PhaseTimings `json:"timings,omitempty"`

	// drill holds the structured DR verification result.
	// +optional
	Drill *DrillStatus `json:"drill,omitempty"`

	// terminalPhase records the target terminal phase while CleaningUp runs.
	// +kubebuilder:validation:Enum="";Succeeded;DrillOnlySucceeded;Failed
	// +optional
	TerminalPhase RecoveryRunPhase `json:"terminalPhase,omitempty"`

	// message is a sanitized top-level status message.
	// +optional
	Message string `json:"message,omitempty"`

	// conditions represent the current state of the RecoveryRun resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=recrun
// +kubebuilder:printcolumn:name="Policy",type=string,JSONPath=".spec.policyRef.name"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Drill",type=boolean,JSONPath=".status.drill.passed"
// +kubebuilder:printcolumn:name="RTO(s)",type=integer,JSONPath=".status.drill.rtoSeconds"
// +kubebuilder:printcolumn:name="RPO(s)",type=integer,JSONPath=".status.drill.rpoSeconds"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// RecoveryRun is the Schema for the recoveryruns API.
type RecoveryRun struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of RecoveryRun
	// +required
	Spec RecoveryRunSpec `json:"spec"`

	// status defines the observed state of RecoveryRun
	// +optional
	Status RecoveryRunStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// RecoveryRunList contains a list of RecoveryRun.
type RecoveryRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []RecoveryRun `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &RecoveryRun{}, &RecoveryRunList{})
		return nil
	})
}
