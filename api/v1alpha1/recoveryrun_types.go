package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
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
type RecoveryRunSpec struct {
	// policyRef references the RecoveryPolicy in the same namespace.
	// +required
	PolicyRef corev1.LocalObjectReference `json:"policyRef"`
}

// DrillStatus records the outcome of the DR restore verification phase.
// Messages must strictly contain sanitized metadata (no raw PII values or Postgres DETAIL).
type DrillStatus struct {
	// passed indicates whether recovery, RTO/RPO, amcheck, and assertions all passed.
	Passed bool `json:"passed"`

	// rtoSeconds is the recovery time from Cluster creation to healthy state in seconds.
	// +optional
	RTOSeconds *int64 `json:"rtoSeconds,omitempty"`

	// rpoSeconds is the technical RPO in seconds (nil if no transactions occurred after base backup).
	// +optional
	RPOSeconds *int64 `json:"rpoSeconds,omitempty"`

	// amcheckPassed indicates whether pg_amcheck passed (true if amcheck mode is none).
	// +optional
	AmcheckPassed *bool `json:"amcheckPassed,omitempty"`

	// assertionsPassed indicates whether all read-only SQL assertions passed.
	// +optional
	AssertionsPassed *bool `json:"assertionsPassed,omitempty"`

	// message is a sanitized summary (<= 4 KiB) without raw PII or Postgres DETAIL.
	// +optional
	Message string `json:"message,omitempty"`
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

	// recoveryCompletedAt is when the quarantine Cluster became healthy.
	// +optional
	RecoveryCompletedAt *metav1.Time `json:"recoveryCompletedAt,omitempty"`

	// recoveryPointTime is the last recovered transaction timestamp captured from CNPG recovery logs.
	// +optional
	RecoveryPointTime *metav1.Time `json:"recoveryPointTime,omitempty"`

	// phaseStartedAt is when the current phase began.
	// +optional
	PhaseStartedAt *metav1.Time `json:"phaseStartedAt,omitempty"`

	// completedAt is when the RecoveryRun reached a terminal phase.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// retainUntil records when retained failed drill resources become eligible for cleanup.
	// +optional
	RetainUntil *metav1.Time `json:"retainUntil,omitempty"`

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
