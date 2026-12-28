package v1alpha1

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ConcurrencyPolicy controls how concurrent RecoveryRuns for the same RecoveryPolicy are handled.
// +kubebuilder:validation:Enum=Forbid
type ConcurrencyPolicy string

const (
	// ForbidConcurrent prevents creating a new RecoveryRun while one is already active for this RecoveryPolicy.
	ForbidConcurrent ConcurrencyPolicy = "Forbid"
)

// AmcheckMode defines the pg_amcheck verification depth.
// +kubebuilder:validation:Enum=none;btree;heapallindexed
type AmcheckMode string

const (
	AmcheckModeNone           AmcheckMode = "none"
	AmcheckModeBtree          AmcheckMode = "btree"
	AmcheckModeHeapAllIndexed AmcheckMode = "heapallindexed"
)

// Default timeout durations.
const (
	DefaultQueueTimeout     = 12 * time.Hour
	DefaultRecoveryTimeout  = 30 * time.Minute
	DefaultVerifyTimeout    = 20 * time.Minute
	DefaultTotalTimeout     = 90 * time.Minute
	DefaultStatementTimeout = 30 * time.Second
)

// HistoryLimitSpec configures how many completed RecoveryRuns to retain per RecoveryPolicy.
type HistoryLimitSpec struct {
	// successful is the number of successful terminal RecoveryRuns to retain.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=0
	// +optional
	Successful *int32 `json:"successful,omitempty"`

	// failed is the number of failed terminal RecoveryRuns to retain.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=0
	// +optional
	Failed *int32 `json:"failed,omitempty"`
}

// BarmanObjectStoreSource is a convenience shorthand for the CloudNativePG barman-cloud CNPG-I plugin.
type BarmanObjectStoreSource struct {
	// objectStoreName is the name of the Read-Only ObjectStore CR in the quarantine namespace.
	// +kubebuilder:validation:MinLength=1
	// +required
	ObjectStoreName string `json:"objectStoreName"`

	// serverName is the server directory name inside the object store.
	// +kubebuilder:validation:MinLength=1
	// +required
	ServerName string `json:"serverName"`
}

// CNPGPluginSource configures an arbitrary CNPG-I backup plugin as the recovery source.
type CNPGPluginSource struct {
	// name is the CNPG-I plugin name (e.g. barman-cloud.cloudnative-pg.io).
	// +kubebuilder:validation:MinLength=1
	// +required
	Name string `json:"name"`

	// parameters are passed to externalClusters[].plugin.parameters.
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// RecoveryTargetSpec defines optional Point-In-Time Recovery (PITR) targets.
// +kubebuilder:validation:XValidation:rule="(has(self.targetTime) && size(self.targetTime) > 0 ? 1 : 0) + (has(self.targetTimeOffset) && size(self.targetTimeOffset) > 0 ? 1 : 0) + (has(self.targetLSN) && size(self.targetLSN) > 0 ? 1 : 0) + (has(self.targetName) && size(self.targetName) > 0 ? 1 : 0) + (has(self.targetXID) && size(self.targetXID) > 0 ? 1 : 0) <= 1",message="at most one of targetTime, targetTimeOffset, targetLSN, targetName, or targetXID may be specified"
// +kubebuilder:validation:XValidation:rule="!has(self.exclusive) || !self.exclusive || (has(self.targetTime) && size(self.targetTime) > 0) || (has(self.targetTimeOffset) && size(self.targetTimeOffset) > 0) || (has(self.targetLSN) && size(self.targetLSN) > 0) || (has(self.targetXID) && size(self.targetXID) > 0)",message="exclusive requires targetTime, targetTimeOffset, targetLSN, or targetXID"
type RecoveryTargetSpec struct {
	// backupID specifies an explicit backup ID to recover from.
	// +optional
	BackupID string `json:"backupID,omitempty"`

	// targetTime specifies the target recovery timestamp (RFC3339 or PostgreSQL timestamp).
	// +optional
	TargetTime string `json:"targetTime,omitempty"`

	// targetTimeOffset specifies a rolling lookback offset anchored to RecoveryRun.status.recoveryStartedAt
	// (e.g. "6h" or "25h" recovers to recoveryStartedAt minus targetTimeOffset).
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="targetTimeOffset must be a positive duration"
	// +optional
	TargetTimeOffset *metav1.Duration `json:"targetTimeOffset,omitempty"`

	// targetLSN specifies the target WAL LSN.
	// +optional
	TargetLSN string `json:"targetLSN,omitempty"`

	// targetName specifies a named restore point.
	// +optional
	TargetName string `json:"targetName,omitempty"`

	// targetXID specifies a transaction ID to recover up to.
	// +optional
	TargetXID string `json:"targetXID,omitempty"`

	// targetTLI specifies the target timeline ID.
	// +optional
	TargetTLI string `json:"targetTLI,omitempty"`

	// exclusive stops recovery just before the specified target when true.
	// +optional
	Exclusive *bool `json:"exclusive,omitempty"`
}

// VolumeSnapshotRef selects a CSI VolumeSnapshot in the quarantine namespace either
// by explicit resource name or dynamically by label selector (picking the newest
// snapshot with status.readyToUse == true).
// +kubebuilder:validation:XValidation:rule="(has(self.name) && size(self.name) > 0 ? 1 : 0) + (has(self.selector) ? 1 : 0) == 1",message="exactly one of name or selector must be specified"
// +kubebuilder:validation:XValidation:rule="!has(self.selector) || (has(self.selector.matchLabels) && size(self.selector.matchLabels) > 0) || (has(self.selector.matchExpressions) && size(self.selector.matchExpressions) > 0)",message="selector must specify at least one of matchLabels or matchExpressions"
type VolumeSnapshotRef struct {
	// name is the explicit VolumeSnapshot name in the quarantine namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// selector dynamically selects the newest readyToUse VolumeSnapshot matching
	// these labels in the quarantine namespace when a RecoveryRun starts restoring.
	// +optional
	Selector *metav1.LabelSelector `json:"selector,omitempty"`
}

// VolumeSnapshotsSource configures CSI VolumeSnapshot recovery for PGDATA and optional
// separate WAL or tablespace volumes. May be used standalone (pure cold snapshot restore)
// or combined with barmanObjectStore / plugin (hybrid snapshot + WAL catch-up).
type VolumeSnapshotsSource struct {
	// storage selects the PGDATA VolumeSnapshot.
	// +required
	Storage VolumeSnapshotRef `json:"storage"`

	// walStorage optionally selects a dedicated PG_WAL VolumeSnapshot (requires recovery.walStorageSize).
	// Omit for single-volume clusters or online hot snapshots where only PGDATA is snapshotted.
	// +optional
	WalStorage *VolumeSnapshotRef `json:"walStorage,omitempty"`

	// tablespaceStorage optionally maps PostgreSQL tablespace names to VolumeSnapshots
	// (each key must have a matching entry in recovery.tablespaces).
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	TablespaceStorage map[string]VolumeSnapshotRef `json:"tablespaceStorage,omitempty"`

	// groupByLabel optionally enforces that dynamically selected walStorage and tablespaceStorage
	// snapshots carry the same label value as the selected storage snapshot.
	// When omitted, cnpg.io/backupName is matched automatically whenever present on the storage snapshot.
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="size(self) == 0 || (size(self.trim()) > 0 && !self.matches(r'[\\x00-\\x1f\\x7f]'))",message="groupByLabel must be non-blank and free of control characters"
	// +optional
	GroupByLabel string `json:"groupByLabel,omitempty"`
}

// SourceSpec defines where the quarantine Cluster recovers production backups from.
// +kubebuilder:validation:XValidation:rule="!(has(self.barmanObjectStore) && has(self.plugin))",message="barmanObjectStore and plugin are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="has(self.barmanObjectStore) || has(self.plugin) || has(self.volumeSnapshots)",message="at least one of barmanObjectStore, plugin, or volumeSnapshots must be specified"
// +kubebuilder:validation:XValidation:rule="!has(self.recoveryTarget) || has(self.barmanObjectStore) || has(self.plugin)",message="recoveryTarget requires barmanObjectStore or plugin for WAL archive recovery"
type SourceSpec struct {
	// barmanObjectStore configures recovery from a CNPG-I barman-cloud ObjectStore.
	// +optional
	BarmanObjectStore *BarmanObjectStoreSource `json:"barmanObjectStore,omitempty"`

	// plugin configures recovery from any CNPG-I backup plugin.
	// +optional
	Plugin *CNPGPluginSource `json:"plugin,omitempty"`

	// volumeSnapshots configures recovery from CSI VolumeSnapshots in the quarantine namespace
	// (standalone cold snapshot restore, or combined with barmanObjectStore/plugin for WAL catch-up).
	// +optional
	VolumeSnapshots *VolumeSnapshotsSource `json:"volumeSnapshots,omitempty"`

	// recoveryTarget optionally constrains recovery to a specific PITR target.
	// +optional
	RecoveryTarget *RecoveryTargetSpec `json:"recoveryTarget,omitempty"`
}

// ExtensionSpec configures a CNPG ImageVolume extension (PostgreSQL 18+ and Kubernetes >= 1.33/1.35).
type ExtensionSpec struct {
	// name is the extension identifier.
	// +kubebuilder:validation:MinLength=1
	// +required
	Name string `json:"name"`

	// image is the OCI image reference containing the extension files.
	// +kubebuilder:validation:MinLength=1
	// +required
	Image string `json:"image"`

	// extensionControlPath lists relative paths to extension control files inside the image.
	// +optional
	ExtensionControlPath []string `json:"extensionControlPath,omitempty"`

	// dynamicLibraryPath lists relative paths to shared libraries inside the image.
	// +optional
	DynamicLibraryPath []string `json:"dynamicLibraryPath,omitempty"`

	// ldLibraryPath lists relative paths to system libraries inside the image.
	// +optional
	LdLibraryPath []string `json:"ldLibraryPath,omitempty"`
}

// TablespaceRecoverySpec configures PVC sizing and StorageClass for a PostgreSQL tablespace
// in the quarantine Cluster.
type TablespaceRecoverySpec struct {
	// name is the PostgreSQL tablespace name (must not start with reserved prefix pg_).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="size(self.trim()) > 0 && !self.startsWith('pg_') && !self.matches(r'[\\x00-\\x1f\\x7f]')",message="tablespace name must be non-blank, free of control characters, and must not start with reserved prefix pg_"
	// +required
	Name string `json:"name"`

	// storageSize is the PVC size for this tablespace in the quarantine Cluster.
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self > 0 : quantity(self).isGreaterThan(quantity('0'))",message="storageSize must be greater than zero"
	// +required
	StorageSize resource.Quantity `json:"storageSize"`

	// storageClassName optionally overrides recovery.storageClassName for this tablespace PVC.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
}

// RecoverySpec defines the ephemeral quarantine CNPG Cluster configuration.
type RecoverySpec struct {
	// imageName is the PostgreSQL container image. Must match production OS/glibc.
	// +kubebuilder:validation:MinLength=1
	// +required
	ImageName string `json:"imageName"`

	// storageSize is the PVC size for PGDATA in the quarantine Cluster.
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self > 0 : quantity(self).isGreaterThan(quantity('0'))",message="storageSize must be greater than zero"
	// +required
	StorageSize resource.Quantity `json:"storageSize"`

	// storageClassName is the StorageClass for the quarantine PVC.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// walStorageSize optionally configures a dedicated PG_WAL PVC size in the quarantine Cluster.
	// Required when source.volumeSnapshots.walStorage is specified or when production uses separate walStorage.
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self > 0 : quantity(self).isGreaterThan(quantity('0'))",message="walStorageSize must be greater than zero"
	// +optional
	WalStorageSize *resource.Quantity `json:"walStorageSize,omitempty"`

	// walStorageClassName optionally overrides storageClassName for the dedicated PG_WAL PVC.
	// +optional
	WalStorageClassName *string `json:"walStorageClassName,omitempty"`

	// tablespaces optionally configures dedicated PVCs for PostgreSQL tablespaces in the quarantine Cluster.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=12
	// +optional
	Tablespaces []TablespaceRecoverySpec `json:"tablespaces,omitempty"`

	// resources specifies compute requests and limits for the quarantine PostgreSQL pod.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitzero"`

	// nodeSelector constrains scheduling of the quarantine PostgreSQL pod.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// tolerations specifies scheduling tolerations for the quarantine PostgreSQL pod.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// imagePullSecrets lists Secret names in the quarantine namespace for pulling PostgreSQL and extension images.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// sharedPreloadLibraries passes Cluster.spec.postgresql.shared_preload_libraries.
	// +optional
	SharedPreloadLibraries []string `json:"sharedPreloadLibraries,omitempty"`

	// extensions passes CNPG postgresql.extensions (ImageVolume, PG 18+ only).
	// +optional
	Extensions []ExtensionSpec `json:"extensions,omitempty"`

	// postgresqlParameters passes additional PostgreSQL GUC parameters.
	// +optional
	PostgreSQLParameters map[string]string `json:"postgresqlParameters,omitempty"`

	// retainFailedFor optionally retains the ephemeral quarantine Cluster and verification Job
	// for post-mortem debugging after a failed RecoveryRun completes.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="retainFailedFor must be a non-negative duration"
	// +optional
	RetainFailedFor *metav1.Duration `json:"retainFailedFor,omitempty"`
}

// GetRetainFailedFor returns the configured retention duration for failed drills (0 if unset).
func (r RecoverySpec) GetRetainFailedFor() time.Duration {
	if r.RetainFailedFor != nil && r.RetainFailedFor.Duration > 0 {
		return r.RetainFailedFor.Duration
	}
	return 0
}

// AmcheckSpec configures pg_amcheck verification.
type AmcheckSpec struct {
	// mode selects verification depth: none, btree, or heapallindexed.
	// +kubebuilder:default="btree"
	// +optional
	Mode AmcheckMode `json:"mode,omitempty"`

	// jobs sets parallelism (--jobs) for pg_amcheck.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16
	// +optional
	Jobs int32 `json:"jobs,omitempty"`

	// excludeDatabases lists database names to skip during pg_amcheck.
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="excludeDatabases entries must be non-blank and free of control characters"
	// +optional
	ExcludeDatabases []string `json:"excludeDatabases,omitempty"`

	// includeSchemas restricts pg_amcheck to matching schemas (--schema=<pattern>).
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="includeSchemas entries must be non-blank and free of control characters"
	// +optional
	IncludeSchemas []string `json:"includeSchemas,omitempty"`

	// excludeSchemas skips matching schemas during pg_amcheck (--exclude-schema=<pattern>).
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="excludeSchemas entries must be non-blank and free of control characters"
	// +optional
	ExcludeSchemas []string `json:"excludeSchemas,omitempty"`

	// includeTables restricts pg_amcheck to matching relations (--table=<pattern>).
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="includeTables entries must be non-blank and free of control characters"
	// +optional
	IncludeTables []string `json:"includeTables,omitempty"`

	// excludeTables skips matching relations during pg_amcheck (--exclude-table=<pattern>).
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="excludeTables entries must be non-blank and free of control characters"
	// +optional
	ExcludeTables []string `json:"excludeTables,omitempty"`
}

// SchemaCheckSpec configures optional pg_dump --schema-only catalog verification.
type SchemaCheckSpec struct {
	// enabled toggles pg_dump --schema-only verification across non-template connectable databases.
	// +kubebuilder:default=false
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// excludeDatabases lists database names to skip during schema verification.
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="excludeDatabases entries must be non-blank and free of control characters"
	// +optional
	ExcludeDatabases []string `json:"excludeDatabases,omitempty"`
}

// IsEnabled reports whether schemaCheck is configured and enabled.
func (s *SchemaCheckSpec) IsEnabled() bool {
	return s != nil && s.Enabled
}

// ExpectedExtensionSpec verifies that required PostgreSQL extensions exist in a database.
type ExpectedExtensionSpec struct {
	// database is the target database name to inspect.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="size(self.trim()) > 0 && !self.matches(r'[\\x00-\\x1f\\x7f]')",message="database must be non-blank and free of control characters"
	// +required
	Database string `json:"database"`

	// names lists extension names that must exist in pg_extension.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="extension names must be non-blank and free of control characters"
	// +required
	Names []string `json:"names"`
}

// HealthChecksSpec configures built-in read-only PostgreSQL health verification presets.
type HealthChecksSpec struct {
	// invalidIndexes fails verification if any user-schema index has pg_index.indisvalid = false
	// across non-template, non-excluded databases.
	// +kubebuilder:default=false
	// +optional
	InvalidIndexes bool `json:"invalidIndexes,omitempty"`

	// dataChecksums fails verification if SHOW data_checksums does not return "on".
	// +kubebuilder:default=false
	// +optional
	DataChecksums bool `json:"dataChecksums,omitempty"`

	// excludeDatabases lists database names to skip during cluster-wide presets such as invalidIndexes.
	// +kubebuilder:validation:MaxItems=128
	// +kubebuilder:validation:items:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="self.all(s, size(s.trim()) > 0 && !s.matches(r'[\\x00-\\x1f\\x7f]'))",message="excludeDatabases entries must be non-blank and free of control characters"
	// +optional
	ExcludeDatabases []string `json:"excludeDatabases,omitempty"`

	// expectedExtensions verifies that required extensions are installed in target databases.
	// +listType=map
	// +listMapKey=database
	// +kubebuilder:validation:MaxItems=64
	// +optional
	ExpectedExtensions []ExpectedExtensionSpec `json:"expectedExtensions,omitempty"`
}

// IsEnabled reports whether at least one built-in health check preset is enabled.
func (h *HealthChecksSpec) IsEnabled() bool {
	if h == nil {
		return false
	}
	return h.InvalidIndexes || h.DataChecksums || len(h.ExpectedExtensions) > 0
}

// SQLAssertion defines a fail-closed read-only SQL check returning exactly 1 row x 1 boolean == true.
type SQLAssertion struct {
	// name uniquely identifies this assertion in status reports.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	Name string `json:"name"`

	// database is the target database name to execute the query against.
	// +kubebuilder:validation:MinLength=1
	// +required
	Database string `json:"database"`

	// query must return exactly 1 row with 1 non-null boolean column equal to true.
	// Each assertion runs in its own READ ONLY transaction with verify.statementTimeout
	// (default 30s) against a cold post-recovery cache. Prefer O(1) checks such as
	// "SELECT EXISTS (SELECT 1 FROM schema.table)" over "SELECT count(*) > 0",
	// schema-qualify table names, and wrap aggregates with COALESCE(..., false).
	// +kubebuilder:validation:MinLength=1
	// +required
	Query string `json:"query"`

	// statementTimeout optionally overrides verify.statementTimeout for this assertion (1ms..24h).
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1ms') && duration(self) <= duration('24h')",message="statementTimeout must be between 1ms and 24h"
	// +optional
	StatementTimeout *metav1.Duration `json:"statementTimeout,omitempty"`
}

// VerifySpec configures restore verification checks.
type VerifySpec struct {
	// enabled toggles verification checks.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// rtoThreshold is the maximum acceptable recovery time objective.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="rtoThreshold must be a positive duration"
	// +optional
	RTOThreshold *metav1.Duration `json:"rtoThreshold,omitempty"`

	// rpoThreshold is the maximum acceptable technical recovery point objective.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="rpoThreshold must be a positive duration"
	// +optional
	RPOThreshold *metav1.Duration `json:"rpoThreshold,omitempty"`

	// requireRPO fails verification when no recoveryPointTime can be extracted from recovery logs
	// (e.g. quiet databases with no WAL activity after base backup).
	// +kubebuilder:default=false
	// +optional
	RequireRPO bool `json:"requireRPO,omitempty"`

	// statementTimeout sets the default PostgreSQL statement_timeout for read-only SQL assertions
	// and built-in health checks (defaults to 30s; must be between 1ms and 24h).
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1ms') && duration(self) <= duration('24h')",message="statementTimeout must be between 1ms and 24h"
	// +optional
	StatementTimeout *metav1.Duration `json:"statementTimeout,omitempty"`

	// amcheck configures pg_amcheck index/heap verification.
	// +kubebuilder:default={}
	// +optional
	Amcheck AmcheckSpec `json:"amcheck,omitzero"`

	// schemaCheck configures optional pg_dump --schema-only catalog verification.
	// +optional
	SchemaCheck *SchemaCheckSpec `json:"schemaCheck,omitempty"`

	// healthChecks configures optional built-in read-only PostgreSQL health presets.
	// +optional
	HealthChecks *HealthChecksSpec `json:"healthChecks,omitempty"`

	// assertions lists read-only SQL assertions evaluated after recovery.
	// +listType=map
	// +listMapKey=name
	// +optional
	Assertions []SQLAssertion `json:"assertions,omitempty"`

	// resources specifies compute requests and limits for the verification worker container.
	// Defaults to requests (50m CPU, 64Mi memory) and limits (500m CPU, 256Mi memory) when unset.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitzero"`

	// nodeSelector constrains scheduling of the verification Job pod.
	// Falls back to recovery.nodeSelector when unset.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// tolerations specifies scheduling tolerations for the verification Job pod.
	// Falls back to recovery.tolerations when unset.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// GetStatementTimeout returns the effective SQL statement_timeout (defaults to 30s).
func (v VerifySpec) GetStatementTimeout() time.Duration {
	if v.StatementTimeout != nil && v.StatementTimeout.Duration > 0 {
		return v.StatementTimeout.Duration
	}
	return DefaultStatementTimeout
}

// IsEnabled returns whether verification is enabled (defaults to true).
func (v VerifySpec) IsEnabled() bool {
	if v.Enabled == nil {
		return true
	}
	return *v.Enabled
}

// GetAmcheckMode returns the effective pg_amcheck mode (defaults to btree).
func (v VerifySpec) GetAmcheckMode() AmcheckMode {
	if v.Amcheck.Mode == "" {
		return AmcheckModeBtree
	}
	return v.Amcheck.Mode
}

// GetAmcheckJobs returns the effective pg_amcheck parallelism (defaults to 2).
func (v VerifySpec) GetAmcheckJobs() int32 {
	if v.Amcheck.Jobs <= 0 {
		return 2
	}
	return v.Amcheck.Jobs
}

// TimeoutsSpec defines per-phase and total execution timeouts for a RecoveryRun.
// +kubebuilder:validation:XValidation:rule="(!has(self.total) || !has(self.recovery) || duration(self.total) >= duration(self.recovery)) && (!has(self.total) || !has(self.verify) || duration(self.total) >= duration(self.verify))",message="total timeout must be greater than or equal to recovery and verify timeouts"
type TimeoutsSpec struct {
	// queue is the maximum time a RecoveryRun may wait in Queued state (excluded from total).
	// +kubebuilder:default="12h"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="queue timeout must be a positive duration"
	// +optional
	Queue *metav1.Duration `json:"queue,omitempty"`

	// recovery is the maximum time for Restoring phase.
	// +kubebuilder:default="30m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="recovery timeout must be a positive duration"
	// +optional
	Recovery *metav1.Duration `json:"recovery,omitempty"`

	// verify is the maximum time for Verifying phase.
	// +kubebuilder:default="20m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="verify timeout must be a positive duration"
	// +optional
	Verify *metav1.Duration `json:"verify,omitempty"`

	// total is the maximum execution time measured from recoveryStartedAt (excludes Queued wait).
	// +kubebuilder:default="90m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="total timeout must be a positive duration"
	// +optional
	Total *metav1.Duration `json:"total,omitempty"`
}

func (t TimeoutsSpec) GetQueueTimeout() time.Duration {
	if t.Queue != nil && t.Queue.Duration > 0 {
		return t.Queue.Duration
	}
	return DefaultQueueTimeout
}

func (t TimeoutsSpec) GetRecoveryTimeout() time.Duration {
	if t.Recovery != nil && t.Recovery.Duration > 0 {
		return t.Recovery.Duration
	}
	return DefaultRecoveryTimeout
}

func (t TimeoutsSpec) GetVerifyTimeout() time.Duration {
	if t.Verify != nil && t.Verify.Duration > 0 {
		return t.Verify.Duration
	}
	return DefaultVerifyTimeout
}

func (t TimeoutsSpec) GetTotalTimeout() time.Duration {
	if t.Total != nil && t.Total.Duration > 0 {
		return t.Total.Duration
	}
	return DefaultTotalTimeout
}

// RecoveryPolicySpec defines the desired state of RecoveryPolicy.
// +kubebuilder:validation:XValidation:rule="!has(self.source.volumeSnapshots) || !has(self.source.volumeSnapshots.walStorage) || has(self.recovery.walStorageSize)",message="recovery.walStorageSize is required when source.volumeSnapshots.walStorage is specified"
// +kubebuilder:validation:XValidation:rule="!has(self.source.volumeSnapshots) || !has(self.source.volumeSnapshots.tablespaceStorage) || self.source.volumeSnapshots.tablespaceStorage.all(k, has(self.recovery.tablespaces) && self.recovery.tablespaces.exists(t, t.name == k))",message="every tablespace in source.volumeSnapshots.tablespaceStorage must be configured in recovery.tablespaces"
type RecoveryPolicySpec struct {
	// schedule is a standard 5-field cron expression (UTC) for triggering RecoveryRuns.
	// +kubebuilder:validation:MinLength=1
	// +required
	Schedule string `json:"schedule"`

	// suspend stops creating new scheduled RecoveryRuns without cancelling active or queued runs.
	// +kubebuilder:default=false
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// concurrencyPolicy controls concurrent RecoveryRuns for this RecoveryPolicy.
	// +kubebuilder:default="Forbid"
	// +optional
	ConcurrencyPolicy ConcurrencyPolicy `json:"concurrencyPolicy,omitempty"`

	// concurrencyGroup optionally serializes RecoveryRuns across policies that share the same non-empty group name
	// (at most one executing run per group, within global --max-concurrent). When empty, runs are only limited by
	// global --max-concurrent.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	ConcurrencyGroup string `json:"concurrencyGroup,omitempty"`

	// historyLimit controls retention of completed RecoveryRuns.
	// +kubebuilder:default={}
	// +optional
	HistoryLimit HistoryLimitSpec `json:"historyLimit,omitzero"`

	// source defines the production backup source in read-only mode.
	// +required
	Source SourceSpec `json:"source"`

	// recovery defines the ephemeral quarantine CNPG Cluster configuration.
	// +required
	Recovery RecoverySpec `json:"recovery"`

	// verify defines DR verification checks (RTO/RPO, pg_amcheck, SQL assertions).
	// +kubebuilder:default={}
	// +optional
	Verify VerifySpec `json:"verify,omitzero"`

	// timeouts defines queue, per-phase, and total execution timeouts.
	// +kubebuilder:default={}
	// +optional
	Timeouts TimeoutsSpec `json:"timeouts,omitzero"`
}

// GetSuccessfulHistoryLimit returns the number of successful runs to retain (defaults to 5).
func (h HistoryLimitSpec) GetSuccessfulHistoryLimit() int32 {
	if h.Successful == nil {
		return 5
	}
	return *h.Successful
}

// GetFailedHistoryLimit returns the number of failed runs to retain (defaults to 5).
func (h HistoryLimitSpec) GetFailedHistoryLimit() int32 {
	if h.Failed == nil {
		return 5
	}
	return *h.Failed
}

// DrillSummary stores the latest DR drill result on RecoveryPolicy.status for Prometheus metrics.
type DrillSummary struct {
	// runName is the RecoveryRun that produced this summary.
	// +optional
	RunName string `json:"runName,omitempty"`

	// passed indicates whether the latest drill passed all checks.
	Passed bool `json:"passed"`

	// completedAt is when the drill completed.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// lastSuccessAt is when the last successful drill completed.
	// +optional
	LastSuccessAt *metav1.Time `json:"lastSuccessAt,omitempty"`

	// rtoSeconds is the measured recovery time in seconds.
	// +optional
	RTOSeconds *int64 `json:"rtoSeconds,omitempty"`

	// rpoSeconds is the measured technical RPO in seconds (nil if no Transaction, BaseBackup, or VolumeSnapshot status.creationTime timestamp is available).
	// +optional
	RPOSeconds *int64 `json:"rpoSeconds,omitempty"`

	// rpoSource identifies whether rpoSeconds came from a recovered Transaction, BaseBackup metadata, or VolumeSnapshot status.creationTime.
	// +optional
	RPOSource RPOSource `json:"rpoSource,omitempty"`

	// message is a sanitized summary without raw PII or Postgres DETAIL.
	// +optional
	Message string `json:"message,omitempty"`
}

// RecoveryPolicyStatus defines the observed state of RecoveryPolicy.
type RecoveryPolicyStatus struct {
	// observedGeneration is the latest spec generation processed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// lastScheduledTime is the last time a cron RecoveryRun was scheduled.
	// +optional
	LastScheduledTime *metav1.Time `json:"lastScheduledTime,omitempty"`

	// nextScheduleTime is the next upcoming UTC cron execution time when active and valid.
	// +optional
	NextScheduleTime *metav1.Time `json:"nextScheduleTime,omitempty"`

	// lastDrill holds the latest completed drill summary (source of truth for Prometheus collector).
	// +optional
	LastDrill *DrillSummary `json:"lastDrill,omitempty"`

	// conditions represent the current state of the RecoveryPolicy resource.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=recpol
// +kubebuilder:printcolumn:name="Schedule",type=string,JSONPath=".spec.schedule"
// +kubebuilder:printcolumn:name="Suspend",type=boolean,JSONPath=".spec.suspend"
// +kubebuilder:printcolumn:name="Drill",type=boolean,JSONPath=".status.lastDrill.passed"
// +kubebuilder:printcolumn:name="RTO(s)",type=integer,JSONPath=".status.lastDrill.rtoSeconds"
// +kubebuilder:printcolumn:name="RPO(s)",type=integer,JSONPath=".status.lastDrill.rpoSeconds"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// RecoveryPolicy is the Schema for the recoverypolicies API.
type RecoveryPolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of RecoveryPolicy
	// +required
	Spec RecoveryPolicySpec `json:"spec"`

	// status defines the observed state of RecoveryPolicy
	// +optional
	Status RecoveryPolicyStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// RecoveryPolicyList contains a list of RecoveryPolicy.
type RecoveryPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []RecoveryPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &RecoveryPolicy{}, &RecoveryPolicyList{})
		return nil
	})
}
