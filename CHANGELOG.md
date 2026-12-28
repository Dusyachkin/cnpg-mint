# Changelog

All notable changes to **cnpg-mint** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.3] - 2026-12-28

> [!IMPORTANT]
> **Upgrade Notes (`v0.2.2` -> `v0.2.3`)**
> - Apply the updated CRDs with Server-Side Apply before upgrading the Helm release:
>   ```bash
>   helm show crds oci://ghcr.io/dusyachkin/charts/cnpg-mint --version 0.2.3 \
>     | kubectl apply --server-side --force-conflicts -f -
>   ```
> - **Single multi-source ArgoCD `Application`:** Do not bump `targetRevision: 0.2.3` and adopt new `v0.2.3` CRD fields (`targetTimeOffset`, `volumeSnapshots`, `walStorageSize`, `tablespaces`) in the same Git commit — sync the chart/CRDs first (two-step commit) or pre-apply the CRDs via `kubectl apply --server-side --force-conflicts` to avoid `ComparisonError: field not declared in schema`.
> - **Namespace-scoped `VolumeSnapshot` RBAC:** The quarantine manager `Role` adds read-only `get` and `list` verbs on `snapshot.storage.k8s.io/volumesnapshots` (no `ClusterRole` permissions on `volumesnapshots`, `volumesnapshotcontents`, or `secrets`).
> - All existing `v0.2.x` `RecoveryPolicy` and `RecoveryRun` resources remain 100% backward-compatible.

### Added

- Rolling Point-In-Time Recovery (PITR) drill target `recoveryTarget.targetTimeOffset` (`metav1.Duration > 0s`, mutually exclusive with `targetTime`, `targetLSN`, `targetName`, and `targetXID`, and combinable with `backupID` and `exclusive`) anchored idempotently to `RecoveryRun.status.recoveryStartedAt` and persisted in `RecoveryRun.status.effectiveTargetTime` without granting `cnpg-mint` S3 credentials.
- Pure cold and hybrid CSI `VolumeSnapshot` recovery sources (`RecoveryPolicy.spec.source.volumeSnapshots` and immutable `RecoveryRun.spec.volumeSnapshots` overrides): supports static `name` and dynamic label `selector` (`status.readyToUse == true`, newest-first by CSI `status.creationTime`) via uncached `APIReader` with automatic `cnpg.io/backupName` and configurable `groupByLabel` multi-volume consistency pairing across `storage`, `walStorage`, and `tablespaceStorage`, recorded in `RecoveryRun.status.volumeSnapshots`.
- Dedicated WAL and PostgreSQL tablespace PVC sizing on `RecoveryPolicy.spec.recovery` (`walStorageSize`, `walStorageClassName`, and `tablespaces[]`) with cross-field CEL `XValidation` rules supporting both multi-volume cold CSI snapshots and CloudNativePG online hot `PG_DATA` snapshots with separate `walStorage`.
- Third-tier `VolumeSnapshot` RPO fallback (`rpoSource: VolumeSnapshot`) deriving `recoveryPointTime` and `rpoSeconds` from CSI-reported `VolumeSnapshot.status.creationTime` for pure cold CSI snapshot policies without WAL archive logs or `backup_label.old`.
- Strictly namespace-scoped read-only RBAC permission (`verbs: [get, list]` on `snapshot.storage.k8s.io/volumesnapshots`) in the quarantine manager `Role` across Kustomize and Helm manifests (with zero `ClusterRole` permissions on `volumesnapshots`, `volumesnapshotcontents`, or `secrets`).
- Ready-to-use manifests for pure cold CSI `VolumeSnapshot` drills ([examples/volumesnapshot/pure-csi-snapshot-policy.yaml](examples/volumesnapshot/pure-csi-snapshot-policy.yaml)), hybrid CSI `VolumeSnapshot` + `barmanObjectStore` WAL catch-up ([examples/volumesnapshot/hybrid-csi-snapshot-wal-policy.yaml](examples/volumesnapshot/hybrid-csi-snapshot-wal-policy.yaml)), and `pgBackRest` (`pgbackrest.cnpg.opera.com`) / generic CNPG-I plugins ([examples/plugins/pgbackrest-policy.yaml](examples/plugins/pgbackrest-policy.yaml)), validated in chart tests.

### Changed

- Anchored technical RPO calculations (`Transaction`, `BaseBackup`, and `VolumeSnapshot` tiers) to `RecoveryRun.status.effectiveTargetTime` when `targetTimeOffset` is active (falling back to `recoveryStartedAt`), enforcing `rpoThreshold` / `requireRPO` and updating `RecoveryPolicy.status.lastDrill` and `cnpg_mint_drill_*` SLA metrics for scheduled rolling PITR policies while keeping `RecoveryRun.spec.{recoveryTarget,volumeSnapshots}` overrides SLA-isolated.
- Generalized `SourceSpec` CEL `XValidation` rules to allow standalone `volumeSnapshots`, standalone `barmanObjectStore` / `plugin`, and hybrid `volumeSnapshots` + `barmanObjectStore` / `plugin` topologies (requiring `barmanObjectStore` or `plugin` whenever `recoveryTarget` is set).

## [0.2.2] - 2026-12-28

> [!NOTE]
> **Upgrade Notes (`v0.2.1` -> `v0.2.2`)**
> - `v0.2.2` introduces no CRD schema changes and is a drop-in Helm/manifest upgrade (`helm upgrade --install ... --version 0.2.2`).
> - Verification worker `Job` pods now omit hardcoded `runAsUser`/`runAsGroup`/`fsGroup` IDs in `PodSecurityContext` for OpenShift `restricted-v2` SCC compatibility while continuing to run as numeric `USER 65532:65532` under Kubernetes Pod Security Standards `restricted`.

### Added

- OpenShift `restricted-v2` SCC compatibility out of the box: configurable `quarantineNetworkPolicies.dnsPorts` (default `[53]`, supporting `[53, 5353]` for OpenShift `openshift-dns` CoreDNS post-DNAT pods), `root:x:0` group entry in `cnpg-mint-worker`, Helm chart unit tests, and OpenShift deployment documentation.
- Two-tier Kind E2E test suite:
  - Fast PR CI suite (`make test-e2e`) verifying `RecoveryPolicy` and `RecoveryRun` reconciliation, real `cnpg-mint-worker` execution over TLS (`pg_amcheck`, `pg_dump --schema-only`, `healthChecks`, read-only SQL assertions, and `backup_label.old` `BaseBackup` RPO fallback), arbitrary OpenShift-style UID (`1000700000:0`) execution, `:8443/metrics` SLA gauges/counters, and finalizer cleanup.
  - Full DR stack E2E suite (`make test-e2e-full` and `workflow_dispatch` `full_dr` in `.github/workflows/test-e2e.yml`) exercising end-to-end CloudNativePG + `plugin-barman-cloud` backup to in-cluster S3, post-backup WAL archiving, and quarantine restore + verification using strictly read-only S3 credentials (`rpoSource: Transaction`).
- `e2e` build tag enforcement in `.golangci.yml`, `.github/pull_request_template.md`, Apache-2.0 boilerplate header in `hack/boilerplate.go.txt`, and sanitized multi-database quarantine output examples in `README.md`.

### Changed

- Removed hardcoded `runAsUser`, `runAsGroup`, and `FSGroup` (`65532`) from verification worker `Job` `PodSecurityContext` in `internal/cnpg` so OpenShift `restricted-v2` (`MustRunAsRange`) admission assigns project-scoped arbitrary UIDs without custom SCC bindings.
- Updated `make deploy` to inject `--worker-image=${WORKER_IMG}` into the controller-manager `Deployment` matching `make build-installer`.

### Fixed

- Templated `metrics.prometheusRule.staleGraceSeconds` into the Helm Grafana dashboard `ConfigMap` `Overdue Drills` panel threshold and documented multi-source ArgoCD CRD upgrade sequencing ([#23](https://github.com/Dusyachkin/cnpg-mint/pull/23)).

## [0.2.1] - 2026-12-18

> [!IMPORTANT]
> **Upgrade Notes (`v0.2.0` -> `v0.2.1`)**
> - Apply the updated CRDs with Server-Side Apply before upgrading the Helm release:
>   ```bash
>   helm show crds oci://ghcr.io/dusyachkin/charts/cnpg-mint --version 0.2.1 \
>     | kubectl apply --server-side --force-conflicts -f -
>   ```
> - All existing `v0.2.0` `RecoveryPolicy` and `RecoveryRun` resources remain 100% backward-compatible. New verification checks (`schemaCheck`, `healthChecks`, `amcheck` schema/table filters) and the Helm Grafana dashboard (`metrics.grafanaDashboard.enabled`) are opt-in and disabled by default.

### Added

- Configurable `spec.verify.statementTimeout` (`1ms..24h`, default `30s`) and optional per-assertion `spec.verify.assertions[].statementTimeout` override with CEL validation and fail-closed enforcement across all SQL verification stages.
- Scale-ready `pg_amcheck` schema and table filters (`includeSchemas`, `excludeSchemas`, `includeTables`, `excludeTables`) with bounded CEL validation (`maxItems`, `maxLength`, non-blank, control-character rejection) and sanitized relation failure diagnostics (`btree index`, `gin index`, `heap table` headers extracted from bounded `64 KiB` output).
- Optional `pg_dump --schema-only` catalog verification (`spec.verify.schemaCheck`) across non-template connectable databases with libpq conninfo escaping (`--dbname=dbname='...'`), `Stdout = io.Discard`, and `/usr/bin/pg_dump` shipped in the shell-less `FROM scratch` `cnpg-mint-worker` image (`zlib`, `lz4-libs`, `zstd-libs`).
- Opt-in built-in read-only PostgreSQL health presets (`spec.verify.healthChecks`: `dataChecksums`, `invalidIndexes`, `expectedExtensions`) executed in `BEGIN TRANSACTION READ ONLY` prior to `pg_amcheck --install-missing`, persisted in `RecoveryRun.status.drill` (`healthChecksPassed`, `healthChecks[]`, `schemaCheckPassed`, `schemaCheckDurationMillis`).
- Structured JSON `log/slog` stdout logging in `cnpg-mint-worker` covering every verification stage with durations, SQLSTATEs, and sanitized relation names (never raw row values or Postgres `DETAIL`).
- Pre-built Grafana dashboard ([examples/monitoring/grafana-dashboard.json](examples/monitoring/grafana-dashboard.json)) and opt-in Helm `ConfigMap` (`metrics.grafanaDashboard.enabled`, default `grafana_dashboard: "1"` sidecar label) synced via `make helm-sync-dashboard`.

### Security

- Extended `stripSensitiveLines` in `cnpg-mint-worker` to strip PostgreSQL 12+ client-prefixed `detail:`, `hint:`, and `context:` lines (e.g. `pg_dump: detail:`, `pg_amcheck: detail:`) and bounded `DefaultExec` stderr capture to `64 KiB`.
- Balanced `/dev/termination-log` (`<= 3500` bytes) packing so passed `healthChecks` never starve failed `assertions` or wipe the top-level diagnostic message.

## [0.2.0] - 2026-12-17

> [!IMPORTANT]
> **Upgrade Notes (`v0.1.5` -> `v0.2.0`)**
> - Apply the updated CRDs with Server-Side Apply before upgrading the Helm release:
>   ```bash
>   helm show crds oci://ghcr.io/dusyachkin/charts/cnpg-mint --version 0.2.0 \
>     | kubectl apply --server-side --force-conflicts -f -
>   ```
> - All existing `v0.1.x` `RecoveryPolicy` and `RecoveryRun` resources remain backward-compatible.
> - `CnpgMintDrillStale` now evaluates dynamic `cnpg_mint_policy_next_due_timestamp_seconds` + `metrics.prometheusRule.staleGraceSeconds` (`43200s` / `12h` default), preserving `staleThresholdSeconds` as a fallback.

### Security

- Disabled `enableSuperuserAccess` on ephemeral quarantine CloudNativePG `Cluster` resources when `RecoveryRun.spec.skipVerify` is `true` so verification-skipped forensic runs never mint unnecessary superuser password `Secret`s in etcd.

### Added

- On-demand forensics and Point-In-Time Recovery (PITR) overrides on `RecoveryRun.spec` (`recoveryTarget`, `skipVerify`, `keepClusterFor`) with immutable CEL `XValidation` rules and automatic isolation from `RecoveryPolicy.status.lastDrill` and `cnpg_mint_drill_*` SLA gauges.
- Base-backup RPO fallback (`SELECT pg_read_file('backup_label.old', 0, 8192, true)` in `cnpg-mint-worker` and `rpo.ParseBackupLabelTimestamp`) for idle databases with zero post-backup transactions, plus `rpoSource` (`Transaction` | `BaseBackup`) on `RecoveryRun.status.drill` and `RecoveryPolicy.status.lastDrill`.
- Dynamic cron schedule observability: `RecoveryPolicy.status.nextScheduleTime` and Prometheus gauges `cnpg_mint_policy_expected_interval_seconds`, `cnpg_mint_policy_next_schedule_timestamp_seconds`, and `cnpg_mint_policy_next_due_timestamp_seconds` (anchored against calendar month-length drift across `28–31d` monthly schedules).
- Native `events.k8s.io/v1` Kubernetes `Events` across `RecoveryPolicy`, `RecoveryRun`, and `Reaper` lifecycle transitions (`RunScheduled`, `ScheduleSkipped`, `InvalidSchedule`, `PolicySuspended`, `PolicyResumed`, `Queued`, `RecoveryStarted`, `RecoveryCompleted`, `VerificationStarted`, `RunTimedOut`, `DrillSucceeded`, `DrillFailed`, `RetentionExpired`) with namespace-scoped `events` RBAC permissions.
- Structured phase execution durations (`RecoveryRun.status.timings`, `verifyStartedAt`, `verifyCompletedAt`) and sanitized per-assertion execution outcomes/timings (`status.drill.assertions[]`, `amcheckDurationMillis`) with failed-first `/dev/termination-log` size bounding (`<= 3500` bytes).
- `metrics.prometheusRule.staleGraceSeconds` Helm chart value (`43200` / `12h` default) and cold-cache SQL assertion guidance (`30s` `statement_timeout`, `O(1)` `EXISTS` queries).

### Changed

- Updated `CnpgMintDrillStale` alert in Helm and example `PrometheusRule` manifests to compare elapsed time past `cnpg_mint_policy_next_due_timestamp_seconds` against `staleGraceSeconds` (with legacy `staleThresholdSeconds` fallback).
- Skipped live `rpoThreshold` and `requireRPO` checks when an explicit `RecoveryRun.spec.recoveryTarget` override is set so historical PITR runs with verification enabled still enforce `pg_amcheck`, SQL assertions, and `rtoThreshold`.
- Protected retained `Succeeded` and `Failed` `RecoveryRun` objects (`now < status.retainUntil`) from premature `pruneHistory` deletion and separated override vs scheduled history pruning buckets.

## [0.1.5] - 2026-12-14

> [!IMPORTANT]
> **Upgrade Notes (`v0.1.4` -> `v0.1.5`)**
> - Apply the updated CRDs with Server-Side Apply before upgrading the Helm release:
>   ```bash
>   helm show crds oci://ghcr.io/dusyachkin/charts/cnpg-mint --version 0.1.5 \
>     | kubectl apply --server-side --force-conflicts -f -
>   ```
> - `controller.watchNamespaces` was removed from Helm chart values. Each operator deployment now watches strictly its own quarantine namespace (`.Release.Namespace` via `WATCH_NAMESPACE`).
> - Canonical terminal success phase is now `Succeeded` (`DrillOnlySucceeded` remains accepted and prunable for existing `RecoveryRun` objects in etcd).

### Security

- Restricted `RecoveryPolicy` RBAC permissions to `get;list;watch` (plus `recoverypolicies/finalizers: update` and `recoverypolicies/status`), removing unused `create;delete;patch;update` privileges in both Kustomize and Helm manifests.
- Disabled `enableSuperuserAccess` on ephemeral quarantine CloudNativePG `Cluster` resources when `spec.verify.enabled` is `false`.
- Enforced strict single-namespace `WATCH_NAMESPACE` validation (single valid DNS-1123 namespace label; comma-separated lists rejected).

### Added

- `spec.verify.requireRPO` boolean field (default `false`) to fail drills closed when PostgreSQL recovery logs contain no transaction recovery timestamp on idle databases.
- CEL `XValidation` rules on `RecoveryPolicy` and `RecoveryRun`: immutable `spec.policyRef`, `recoveryTarget` mutual exclusion and `exclusive` prerequisite, positive `spec.recovery.storageSize`, and `timeouts.total >= recovery` / `timeouts.total >= verify`.
- Policy-level Prometheus gauges (`cnpg_mint_policy_schedule_valid`, `cnpg_mint_policy_suspended`, `cnpg_mint_policy_created_timestamp_seconds`), `CnpgMintScheduleInvalid` alert, and `CnpgMintDrillStale` coverage for active policies that have never completed a successful drill.
- Blocking `verify` gate job (`make lint-config`, `make lint`, `make test`, CRD sync check, `helm lint`) in `.github/workflows/release.yml` prior to publishing images or charts.

### Changed

- Renamed the canonical terminal success phase of `RecoveryRun` to `Succeeded` while preserving read, pruning, and metrics compatibility with existing `DrillOnlySucceeded` objects.
- Measured RPO against `RecoveryStartedAt` (`max(0, RecoveryStartedAt - RecoveryPointTime)`) instead of wall-clock post-restore completion time so large base-backup restore durations no longer inflate RPO.
- Updated `quarantineNetworkPolicies` defaults to allow Kubernetes API server ports `[443, 6443]` and Prometheus `metricsIngress` on the resolved metrics port (retaining legacy `kubeApiServer.port` and `metricsIngressNamespaceSelector` fallbacks).
- Aligned static Kustomize manifests (`config/default`, `dist/install.yaml`) to `cnpg-mint-quarantine` and declared container port `8443` on the manager Deployment.

### Removed

- `controller.watchNamespaces` Helm value in favor of strict `1 operator = 1 quarantine namespace` isolation.

### Fixed

- Replaced `bufio.Scanner` in `internal/rpo` with a streaming `bufio.Reader` parser (`1 MiB` line buffer cap) so log lines longer than `64 KiB` no longer abort RPO extraction.
- Deferred CNPG `full-recovery` pod log streaming until container termination, bounded log reads (`TailLines=5000`, `LimitBytes=4MiB`), persisted early `full-recovery` log-read outcomes across pod GC (eliminating repeated `4 MiB` re-streaming on idle databases), and failed closed whenever log streaming errors occur and `rpoThreshold` or `requireRPO` is configured.
- Enforced fail-closed verification worker result parsing (missing, empty, or malformed termination logs and failed `/dev/termination-log` writes now fail the drill instead of succeeding when the container exits `0`), added per-attempt `pgx` readiness/connect timeouts and `SQLSTATE`-only connection error sanitization in `DefaultWaitReady`, and isolated `Rollback`/`Close` cleanup contexts from `SIGTERM` cancellation.
- Executed read-only SQL assertions in `cnpg-mint-worker` before `pg_amcheck --install-missing` so extension installation cannot mutate catalog state before assertions run.
- Failed `Queued` `RecoveryRun`s fast (`CleaningUp` / `Failed`) on `400 BadRequest` and `422 Invalid` `Cluster` admission rejections instead of blocking queue slots until `timeouts.queue`, and preserved `Cluster.CreationTimestamp` on `409 AlreadyExists` retries for accurate RTO.
- Fixed `RecoveryPolicy` `suspend: true` transitions to advance `lastScheduledTime` without redundant status writes, bounded missed cron catch-up to a `2h` window, added controller `OwnerReference`s and cross-policy `AlreadyExists` collision guards, and hashed sanitized/long (`>49`-char) policy names in `CronRunName`.
- Added bounded informer cache-sync checking on `/readyz` and fixed default Helm `metrics.port` (`null` -> `8443` HTTPS / `8080` HTTP) across `Deployment`, `Service`, and `NetworkPolicy`.

## [0.1.4] - 2026-12-13

### Security

- Rebuilt `cnpg-mint-worker` as a shell-less chiseled Alpine 3.25 distroless image (~28.8 MB, 0 Trivy CVEs) and upgraded `golang.org/x/net` to `v0.65.0`.
- Enforced strict `WATCH_NAMESPACE` validation rejecting empty or blank entries so the manager never falls back to cluster-wide watching.

### Added

- `policy_namespace` label on `cnpg_mint_runs_total` and `CnpgMintRunFailures` alert annotations for metric joins.
- `.github/dependabot.yml`, `.github/workflows/security.yml`, and `depguard` rules keeping core packages CNPG-agnostic.

### Changed

- Switched manager logs to structured JSON by default, stripped `ManagedFields` from the informer cache, enabled `LeaderElectionReleaseOnCancel`, and pre-filtered RPO recovery logs for faster parsing.

### Fixed

- Eliminated duplicate cleanup `Delete` calls and logs, read verify `Job` pod termination results via uncached `APIReader`, patched finalizer additions, and handled `409` / `NotFound` quietly across reconcilers and Reaper.

## [0.1.3] - 2026-12-13

### Added

- Support for `spec.recovery.{imagePullSecrets,tolerations,retainFailedFor}`, `spec.verify.{nodeSelector,tolerations,resources}`, sanitized failure diagnostics, `quarantineNetworkPolicies.objectStore.peers`, `metrics.serviceMonitor.honorLabels`, and opt-in `metrics.prometheusRule`.

### Changed

- Renamed `cnpg_mint_drill_*` collector label from `namespace` to `policy_namespace` to avoid Prometheus target label collisions.

### Fixed

- Captured `recoveryPointTime` during `Restoring` via `full-recovery` pod watch to avoid CNPG 1.30+ RPO collection races.
- Patched finalizer removal and quietly requeued `409` conflicts in `CleaningUp` without `ERROR` logs or duplicate run metrics.
- Enforced per-group serialization for non-empty `spec.concurrencyGroup` while keeping ungrouped policies parallel under `--max-concurrent`.

## [0.1.2] - 2026-12-12

### Added

- Alpha status notice, compatibility matrix, read-only `ObjectStore` quickstart examples, and `ROADMAP.md`.

### Fixed

- Removed invalid `artifacthub.io/alternativeName` annotation from `Chart.yaml` so Artifact Hub indexes the chart cleanly.

## [0.1.1] - 2026-12-12

### Added

- Artifact Hub chart annotations, `charts/cnpg-mint/README.md`, `values.schema.json`, architecture documentation, and community health files (`CONTRIBUTING.md`, `SECURITY.md`).

## [0.1.0] - 2026-12-12

### Added

- Initial release of `cnpg-mint` and `cnpg-mint-worker`: `RecoveryPolicy` and `RecoveryRun` CRDs (`v1alpha1`), CloudNativePG `barmanObjectStore` and CNPG-I plugin recovery in quarantine, `pg_amcheck` + fail-closed read-only SQL assertions, RTO/RPO measurement, Prometheus collector, Reaper, quarantine `NetworkPolicy` bundle, and OCI Helm chart with SLSA provenance attestations.

[Unreleased]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.2.3...HEAD
[0.2.3]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.1.5...v0.2.0
[0.1.5]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/Dusyachkin/cnpg-mint/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/Dusyachkin/cnpg-mint/releases/tag/v0.1.0
