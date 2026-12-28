<a name="top"></a>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="assets/logo-light.svg">
    <img alt="cnpg-mint" src="assets/logo-light.svg" width="360">
  </picture>
</p>

<p align="center">
  <strong>Your backup succeeded. Can you restore it?</strong><br>
  Automated disaster recovery verification for <a href="https://cloudnative-pg.io/">CloudNativePG</a> on Kubernetes.
</p>

<p align="center">
  <a href="https://github.com/Dusyachkin/cnpg-mint/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/Dusyachkin/cnpg-mint?label=release&amp;color=35D1BA&amp;style=flat-square&amp;labelColor=163337"></a>
  <a href="https://github.com/Dusyachkin/cnpg-mint/actions/workflows/test.yml"><img alt="Tests" src="https://img.shields.io/github/actions/workflow/status/Dusyachkin/cnpg-mint/test.yml?label=tests&amp;style=flat-square&amp;labelColor=163337"></a>
  <a href="https://github.com/Dusyachkin/cnpg-mint/actions/workflows/lint.yml"><img alt="Lint" src="https://img.shields.io/github/actions/workflow/status/Dusyachkin/cnpg-mint/lint.yml?label=lint&amp;style=flat-square&amp;labelColor=163337"></a>
  <a href="https://artifacthub.io/packages/helm/cnpg-mint/cnpg-mint"><img alt="Artifact Hub" src="https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/cnpg-mint&amp;style=flat-square"></a>
  <a href="https://pkg.go.dev/github.com/Dusyachkin/cnpg-mint"><img alt="Go Reference" src="https://img.shields.io/badge/go-reference-35D1BA?style=flat-square&amp;labelColor=163337"></a>
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/license-Apache_2.0-35D1BA?style=flat-square&amp;labelColor=163337"></a>
</p>

<p align="center">
  <a href="#features">Features</a> &nbsp;·&nbsp;
  <a href="#installation">Installation</a> &nbsp;·&nbsp;
  <a href="#quick-start"><strong>Quick start</strong></a> &nbsp;·&nbsp;
  <a href="#prometheus-metrics--alerting">Metrics</a> &nbsp;·&nbsp;
  <a href="ROADMAP.md">Roadmap</a> &nbsp;·&nbsp;
  <a href="#development">Development</a>
</p>

---

> [!NOTE]
> **Status: Alpha (`v1alpha1`)** — `cnpg-mint` is under active development. CRD schemas (`cnpg-mint.io/v1alpha1`) and Helm values may evolve before `v1beta1`. Always run it in a dedicated quarantine namespace with **read-only** backup credentials.

**cnpg-mint** is a Kubernetes operator that continuously restores your PostgreSQL backups into an isolated quarantine namespace, runs structural corruption checks (`pg_amcheck`) and read-only SQL assertions, measures real **RTO** and **RPO**, exports Prometheus metrics, and cleans up every ephemeral resource automatically.

## Why cnpg-mint?

Taking continuous backups does not prove you can recover from them. Silent WAL archive gaps, expired credentials, corrupted B-tree indexes, or broken plugin configs often surface only during an actual outage.

Instead of brittle ad-hoc cron scripts, **cnpg-mint** turns DR drills into a declarative, isolated Kubernetes loop:

- **Native CNPG-I & CSI `VolumeSnapshot` recovery**: built for modern CloudNativePG recovery via CNPG-I plugins (`plugin-barman-cloud` `ObjectStore`, `pgBackRest`, generic external cluster plugins), pure cold CSI `VolumeSnapshot` restores, and hybrid CSI `VolumeSnapshot` + WAL archive catch-up.
- **Rolling PITR verification**: look back `6h` or `25h` on every scheduled drill via `targetTimeOffset` to verify older base backups and continuous mid-chain WAL replay without granting `cnpg-mint` S3 credentials.
- **Real verification, not just pod readiness**: runs `pg_amcheck` for structural B-tree/heap integrity plus fail-closed read-only SQL assertions.
- **Quarantine defense-in-depth**: strictly namespace-scoped RBAC (no `ClusterRole` on `Secret` or `VolumeSnapshotContent`), Pod Security Standards `restricted`, and an optional default-deny `NetworkPolicy` bundle where worker Jobs have zero egress to S3 or the Kubernetes API server.
- **Fleet-safe scheduling**: serialized concurrency queue (`--max-concurrent`), phase/total timeouts, and a Reaper that cleans up orphaned clusters and Jobs.

## Features

- **Declarative DR drills** via `RecoveryPolicy` (cron schedule, concurrency policy, retention limits) and `RecoveryRun` (phase state machine: `Pending → Queued → Restoring → Verifying → CleaningUp → Succeeded/Failed`).
- **Rolling PITR drills (`targetTimeOffset`)** anchored idempotently to `RecoveryRun.status.recoveryStartedAt` (`status.effectiveTargetTime`), enforcing `rpoThreshold` relative to the target window and updating `RecoveryPolicy.status.lastDrill` and `cnpg_mint_drill_*` SLA metrics on scheduled runs.
- **On-demand forensics, PITR & snapshot overrides** via immutable `RecoveryRun` overrides (`recoveryTarget`, `volumeSnapshots`, `keepClusterFor`, `skipVerify`) automatically isolated from `RecoveryPolicy.status.lastDrill` and Prometheus SLA metrics.
- **Flexible CNPG-I & CSI `VolumeSnapshot` sources**:
  - CNPG-I backup plugins via `barmanObjectStore` (`barman-cloud.cloudnative-pg.io`) or generic `plugin` (`pgbackrest.cnpg.opera.com`, custom CNPG-I external cluster plugins).
  - Pure cold CSI `VolumeSnapshot` restores and hybrid CSI `VolumeSnapshot` + WAL catch-up with static `name` or dynamic label `selector` (`status.readyToUse == true` and automatic `cnpg.io/backupName` / `groupByLabel` multi-volume pairing), plus dedicated `walStorageSize` and `tablespaces` PVC sizing.
- **Automated verification worker (`cnpg-mint-worker`)**:
  - Structural B-tree / heap integrity checks via `pg_amcheck --install-missing` with optional schema/table filters (`includeSchemas`, `excludeSchemas`, `includeTables`, `excludeTables`) and sanitized failing relation diagnostics.
  - Optional `pg_dump --schema-only` catalog verification (`spec.verify.schemaCheck`) across non-template databases.
  - Opt-in built-in read-only DB health presets (`spec.verify.healthChecks`: `invalidIndexes`, `dataChecksums`, `expectedExtensions`).
  - Fail-closed read-only SQL assertions (`BEGIN TRANSACTION READ ONLY`, strictly expecting 1 row × 1 boolean column = `true`) with configurable policy and per-assertion `statementTimeout` (`30s` default) and per-assertion outcomes/timings (`status.drill.assertions`) without leaking row data into Kubernetes status.
  - Structured JSON stdout logs for every verification stage (zero PII or Postgres `DETAIL`).
- **Measured RTO & 3-tier technical RPO** extracted from PostgreSQL recovery logs (`rpoSource: Transaction`), falling back automatically to `backup_label.old` (`BaseBackup`) for idle databases or CSI `VolumeSnapshot.status.creationTime` (`VolumeSnapshot`) for pure cold snapshots, evaluated against configurable `rtoThreshold` and `rpoThreshold`.
- **Serialized queue & Reaper**: prevents resource storms across many databases via `--max-concurrent`, enforces queue/recovery/verify/total timeouts, and garbage-collects orphaned clusters/jobs.
- **Defense-in-depth security**:
  - Strictly namespace-scoped RBAC (read-only `get;list` on `volumesnapshots` in the quarantine namespace; no `ClusterRole` on `Secret` or `VolumeSnapshotContent`).
  - Pod Security Standards (`restricted`) and OpenShift `restricted-v2` SCC (arbitrary UID) compatibility out of the box for both the controller and verification Jobs.
  - Optional default-deny quarantine `NetworkPolicy` bundle isolating ephemeral PostgreSQL pods and verification Jobs (worker pods have zero egress to S3 or the Kubernetes API server).
- **Rich Kubernetes & Prometheus observability**: native Kubernetes `Events` on `RecoveryPolicy` and `RecoveryRun` transitions, structured phase durations (`status.timings`), and a cache-backed Prometheus collector with schedule-aware staleness gauges.

## Prerequisites & Compatibility

- Kubernetes `1.28+`
- [CloudNativePG](https://cloudnative-pg.io/) operator installed
- Read-only backup `ObjectStore` / CNPG-I plugin CR (e.g. `plugin-barman-cloud`, `pgBackRest`) and/or CSI `VolumeSnapshot`s configured in the quarantine namespace

| Component | Supported / Tested | Notes |
|---|---|---|
| Kubernetes / OpenShift | Kubernetes `1.28+`, OpenShift `4.12+` | Built against `k8s.io/api v0.37`; PSS `restricted` & OpenShift `restricted-v2` SCC compatible |
| CloudNativePG | `postgresql.cnpg.io/v1` | Built against `cloudnative-pg/api v1.31.0` |
| Backup & Recovery Sources | CNPG-I (`plugin-barman-cloud`, `pgBackRest`, generic plugins) & CSI `VolumeSnapshot` | Archive-only, pure cold CSI `VolumeSnapshot`, or hybrid CSI `VolumeSnapshot` + WAL catch-up |
| PostgreSQL | `14` – `18` | Worker ships `postgresql-client-18` (`pg_amcheck`, `pg_dump`) and `pgx` |

## Installation

Install into a dedicated quarantine namespace via the GHCR OCI Helm chart (recommended):

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace
```

See [charts/cnpg-mint/README.md](charts/cnpg-mint/README.md) and [charts/cnpg-mint/values.yaml](charts/cnpg-mint/values.yaml) for all configuration options.

<details>
<summary><strong>Helm with ServiceMonitor and quarantine network policies</strong></summary>

Replace the example CIDRs with your Kubernetes API server and object storage endpoints.

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace \
  --set metrics.serviceMonitor.enabled=true \
  --set quarantineNetworkPolicies.enabled=true \
  --set 'quarantineNetworkPolicies.kubeApiServer.cidrs[0]=198.51.100.10/32' \
  --set 'quarantineNetworkPolicies.objectStore.cidrs[0]=203.0.113.20/32'
```

</details>

<details>
<summary><strong>Static YAML manifest</strong></summary>

```bash
kubectl apply -f https://github.com/Dusyachkin/cnpg-mint/releases/latest/download/install.yaml
```

The static bundle installs into `cnpg-mint-quarantine` by default. For custom namespaces, Prometheus `ServiceMonitor`, or quarantine `NetworkPolicy` configuration, prefer the Helm chart.

> [!WARNING]
> The static `install.yaml` manifest creates and manages the `cnpg-mint-quarantine` `Namespace`. Running `kubectl delete -f install.yaml` will delete the entire `cnpg-mint-quarantine` namespace and all resources inside it.

</details>

## Quick start

### 1. Configure the backup source

Create a **read-only** `ObjectStore` in your quarantine namespace. See [examples/quickstart/ro-objectstore.yaml](examples/quickstart/ro-objectstore.yaml) and the minimal S3 IAM policy in [examples/quickstart/s3-readonly-policy.json](examples/quickstart/s3-readonly-policy.json).

> [!WARNING]
> Never grant write or delete access to production WAL archives.

### 2. Define a recovery policy

Save the example as `policy.yaml` and adjust the backup source, PostgreSQL image, storage, and SQL assertions for your database:

```yaml
apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryPolicy
metadata:
  name: orders-db-dr
  namespace: cnpg-mint-quarantine
spec:
  schedule: "0 3 * * *"
  concurrencyPolicy: Forbid
  historyLimit:
    successful: 5
    failed: 5
  source:
    barmanObjectStore:
      objectStoreName: orders-prod-ro-store
      serverName: orders-pg
  recovery:
    imageName: ghcr.io/cloudnative-pg/postgresql:17.2
    storageSize: 50Gi
    resources:
      requests:
        cpu: 500m
        memory: 1Gi
      limits:
        cpu: "2"
        memory: 4Gi
  verify:
    enabled: true
    rtoThreshold: 15m
    rpoThreshold: 24h
    amcheck:
      mode: btree
      jobs: 2
    assertions:
      - name: orders-non-empty
        database: orders
        query: "SELECT EXISTS (SELECT 1 FROM public.orders)"
  timeouts:
    queue: 12h
    recovery: 30m
    verify: 20m
    total: 90m
```

```bash
kubectl apply -f policy.yaml
```

> [!TIP]
> **Writing fast, reliable SQL assertions:** Each assertion runs in a separate `READ ONLY` transaction as `postgres` with `spec.verify.statementTimeout` (`30s` default, overridable per assertion via `assertions[].statementTimeout`) against a cold post-recovery cache and must return **1 row × 1 non-null `boolean` = `true`**:
> - Prefer `SELECT EXISTS (SELECT 1 FROM schema.table)` over `SELECT count(*) > 0` (avoids full table scans that can hit the timeout on large tables).
> - Always schema-qualify table names (`public.orders`, `app.users`) rather than relying on `search_path`.
> - Wrap nullable expressions/aggregates with `COALESCE(..., false)` (`NULL` fails closed).
> - Use `rpoThreshold` / `requireRPO` for backup freshness instead of unindexed `MAX(created_at)` scans.

### 3. Trigger a drill

Run an on-demand drill now or wait for the next scheduled run:

```bash
kubectl -n cnpg-mint-quarantine create -f - <<EOF
apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryRun
metadata:
  generateName: orders-db-dr-manual-
spec:
  policyRef:
    name: orders-db-dr
EOF

kubectl -n cnpg-mint-quarantine get recoverypolicies,recoveryruns
```

<details>
<summary><strong>Example output from a multi-database quarantine namespace</strong></summary>

```text
$ kubectl -n cnpg-mint-quarantine get recoverypolicies,recoveryruns
NAME                                    SCHEDULE    SUSPEND   DRILL   RTO(S)   RPO(S)   AGE
recoverypolicy.cnpg-mint.io/orders-db-dr   0 3 * * *   false     true    94       188      14d
recoverypolicy.cnpg-mint.io/keycloak-dr    0 5 * * 1   false     true    127      132      14d
recoverypolicy.cnpg-mint.io/billing-db-dr  0 5 * * 2   false     true    254      359      14d
recoverypolicy.cnpg-mint.io/archive-db-dr  0 5 * * 3   false     true    94       4120     14d

NAME                                                   POLICY          PHASE       DRILL   RTO(S)   RPO(S)   AGE
recoveryrun.cnpg-mint.io/orders-db-dr-202612280300     orders-db-dr    Succeeded   true    94       188      7h
recoveryrun.cnpg-mint.io/keycloak-dr-202612280500      keycloak-dr     Succeeded   true    127      132      5h
recoveryrun.cnpg-mint.io/billing-db-dr-202612230500    billing-db-dr   Succeeded   true    254      359      5d
recoveryrun.cnpg-mint.io/archive-db-dr-202612240500    archive-db-dr   Succeeded   true    94       4120     4d
```

```yaml
$ kubectl -n cnpg-mint-quarantine get recoverypolicy orders-db-dr -o jsonpath='{.status.lastDrill}' | yq -P
completedAt: "2026-12-28T03:02:11Z"
lastSuccessAt: "2026-12-28T03:02:11Z"
message: Verification succeeded (pg_amcheck and 1 assertion(s) passed)
passed: true
rpoSeconds: 188
rpoSource: Transaction
rtoSeconds: 94
runName: orders-db-dr-202612280300
```

</details>

## Rolling PITR drills (`targetTimeOffset`)

Recovering exclusively to the latest WAL tip can miss a broken older base backup or a silent WAL archive gap right after yesterday's backup window. Configure `spec.source.recoveryTarget.targetTimeOffset` on a `RecoveryPolicy` to verify historical PITR continuity on every scheduled run without granting `cnpg-mint` S3 credentials:

```yaml
spec:
  source:
    barmanObjectStore:
      objectStoreName: orders-prod-ro-store
      serverName: orders-pg
    recoveryTarget:
      targetTimeOffset: 25h
  verify:
    rpoThreshold: 1h
    requireRPO: true
```

- **Idempotent target anchoring:** When the `RecoveryRun` transitions from `Queued` to `Restoring`, `cnpg-mint` computes `effectiveTargetTime = status.recoveryStartedAt - targetTimeOffset` (persisted in `RecoveryRun.status.effectiveTargetTime` and recovered from the existing quarantine `Cluster` on retry so target timestamps never drift).
- **Target-relative RPO & full SLA tracking:** `rpoSeconds` is measured relative to `status.effectiveTargetTime` (`max(0, effectiveTargetTime - recoveryPointTime)`), so `rpoThreshold: 1h` verifies that WAL replayed cleanly up to within 1 hour of the `25h` lookback target. Scheduled policy-level `targetTimeOffset` runs enforce `rpoThreshold` and update `RecoveryPolicy.status.lastDrill` and `cnpg_mint_drill_*` Prometheus SLA gauges — unlike one-off `RecoveryRun.spec.recoveryTarget` overrides, which remain SLA-isolated.

## CSI `VolumeSnapshot` & CNPG-I plugin recovery (`pgBackRest`)

In addition to `barmanObjectStore`, `RecoveryPolicy.spec.source` supports **pure cold CSI `VolumeSnapshot`s**, **hybrid CSI `VolumeSnapshot` + WAL archive catch-up**, and **any CNPG-I backup plugin** (`pgBackRest`, custom plugins):

- **Pure cold CSI `VolumeSnapshot` (`spec.source.volumeSnapshots` only):** Clones `PGDATA` (plus optional `walStorage` and `tablespaceStorage`) directly from CSI `VolumeSnapshot`s in the quarantine namespace without object storage credentials. Because cold snapshots lack WAL recovery transaction logs and `backup_label.old`, `cnpg-mint` automatically derives `recoveryPointTime` and `rpoSeconds` from CSI-reported `VolumeSnapshot.status.creationTime` (`rpoSource: VolumeSnapshot`). See [examples/volumesnapshot/pure-csi-snapshot-policy.yaml](examples/volumesnapshot/pure-csi-snapshot-policy.yaml).
- **Hybrid CSI `VolumeSnapshot` + WAL catch-up (`volumeSnapshots` + `barmanObjectStore` or `plugin`):** Restores multi-TB base volumes from CSI block storage in seconds and replays continuous WAL segments from your read-only archive (`rpoSource: Transaction` or `BaseBackup`). See [examples/volumesnapshot/hybrid-csi-snapshot-wal-policy.yaml](examples/volumesnapshot/hybrid-csi-snapshot-wal-policy.yaml).
- **Dynamic `selector` vs. static `name` & multi-volume consistency:** Each snapshot reference accepts either a dynamic label `selector` (picking the newest `VolumeSnapshot` in the quarantine namespace with `status.readyToUse == true`, resolved into `RecoveryRun.status.volumeSnapshots`) or an explicit `name`. When `walStorage` or `tablespaceStorage` also uses `selector`, `cnpg-mint` pairs snapshots automatically by `cnpg.io/backupName` (when present on the `storage` snapshot) or an explicit `groupByLabel` so in-progress backups never mix volumes from different snapshots.
- **Dedicated WAL & tablespace PVCs:** Set `spec.recovery.walStorageSize` (with optional `walStorageClassName`) when restoring cold `volumeSnapshots.walStorage` or when an online hot `PG_DATA` snapshot belongs to a production cluster that uses separate `walStorage`. Configure `spec.recovery.tablespaces` whenever `volumeSnapshots.tablespaceStorage` is used.
- **`pgBackRest` & generic CNPG-I plugins (`spec.source.plugin`):** Pass any CNPG-I plugin identifier (`name: pgbackrest.cnpg.opera.com`) and `parameters` (`pgbackrestObjectName`, `stanza`, etc.) to `externalClusters` while keeping `Cluster.spec.plugins` and `isWALArchiver` empty so quarantine clusters never write to production repositories. See [examples/plugins/pgbackrest-policy.yaml](examples/plugins/pgbackrest-policy.yaml).

## On-demand forensics & PITR (`RecoveryRun` overrides)

You can recover a backup to an exact Point-In-Time Recovery (PITR) target or pin a specific CSI `VolumeSnapshot` and retain the ephemeral quarantine cluster for interactive forensic inspection without modifying the parent `RecoveryPolicy`:

```yaml
apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryRun
metadata:
  name: orders-db-pitr-forensics
  namespace: cnpg-mint-quarantine
spec:
  policyRef:
    name: orders-db-dr
  recoveryTarget:
    targetTime: "2026-04-15T14:29:00Z"
  skipVerify: true
  keepClusterFor: 2h
```

- **SLA metric isolation:** Any `RecoveryRun` that sets an override (`spec.recoveryTarget`, `spec.volumeSnapshots`, `spec.skipVerify: true`, or `spec.keepClusterFor > 0s`) is automatically isolated from `RecoveryPolicy.status.lastDrill` and the `cnpg_mint_drill_*` Prometheus SLA gauges. A manual `RecoveryRun` that specifies only `spec.policyRef` executes a standard drill and updates `lastDrill`.
- **Inspecting inside quarantine:** You do not need to open port `5432` in `NetworkPolicy` to query a retained forensic cluster. Read `status.clusterName` from the `RecoveryRun` and `kubectl exec` directly into the primary pod:

```bash
kubectl -n cnpg-mint-quarantine get recoveryrun orders-db-pitr-forensics \
  -o jsonpath='{.status.clusterName}{"\n"}'

kubectl exec -it -n cnpg-mint-quarantine <clusterName>-1 -c postgres -- psql -U postgres
```

- **Early teardown:** The cluster is retained until `status.retainUntil` (`keepClusterFor` after completion). Delete the `RecoveryRun` at any time to release and garbage-collect the ephemeral cluster immediately:

```bash
kubectl delete recoveryrun orders-db-pitr-forensics -n cnpg-mint-quarantine
```

## Status, Events & Prometheus metrics

### Status breakdown & Kubernetes Events

Each `RecoveryPolicy` and `RecoveryRun` exposes structured diagnostic metadata and emits native Kubernetes `Events` across lifecycle transitions (`kubectl describe recoverypolicy <name>`, `kubectl describe recoveryrun <name>`):

- **RPO source (`status.drill.rpoSource`):** Reports `Transaction` when technical RPO was derived from a recovered WAL transaction timestamp, `BaseBackup` when an idle database had no post-backup WAL transactions and RPO fell back to `START WAL LOCATION` / `START TIME` in `backup_label.old`, or `VolumeSnapshot` when a pure cold CSI snapshot restore derived RPO from CSI-reported `VolumeSnapshot.status.creationTime`.
- **Resolved PITR & snapshot targets (`status.effectiveTargetTime`, `status.volumeSnapshots`):** When `targetTimeOffset` is used, `RecoveryRun.status.effectiveTargetTime` records the concrete UTC recovery target timestamp (and RPO anchor). When `volumeSnapshots` is used, `RecoveryRun.status.volumeSnapshots` records the resolved `storage`, `walStorage`, and `tablespaceStorage` `VolumeSnapshot` names alongside the `storage` snapshot's CSI `creationTime`.
- **Phase timings (`status.timings`):** Records `queueSeconds`, `restoreSeconds`, `verifySeconds`, `cleanupSeconds`, and `totalSeconds` (active execution time excluding queue wait).
- **Per-check verification outcomes (`status.drill`):** Lists sanitized `name`, `database`, `passed`, `durationMillis`, and `message` (SQLSTATE or contract error, never raw row values or PostgreSQL `DETAIL`) for both `status.drill.assertions` and built-in `status.drill.healthChecks` (`healthChecksPassed`), alongside `amcheckDurationMillis`, `schemaCheckPassed`, and `schemaCheckDurationMillis`.

### Prometheus metrics & alerting

| Metric | Type | Labels | Description |
|---|---|---|---|
| `cnpg_mint_drill_status` | Gauge | `policy`, `policy_namespace` | Latest drill result (`1` = passed, `0` = failed) |
| `cnpg_mint_drill_last_success_timestamp_seconds` | Gauge | `policy`, `policy_namespace` | Unix timestamp of the last successful DR drill |
| `cnpg_mint_drill_rto_seconds` | Gauge | `policy`, `policy_namespace` | Time from restore start to a healthy cluster |
| `cnpg_mint_drill_rpo_seconds` | Gauge | `policy`, `policy_namespace` | Age of the recovery point (vs `effectiveTargetTime` or `recoveryStartedAt`) from WAL logs, `backup_label.old`, or CSI `VolumeSnapshot` |
| `cnpg_mint_policy_schedule_valid` | Gauge | `policy`, `policy_namespace` | Whether the `RecoveryPolicy` cron schedule is valid (`1` = valid, `0` = invalid) |
| `cnpg_mint_policy_suspended` | Gauge | `policy`, `policy_namespace` | Whether the `RecoveryPolicy` is suspended (`1` = suspended, `0` = active) |
| `cnpg_mint_policy_created_timestamp_seconds` | Gauge | `policy`, `policy_namespace` | Unix timestamp when the `RecoveryPolicy` was created |
| `cnpg_mint_policy_expected_interval_seconds` | Gauge | `policy`, `policy_namespace` | Expected interval in seconds between scheduled cron runs |
| `cnpg_mint_policy_next_schedule_timestamp_seconds` | Gauge | `policy`, `policy_namespace` | Unix timestamp of the next upcoming scheduled cron trigger (when active and valid) |
| `cnpg_mint_policy_next_due_timestamp_seconds` | Gauge | `policy`, `policy_namespace` | Unix timestamp when the policy's next scheduled drill completion is due |
| `cnpg_mint_runs_total` | Counter | `policy`, `policy_namespace`, `phase`, `result` | Total completed `RecoveryRun` transitions (`succeeded` / `failed`) |

> [!NOTE]
> `cnpg-mint` resolves RPO in three tiers (`Transaction` → `BaseBackup` via `backup_label.old` → `VolumeSnapshot` via CSI `status.creationTime`), anchored to `status.effectiveTargetTime` when `targetTimeOffset` is configured or `status.recoveryStartedAt` otherwise. When recovery logs are read cleanly and none of these timestamps is present, the operator skips the RPO threshold check and omits `cnpg_mint_drill_rpo_seconds` unless `spec.verify.requireRPO: true` is set. Log-read errors fail closed whenever `rpoThreshold` or `requireRPO` is configured.

A ready-to-use Prometheus Operator `PrometheusRule` example (alerting on failed drills, dynamically overdue scheduled drills via `cnpg_mint_policy_next_due_timestamp_seconds` + `staleGraceSeconds`, repeated run failures, and invalid cron schedules) is provided in [examples/monitoring/prometheusrule.yaml](examples/monitoring/prometheusrule.yaml), alongside a pre-built Grafana dashboard in [examples/monitoring/grafana-dashboard.json](examples/monitoring/grafana-dashboard.json) (also installable via Helm with `--set metrics.grafanaDashboard.enabled=true`):

```bash
kubectl apply -f examples/monitoring/prometheusrule.yaml
```

## Known limitations

- **Alpha API (`v1alpha1`)**: CRD fields and Helm values may change before `v1beta1`.
- **CNPG-I and CSI `VolumeSnapshot` recovery**: `cnpg-mint` targets modern CNPG-I backup plugins (`barmancloud.cnpg.io/v1` `ObjectStore`, `pgBackRest`, and generic CNPG-I plugins) and CSI `VolumeSnapshot`s (`snapshot.storage.k8s.io/v1`) rather than the deprecated in-tree `barmanObjectStore` block on `Cluster`.
- **Storage headroom**: Each active DR drill provisions ephemeral PVCs in the quarantine namespace (`spec.recovery.storageSize`, plus optional `walStorageSize` and `tablespaces`). Use `--max-concurrent` (default `1`) to bound storage and compute usage across many databases.
- **No PII anonymization / clone distribution yet**: `v0.2` focuses strictly on DR verification and quarantine forensics. See [ROADMAP.md](ROADMAP.md) for upcoming milestones.

## Development

```bash
make test             # Run unit and envtest integration tests
make lint             # Run golangci-lint
make helm-lint        # Sync CRDs and Grafana dashboard into Helm chart and run helm lint
make test-e2e         # Run fast Kind E2E reconciliation and verification worker suite
make test-e2e-full    # Run full Kind CloudNativePG + barman-cloud + S3 DR drill suite
make build-installer  # Render dist/install.yaml locally
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and PR guidelines, and [SECURITY.md](SECURITY.md) for our security policy and vulnerability reporting process.

<details>
<summary><strong>Releases and provenance</strong></summary>

Pushing a signed SemVer tag (`vX.Y.Z`) triggers the [release workflow](.github/workflows/release.yml), which automatically:

1. Builds and pushes multi-arch (`linux/amd64`, `linux/arm64`) images to `ghcr.io/dusyachkin/cnpg-mint` and `ghcr.io/dusyachkin/cnpg-mint-worker`, attaching SLSA build provenance attestations.
2. Packages, attests, and pushes the Helm chart to `oci://ghcr.io/dusyachkin/charts/cnpg-mint` and pushes Artifact Hub repository metadata.
3. Builds and attests `dist/install.yaml` with pinned manager and worker image tags and publishes a GitHub Release with SHA-256 checksums.

Verify release artifacts with the GitHub CLI:

```bash
gh attestation verify oci://ghcr.io/dusyachkin/cnpg-mint:v0.2.3 --owner Dusyachkin
gh attestation verify oci://ghcr.io/dusyachkin/cnpg-mint-worker:v0.2.3 --owner Dusyachkin
```

</details>

---

<p align="center">
  <a href="LICENSE">Apache License 2.0</a> &nbsp;·&nbsp;
  <a href="ROADMAP.md">Roadmap</a> &nbsp;·&nbsp;
  <a href="SECURITY.md">Security</a> &nbsp;·&nbsp;
  <a href="#top">Back to top ↑</a>
</p>
