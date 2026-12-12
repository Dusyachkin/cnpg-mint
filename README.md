<a name="top"></a>
<h1 align="center">🌿 cnpg-mint</h1>

<p align="center">
  <strong>Your backup succeeded. Can you restore it?</strong><br>
  Automated disaster recovery verification for <a href="https://cloudnative-pg.io/">CloudNativePG</a> on Kubernetes.
</p>

<p align="center">
  <a href="https://github.com/Dusyachkin/cnpg-mint/releases"><img alt="Latest release" src="https://img.shields.io/github/v/release/Dusyachkin/cnpg-mint?label=release&amp;color=76E5BB&amp;style=flat-square&amp;labelColor=163337"></a>
  <a href="https://github.com/Dusyachkin/cnpg-mint/actions/workflows/test.yml"><img alt="Tests" src="https://img.shields.io/github/actions/workflow/status/Dusyachkin/cnpg-mint/test.yml?label=tests&amp;style=flat-square&amp;labelColor=163337"></a>
  <a href="https://github.com/Dusyachkin/cnpg-mint/actions/workflows/lint.yml"><img alt="Lint" src="https://img.shields.io/github/actions/workflow/status/Dusyachkin/cnpg-mint/lint.yml?label=lint&amp;style=flat-square&amp;labelColor=163337"></a>
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/license-Apache_2.0-76E5BB?style=flat-square&amp;labelColor=163337"></a>
</p>

<p align="center">
  <a href="#features">Features</a> &nbsp;·&nbsp;
  <a href="#installation">Installation</a> &nbsp;·&nbsp;
  <a href="#quick-start"><strong>Quick start</strong></a> &nbsp;·&nbsp;
  <a href="#prometheus-metrics">Metrics</a> &nbsp;·&nbsp;
  <a href="#development">Development</a>
</p>

---

**cnpg-mint** is a Kubernetes operator that restores PostgreSQL backups into a dedicated quarantine namespace, runs integrity checks and read-only SQL assertions, and measures recovery time and data freshness. It exports the results to Prometheus and cleans up the temporary resources automatically.

```mermaid
flowchart LR
    A[("Backup + WAL")] -->|Restore| B[("PostgreSQL")]
    B --> C["pg_amcheck"]
    B --> D["SQL assertions"]
    B --> E["RTO / RPO"]
    C --> F["Drill result"]
    D --> F
    E --> F
    classDef source fill:#153337,stroke:#36726C,color:#E2FFF6
    classDef check fill:#E8F6F1,stroke:#70B69F,color:#163B33
    classDef result fill:#76E5BB,stroke:#288366,color:#0F352C
    class A,B source
    class C,D,E check
    class F result
```

## Features

- **Scheduled and on-demand drills.** Define cron schedules, concurrency, and history limits with `RecoveryPolicy`. Each `RecoveryRun` tracks one drill from queue to cleanup.
- **CNPG-I recovery.** Restore from a Barman Cloud `ObjectStore` (`barman-cloud.cloudnative-pg.io`) or another CNPG external cluster plugin.
- **Integrity checks.** The `cnpg-mint-worker` runs `pg_amcheck --install-missing` to check B-trees and heap data.
- **Read-only SQL assertions.** Each query runs in a read-only transaction and must return exactly **one row, one boolean column, and `true`**. Returned values stay out of Kubernetes status.
- **Recovery targets.** Compare recovery time and technical recovery point age against `rtoThreshold` and `rpoThreshold`.
- **Queue and cleanup.** Limit concurrent restores with `--max-concurrent`. The operator enforces queue, recovery, verification, and total timeouts. A reaper removes orphaned clusters and Jobs.
- **Prometheus metrics.** The collector reads policy status from the cache, preserving drill results across restarts and dropping gauges for deleted policies.

<details>
<summary><strong>Run lifecycle</strong></summary>

`Pending` → `Queued` → `Restoring` → `Verifying` → `CleaningUp`

The run ends in `DrillOnlySucceeded` or `Failed`.

</details>

<details>
<summary><strong>Security and isolation</strong></summary>

- Namespace-scoped RBAC for drill resources, with no cluster-wide access to Secrets.
- Restricted Pod Security Standards for the controller and verification Jobs.
- Optional default-deny `NetworkPolicy` bundle for quarantine workloads. Worker pods can reach DNS and PostgreSQL, with no direct access to S3 or the Kubernetes API server under these policies.

</details>

## Installation

### Prerequisites

- Kubernetes 1.28+
- [CloudNativePG](https://cloudnative-pg.io/) operator installed
- Read-only backup [`ObjectStore`](https://cloudnative-pg.io/plugin-barman-cloud/docs/object_stores/) in the quarantine namespace for Barman Cloud recovery

### Helm · recommended

Install into a dedicated quarantine namespace.

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace
```

[Explore Helm values](charts/cnpg-mint/values.yaml)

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

The static bundle uses `cnpg-mint-system` by default. Use that namespace in the quick start below. Helm supports custom namespaces, Prometheus `ServiceMonitor`, and quarantine `NetworkPolicy` configuration.

</details>

## Quick start

### 1. Configure the backup source

Create a read-only `ObjectStore` in your quarantine namespace.

> [!WARNING]
> Never grant write access to production WAL archives.

### 2. Define a recovery policy

Save the example as `policy.yaml`. Adjust the backup source, PostgreSQL image, storage, and SQL assertion for your database.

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
        query: "SELECT count(*) > 0 FROM orders"
  timeouts:
    queue: 12h
    recovery: 30m
    verify: 20m
    total: 90m
```

```bash
kubectl apply -f policy.yaml
```

### 3. Trigger a drill

Run a drill now or wait for the next scheduled run.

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

## Prometheus metrics

| Metric | Type | Labels | Description |
|---|---|---|---|
| `cnpg_mint_drill_status` | Gauge | `policy`, `namespace` | Latest drill result (`1` = passed, `0` = failed) |
| `cnpg_mint_drill_last_success_timestamp_seconds` | Gauge | `policy`, `namespace` | Unix timestamp of the last successful DR drill |
| `cnpg_mint_drill_rto_seconds` | Gauge | `policy`, `namespace` | Time from restore start to a healthy cluster |
| `cnpg_mint_drill_rpo_seconds` | Gauge | `policy`, `namespace` | Age of the recovery point from PostgreSQL logs |
| `cnpg_mint_runs_total` | Counter | `policy`, `phase`, `result` | Total completed `RecoveryRun` transitions |

> [!NOTE]
> If the logs contain no usable recovery timestamp, the operator skips the RPO threshold and omits the RPO metric.

## Development

```bash
make test             # Run unit and envtest integration tests
make lint             # Run golangci-lint
make helm-lint        # Sync CRDs into Helm chart and run helm lint
make build-installer  # Render dist/install.yaml locally
```

<details>
<summary><strong>Releases and provenance</strong></summary>

Pushing a signed SemVer tag (`vX.Y.Z`) triggers the [release workflow](.github/workflows/release.yml). The workflow performs three steps.

1. Builds and pushes multi-arch (`linux/amd64`, `linux/arm64`) images to `ghcr.io/dusyachkin/cnpg-mint` and `ghcr.io/dusyachkin/cnpg-mint-worker`, attaching SLSA build provenance attestations.
2. Packages, attests, and pushes the Helm chart to `oci://ghcr.io/dusyachkin/charts/cnpg-mint`.
3. Builds and attests `dist/install.yaml` with pinned manager and worker image tags and publishes a GitHub Release with SHA-256 checksums.

Verify the release images with the GitHub CLI.

```bash
gh attestation verify oci://ghcr.io/dusyachkin/cnpg-mint:v0.1.0 --owner Dusyachkin
gh attestation verify oci://ghcr.io/dusyachkin/cnpg-mint-worker:v0.1.0 --owner Dusyachkin
```

</details>

---

<p align="center">
  <a href="LICENSE">Apache License 2.0</a> &nbsp;·&nbsp; <a href="#top">Back to top ↑</a>
</p>
