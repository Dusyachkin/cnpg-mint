# cnpg-mint

[![Lint](https://github.com/Dusyachkin/cnpg-mint/actions/workflows/lint.yml/badge.svg)](https://github.com/Dusyachkin/cnpg-mint/actions/workflows/lint.yml)
[![Tests](https://github.com/Dusyachkin/cnpg-mint/actions/workflows/test.yml/badge.svg)](https://github.com/Dusyachkin/cnpg-mint/actions/workflows/test.yml)
[![Release](https://img.shields.io/github/v/release/Dusyachkin/cnpg-mint)](https://github.com/Dusyachkin/cnpg-mint/releases/latest)
[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/cnpg-mint)](https://artifacthub.io/packages/helm/cnpg-mint/cnpg-mint)
[![Go Reference](https://pkg.go.dev/badge/github.com/Dusyachkin/cnpg-mint.svg)](https://pkg.go.dev/github.com/Dusyachkin/cnpg-mint)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

> [!NOTE]
> **Status: Alpha (`v1alpha1`)** — `cnpg-mint` is under active development. CRD schemas (`cnpg-mint.io/v1alpha1`) and Helm values may evolve before `v1beta1`. Always run it in a dedicated quarantine namespace with **read-only** backup credentials.

**cnpg-mint** is a Kubernetes operator for automated disaster recovery (DR) verification of [CloudNativePG](https://cloudnative-pg.io/) backups.

It continuously restores your PostgreSQL backups into an isolated quarantine namespace, runs structural corruption checks (`pg_amcheck`) and read-only SQL assertions, measures real **RTO** and **RPO**, exports Prometheus metrics, and cleans up every ephemeral resource automatically.

## Why cnpg-mint?

Taking continuous backups does not prove you can recover from them. Silent WAL archive gaps, expired credentials, corrupted B-tree indexes, or broken plugin configs often surface only during an actual outage.

Instead of brittle ad-hoc cron scripts, **cnpg-mint** turns DR drills into a declarative, isolated Kubernetes loop:

- **Native CNPG-I support**: built for modern CloudNativePG recovery via `plugin-barman-cloud` (`ObjectStore`) and generic CNPG-I external cluster plugins.
- **Real verification, not just pod readiness**: runs `pg_amcheck` for structural B-tree/heap integrity plus fail-closed read-only SQL assertions.
- **Quarantine defense-in-depth**: strictly namespace-scoped RBAC (no `ClusterRole` on `Secret`), Pod Security Standards `restricted`, and an optional default-deny `NetworkPolicy` bundle where worker Jobs have zero egress to S3 or the Kubernetes API server.
- **Fleet-safe scheduling**: serialized concurrency queue (`--max-concurrent`), phase/total timeouts, and a Reaper that cleans up orphaned clusters and Jobs.

## Architecture

```mermaid
flowchart LR
    Policy["RecoveryPolicy (cron schedule)"] --> Manager["cnpg-mint controller-manager\n(Queue + State Machine + Reaper)"]
    Manager --> Run["RecoveryRun\nPending -> Queued -> Restoring -> Verifying -> CleaningUp"]
    Run --> EphemeralPG["Ephemeral CNPG Cluster\n(Quarantine Namespace)"]
    ObjStore[("Read-only ObjectStore\n(S3 / CNPG-I)")] -. "WAL + Base Backup" .-> EphemeralPG
    Manager -. "Parse PG recovery logs\n(RTO & technical RPO)" .-> EphemeralPG
    Manager --> Worker["cnpg-mint-worker Job\n(Zero egress to S3 / K8s API)"]
    Worker -- "pg_amcheck + READ ONLY SQL" --> EphemeralPG
    Manager --> Metrics["Prometheus /metrics\n(Drill status, RTO, RPO)"]
```

## Features

- **Declarative DR drills** via `RecoveryPolicy` (cron schedule, concurrency policy, retention limits) and `RecoveryRun` (phase state machine: `Pending → Queued → Restoring → Verifying → CleaningUp → Succeeded/Failed`).
- **CNPG-I plugin recovery** supporting `barman-cloud.cloudnative-pg.io` (`ObjectStore`) and generic CNPG external cluster plugins.
- **Automated verification worker (`cnpg-mint-worker`)**:
  - Structural B-tree / heap integrity checks via `pg_amcheck --install-missing`.
  - Fail-closed read-only SQL assertions (`BEGIN TRANSACTION READ ONLY`, strictly expecting 1 row × 1 boolean column = `true`) without leaking row data into Kubernetes status.
- **Measured RTO & technical RPO** extracted from PostgreSQL recovery logs, evaluated against configurable `rtoThreshold` and `rpoThreshold`.
- **Serialized queue & Reaper**: prevents resource storms across many databases via `--max-concurrent`, enforces queue/recovery/verify/total timeouts, and garbage-collects orphaned clusters/jobs.
- **Defense-in-depth security**:
  - Strictly namespace-scoped RBAC (no `ClusterRole` on `Secret`).
  - Pod Security Standards (`restricted`) for both the controller and verification Jobs.
  - Optional default-deny quarantine `NetworkPolicy` bundle isolating ephemeral PostgreSQL pods and verification Jobs (worker pods have zero egress to S3 or the Kubernetes API server).
- **Prometheus metrics** via a cache-backed collector (survives restarts, leaves no stale series when policies are deleted).

## Prerequisites & Compatibility

- Kubernetes `1.28+`
- [CloudNativePG](https://cloudnative-pg.io/) operator installed
- Read-only backup `ObjectStore` (e.g. via `plugin-barman-cloud`) configured in the quarantine namespace

| Component | Supported / Tested | Notes |
|---|---|---|
| Kubernetes | `1.28+` | Built against `k8s.io/api v0.37` |
| CloudNativePG | `postgresql.cnpg.io/v1` | Built against `cloudnative-pg/api v1.31.0` |
| Backup Plugins | CNPG-I (`plugin-barman-cloud`, generic external cluster plugins) | Uses `ObjectStore` or generic CNPG-I plugin parameters |
| PostgreSQL | `14` – `18` | Worker ships `postgresql-client-18` (`pg_amcheck`, `psql`) |

## Installation

### Helm (OCI registry — recommended)

Install into a dedicated quarantine namespace:

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace
```

To also enable a Prometheus `ServiceMonitor` and the opinionated quarantine `NetworkPolicy` set:

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace \
  --set metrics.serviceMonitor.enabled=true \
  --set quarantineNetworkPolicies.enabled=true \
  --set 'quarantineNetworkPolicies.kubeApiServer.cidrs[0]=198.51.100.10/32' \
  --set 'quarantineNetworkPolicies.objectStore.cidrs[0]=203.0.113.20/32'
```

See [charts/cnpg-mint/README.md](charts/cnpg-mint/README.md) and [charts/cnpg-mint/values.yaml](charts/cnpg-mint/values.yaml) for all configuration options.

### Static YAML manifest

```bash
kubectl apply -f https://github.com/Dusyachkin/cnpg-mint/releases/latest/download/install.yaml
```

> **Note:** The static bundle installs into the `cnpg-mint-system` namespace by default. For custom namespaces, Prometheus `ServiceMonitor`, or quarantine `NetworkPolicy` configuration, prefer the Helm chart.

## Quick Start

1. Create a **read-only** `ObjectStore` in your quarantine namespace (never grant write or delete access to production WAL archives). See [examples/quickstart/ro-objectstore.yaml](examples/quickstart/ro-objectstore.yaml) and the minimal S3 IAM policy in [examples/quickstart/s3-readonly-policy.json](examples/quickstart/s3-readonly-policy.json).
2. Apply a `RecoveryPolicy`:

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

3. Trigger an on-demand run (or wait for the cron schedule) and watch progress:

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

## Prometheus Metrics & Alerting

| Metric | Type | Labels | Description |
|---|---|---|---|
| `cnpg_mint_drill_status` | Gauge | `policy`, `namespace` | Latest drill result (`1` = passed, `0` = failed) |
| `cnpg_mint_drill_last_success_timestamp_seconds` | Gauge | `policy`, `namespace` | Unix timestamp of the last successful DR drill |
| `cnpg_mint_drill_rto_seconds` | Gauge | `policy`, `namespace` | Measured Recovery Time Objective in seconds |
| `cnpg_mint_drill_rpo_seconds` | Gauge | `policy`, `namespace` | Measured technical Recovery Point Objective in seconds |
| `cnpg_mint_runs_total` | Counter | `policy`, `phase`, `result` | Total completed `RecoveryRun` transitions (`succeeded` / `failed`) |

A ready-to-use Prometheus Operator `PrometheusRule` example (alerting on failed drills, stale successful drills, and repeated run failures) is provided in [examples/monitoring/prometheusrule.yaml](examples/monitoring/prometheusrule.yaml):

```bash
kubectl apply -f examples/monitoring/prometheusrule.yaml
```

## Known Limitations

- **Alpha API (`v1alpha1`)**: CRD fields and Helm values may change before `v1beta1`.
- **CNPG-I recovery only**: `cnpg-mint` targets modern CNPG-I backup plugins (`barmancloud.cnpg.io/v1` `ObjectStore` and generic CNPG-I plugins) rather than the deprecated in-tree `barmanObjectStore` block on `Cluster`.
- **Storage headroom**: Each active DR drill provisions a full ephemeral PVC in the quarantine namespace (`spec.recovery.storageSize`). Use `--max-concurrent` (default `1`) to bound storage and compute usage across many databases.
- **No PII anonymization / clone distribution yet**: `v0.1` focuses strictly on DR verification (`DrillOnly`). See [ROADMAP.md](ROADMAP.md) for upcoming milestones.

## Development

```bash
make test             # Run unit and envtest integration tests
make lint             # Run golangci-lint
make helm-lint        # Sync CRDs into Helm chart and run helm lint
make build-installer  # Render dist/install.yaml locally
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and PR guidelines, and [SECURITY.md](SECURITY.md) for our security policy and vulnerability reporting process.

### Releasing

Pushing a signed SemVer tag (`vX.Y.Z`) triggers `.github/workflows/release.yml`, which automatically:

1. Builds and pushes multi-arch (`linux/amd64`, `linux/arm64`) images to `ghcr.io/dusyachkin/cnpg-mint` and `ghcr.io/dusyachkin/cnpg-mint-worker`, attaching SLSA build provenance attestations.
2. Packages, attests, and pushes the Helm chart to `oci://ghcr.io/dusyachkin/charts/cnpg-mint`.
3. Builds and attests `dist/install.yaml` with pinned manager and worker image tags and publishes a GitHub Release with SHA-256 checksums.

Users can verify release artifacts with the GitHub CLI:

```bash
gh attestation verify oci://ghcr.io/dusyachkin/cnpg-mint:v0.1.0 --owner Dusyachkin
gh attestation verify oci://ghcr.io/dusyachkin/cnpg-mint-worker:v0.1.0 --owner Dusyachkin
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
