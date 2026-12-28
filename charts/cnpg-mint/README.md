# cnpg-mint Helm Chart

> **Status: Alpha (`v1alpha1`)** — `cnpg-mint` is under active development. CRD schemas and Helm values may evolve before `v1beta1`. Always run it in a dedicated quarantine namespace with **read-only** backup credentials.

Automated disaster recovery (DR) verification operator for [CloudNativePG](https://cloudnative-pg.io/).

**cnpg-mint** periodically restores PostgreSQL backups (via CNPG-I plugins such as `plugin-barman-cloud` and `pgBackRest`, pure cold CSI `VolumeSnapshot`s, or hybrid CSI `VolumeSnapshot` + WAL catch-up, including rolling `targetTimeOffset` PITR drills) into an isolated quarantine namespace, runs structural corruption checks (`pg_amcheck`) and fail-closed read-only SQL assertions, measures real **RTO** and **RPO**, exports Prometheus metrics, and cleans up all ephemeral resources automatically.

## Prerequisites

- Kubernetes `1.28+`
- Helm `3.14+`
- [CloudNativePG](https://cloudnative-pg.io/) operator installed
- A dedicated **read-only** backup source in the quarantine namespace: an `ObjectStore` (`plugin-barman-cloud`), a CNPG-I plugin CR (e.g., `pgBackRest`), and/or CSI `VolumeSnapshot`s (`snapshot.storage.k8s.io/v1`)

## Installing the Chart

Install from the GitHub Container Registry (GHCR) OCI registry into a dedicated quarantine namespace:

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace
```

### Hardened Production Install (ServiceMonitor + Quarantine NetworkPolicies)

Enable Prometheus `ServiceMonitor` scraping and default-deny quarantine `NetworkPolicy` isolation (ephemeral PostgreSQL pods can only reach DNS, the Kubernetes API server, and read-only object storage; verification worker Jobs have **zero egress** to S3 or the Kubernetes API server):

```bash
helm upgrade --install cnpg-mint oci://ghcr.io/dusyachkin/charts/cnpg-mint \
  --namespace cnpg-mint-quarantine \
  --create-namespace \
  --set metrics.serviceMonitor.enabled=true \
  --set quarantineNetworkPolicies.enabled=true \
  --set 'quarantineNetworkPolicies.kubeApiServer.cidrs[0]=198.51.100.10/32' \
  --set 'quarantineNetworkPolicies.objectStore.cidrs[0]=203.0.113.20/32'
```

## Upgrading CRDs (`v1alpha1`)

Helm installs manifests from `crds/` only on initial `helm install` and **does not** upgrade or patch existing CustomResourceDefinitions during `helm upgrade`. Before running `helm upgrade` to a newer `v1alpha1` release, apply the updated CRDs with Server-Side Apply:

```bash
helm show crds oci://ghcr.io/dusyachkin/charts/cnpg-mint --version 0.2.2 \
  | kubectl apply --server-side --force-conflicts -f -
```

> **Note:** `--force-conflicts` transfers field ownership cleanly if the CRDs were previously installed with client-side `helm install` or `kubectl apply`. If you deploy via ArgoCD, add `ServerSideApply=true` to `spec.syncPolicy.syncOptions` so ArgoCD applies `crds/` updates during sync without hitting the 262 KiB `last-applied-configuration` annotation limit.

> [!WARNING]
> **Single Multi-Source ArgoCD `Application` — Two-Step CRD Upgrade Required:**
> If a single multi-source ArgoCD `Application` manages **both** the `cnpg-mint` Helm chart and `RecoveryPolicy` / `RecoveryRun` manifests, do **not** bump `targetRevision` to a release containing new CRD fields (such as `targetTimeOffset`, `volumeSnapshots`, `walStorageSize`, or `tablespaces`) and adopt those fields in the same Git commit. ArgoCD dry-run validates all manifests against the cluster's currently installed CRD schema *before* applying the chart's updated CRDs, failing sync with `ComparisonError: field not declared in schema`. Always either:
> 1. **Use a two-step commit:** bump `targetRevision` and let ArgoCD sync the updated CRDs first, then commit the `RecoveryPolicy` / `RecoveryRun` changes using the new fields; or
> 2. **Pre-apply the updated CRDs** out-of-band with `kubectl apply --server-side --force-conflicts` prior to pushing the combined commit.

### Upgrading from `v0.2.2` (Upcoming Release)

1. **Apply updated CRDs first** via Server-Side Apply (adds `recoveryTarget.targetTimeOffset`, `source.volumeSnapshots`, `RecoveryRun.spec.volumeSnapshots`, `recovery.{walStorageSize,walStorageClassName,tablespaces}`, `rpoSource: VolumeSnapshot`, `RecoveryRun.status.effectiveTargetTime`, and `RecoveryRun.status.volumeSnapshots`). All existing `v0.2.2` `RecoveryPolicy` and `RecoveryRun` resources remain 100% backward-compatible.
2. **Namespace-scoped `VolumeSnapshot` RBAC:** When `rbac.create: true` (default), the namespace-scoped manager `Role` (`<fullname>-manager-role`) adds read-only `get` and `list` verbs on `snapshot.storage.k8s.io/volumesnapshots` in `.Release.Namespace` (no `ClusterRole` permissions on `volumesnapshots`, `volumesnapshotcontents`, or `secrets` are created). If you manage RBAC externally (`rbac.create: false`), add `get;list` on `snapshot.storage.k8s.io/volumesnapshots` to your quarantine `Role` before using `volumeSnapshots`.
3. **ArgoCD multi-source sequencing:** Follow the two-step upgrade callout above before referencing `targetTimeOffset`, `volumeSnapshots`, `walStorageSize`, or `tablespaces` in GitOps manifests.

### Upgrading from `v0.2.1`

- No CRD schema changes in `v0.2.2` — a standard `helm upgrade` is sufficient.
- **OpenShift (`restricted-v2` SCC):** Verification worker `Job` pods now omit fixed `runAsUser`/`runAsGroup`/`fsGroup` values automatically; if using `quarantineNetworkPolicies.enabled: true` on OpenShift, set `quarantineNetworkPolicies.dnsPorts: [53, 5353]` (see [OpenShift (`restricted-v2` SCC)](#openshift-restricted-v2-scc)).

### Upgrading from `v0.2.0`

1. **Apply updated CRDs first** (adds `spec.verify.statementTimeout`, `assertions[].statementTimeout`, `amcheck` schema/table filters, opt-in `schemaCheck` and `healthChecks`, and `status.drill.{schemaCheck*,healthChecks*}`). All existing `v0.2.0` resources remain backward-compatible.
2. **Optional Grafana dashboard:** Enable `metrics.grafanaDashboard.enabled: true` (requires `metrics.enabled: true`) to deploy the pre-built dashboard ConfigMap with `grafana_dashboard: "1"` sidecar discovery labels.

### Upgrading from `v0.1.5`

1. **Apply updated CRDs first** (adds `RecoveryRun.spec.{recoveryTarget,skipVerify,keepClusterFor}`, `rpoSource`, `status.timings`, `status.drill.assertions`, and `RecoveryPolicy.status.nextScheduleTime`). All existing `RecoveryPolicy` and `RecoveryRun` objects remain compatible.
2. **Dynamic `CnpgMintDrillStale` grace period:** `CnpgMintDrillStale` now uses `cnpg_mint_policy_next_due_timestamp_seconds` + `metrics.prometheusRule.staleGraceSeconds` (`43200` / `12h` default), automatically adapting to daily, weekly, and monthly schedules while retaining `staleThresholdSeconds` as a fallback.

### Upgrading from `v0.1.4`

1. **Apply updated CRDs first** (adds `Succeeded` phase, `spec.verify.requireRPO`, and CEL `XValidation` rules). Existing `RecoveryRun` objects in `DrillOnlySucceeded` remain valid and prunable.
2. **Remove `controller.watchNamespaces`** from custom `values.yaml` if present — `v0.1.5` enforces `1 operator = 1 quarantine namespace` (`.Release.Namespace`).

### Upgrading from `v0.1.2`

Before upgrading an existing `v0.1.2` installation to `v0.1.3`:

1. **`spec.concurrencyGroup: "default"` serialization:** Existing `RecoveryPolicy` objects created under `v0.1.2` (for example from `config/samples/v1alpha1_recoverypolicy.yaml`) may have `spec.concurrencyGroup: "default"` persisted in etcd. In `v0.1.3`, any non-empty `concurrencyGroup` serializes matching policies to 1 concurrent run. Remove the field from existing policies that do not need cross-policy serialization:

```bash
kubectl -n cnpg-mint-quarantine patch recoverypolicy <name> --type=json -p='[{"op":"remove","path":"/spec/concurrencyGroup"}]'
```

2. **Prometheus metric label rename:** All `cnpg_mint_drill_*` metrics renamed the `namespace` label to `policy_namespace` to avoid colliding with Prometheus `namespace` target labels. Update any custom dashboards and alerting rules to reference `policy_namespace`.

## GitOps / ArgoCD Multi-Source (OCI)

To deploy `oci://ghcr.io/dusyachkin/charts/cnpg-mint` from GHCR alongside a Git repository holding your environment `values.yaml`, register the OCI registry prefix in ArgoCD with `enableOCI: "true"` and reference the values repository via `ref: values`.

1. Register the OCI Helm repository (`ghcr.io/dusyachkin/charts/cnpg-mint` via `url: ghcr.io/dusyachkin/charts` + `enableOCI: "true"`):

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: ghcr-cnpg-mint-oci
  namespace: argocd
  labels:
    argocd.argoproj.io/secret-type: repository
stringData:
  type: helm
  name: ghcr-cnpg-mint
  url: ghcr.io/dusyachkin/charts
  enableOCI: "true"
```

2. Create the multi-source ArgoCD `Application` with `ServerSideApply=true` for CRD upgrades:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: cnpg-mint
  namespace: argocd
spec:
  project: default
  sources:
    - repoURL: ghcr.io/dusyachkin/charts
      chart: cnpg-mint
      targetRevision: 0.2.2 # Pin to the target chart version
      helm:
        releaseName: cnpg-mint
        valueFiles:
          - $values/clusters/prod/cnpg-mint/values.yaml
    - repoURL: https://github.com/example-org/gitops-repo.git
      targetRevision: main
      ref: values
  destination:
    server: https://kubernetes.default.svc
    namespace: cnpg-mint-quarantine
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
    syncOptions:
      - CreateNamespace=true
      - ServerSideApply=true
```

> **Note:** If this multi-source `Application` also manages `RecoveryPolicy` manifests alongside the chart, do not bump `targetRevision` to a release with new CRD fields and adopt those fields in the same commit — use a two-step commit (bump and sync the chart first, then add the new fields) or pre-apply the updated CRDs with `kubectl apply --server-side` beforehand.

## Quick Start

After installation, create a `RecoveryPolicy` referencing your read-only `ObjectStore`:

```yaml
apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryPolicy
metadata:
  name: orders-db-dr
  namespace: cnpg-mint-quarantine
spec:
  schedule: "0 3 * * *"
  concurrencyPolicy: Forbid
  source:
    barmanObjectStore:
      objectStoreName: orders-prod-ro-store
      serverName: orders-pg
  recovery:
    imageName: ghcr.io/cloudnative-pg/postgresql:17.2
    storageSize: 50Gi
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
```

## Rolling PITR, CSI `VolumeSnapshot` & `pgBackRest` Recovery

- **Rolling PITR drills (`spec.source.recoveryTarget.targetTimeOffset`):** Set a relative lookback window (for example `targetTimeOffset: 25h` paired with `verify.rpoThreshold: 1h`) on `RecoveryPolicy` to continuously verify older base backups and WAL chain continuity. `cnpg-mint` anchors `effectiveTargetTime = status.recoveryStartedAt - targetTimeOffset` (`RecoveryRun.status.effectiveTargetTime`), evaluates `rpoSeconds` relative to `effectiveTargetTime`, and updates `RecoveryPolicy.status.lastDrill` and `cnpg_mint_drill_*` SLA metrics.
- **Pure & hybrid CSI `VolumeSnapshot` recovery (`spec.source.volumeSnapshots`):** Restore from CSI `VolumeSnapshot`s in the quarantine namespace either standalone (pure cold snapshot restore with `rpoSource: VolumeSnapshot`) or combined with `barmanObjectStore` / `plugin` for fast multi-TB block restore + WAL replay. Snapshot references support both static `name` and dynamic label `selector` (`status.readyToUse == true`, paired automatically across `storage`, `walStorage`, and `tablespaceStorage` via `cnpg.io/backupName` or `groupByLabel`), plus `spec.recovery.{walStorageSize,tablespaces}` for dedicated PVCs. See [`examples/volumesnapshot/`](https://github.com/Dusyachkin/cnpg-mint/tree/main/examples/volumesnapshot).
- **`pgBackRest` & generic CNPG-I plugins (`spec.source.plugin`):** Configure `pgbackrest.cnpg.opera.com` or any CNPG-I external cluster backup plugin with read-only repository credentials. See [`examples/plugins/pgbackrest-policy.yaml`](https://github.com/Dusyachkin/cnpg-mint/blob/main/examples/plugins/pgbackrest-policy.yaml).

## On-Demand Forensics & PITR (`RecoveryRun` Overrides)

To recover a database to a specific Point-In-Time Recovery (PITR) target (or override `spec.volumeSnapshots`) and retain the restored cluster in quarantine for interactive inspection, create a `RecoveryRun` with overrides:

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

- **SLA isolation:** Runs specifying `recoveryTarget`, `volumeSnapshots`, `skipVerify: true`, or `keepClusterFor` are automatically excluded from `RecoveryPolicy.status.lastDrill` and `cnpg_mint_drill_*` Prometheus SLA gauges. A manual `RecoveryRun` with only `spec.policyRef` updates `lastDrill` normally.
- **Inspecting inside quarantine (no port `5432` `NetworkPolicy` exposure required):** Read `status.clusterName` from the `RecoveryRun` and open an interactive `psql` shell directly in the primary pod:

```bash
kubectl exec -it -n cnpg-mint-quarantine <clusterName>-1 -c postgres -- psql -U postgres
```

- **Early teardown:** Delete the `RecoveryRun` to clean up the retained forensic cluster before `keepClusterFor` (`status.retainUntil`) elapses:

```bash
kubectl delete recoveryrun orders-db-pitr-forensics -n cnpg-mint-quarantine
```

## Observability (`status`, Kubernetes `Events`, and Prometheus Metrics)

- **Native Kubernetes `Events`:** Emitted on `RecoveryPolicy` and `RecoveryRun` lifecycle transitions (`kubectl describe recoverypolicy`, `kubectl describe recoveryrun`).
- **3-tier RPO source & rolling PITR / snapshot status:** `status.drill.rpoSource` (and `RecoveryPolicy.status.lastDrill.rpoSource`) records `Transaction` when derived from recovered WAL transaction logs, `BaseBackup` when an idle database falls back to `backup_label.old`, or `VolumeSnapshot` when a pure cold CSI snapshot restore falls back to CSI-reported `VolumeSnapshot.status.creationTime`. `RecoveryRun.status.effectiveTargetTime` records the resolved UTC target timestamp (and RPO anchor) for `targetTimeOffset` runs, and `RecoveryRun.status.volumeSnapshots` records the resolved CSI `VolumeSnapshot` names and `creationTime`.
- **Structured timings & per-check verification results:** `RecoveryRun.status.timings` reports `queueSeconds`, `restoreSeconds`, `verifySeconds`, `cleanupSeconds`, and `totalSeconds`; `status.drill` reports sanitized per-check `name`, `database`, `passed`, `durationMillis`, and `message` for `assertions` and opt-in `healthChecks` (`healthChecksPassed`), alongside `amcheckDurationMillis`, `schemaCheckPassed`, and `schemaCheckDurationMillis`.
- **Dynamic schedule SLA metrics:** In addition to `cnpg_mint_drill_*` and `cnpg_mint_runs_total`, the controller exports `cnpg_mint_policy_expected_interval_seconds`, `cnpg_mint_policy_next_schedule_timestamp_seconds`, and `cnpg_mint_policy_next_due_timestamp_seconds` so `CnpgMintDrillStale` adapts automatically to daily, weekly, or monthly cron schedules using `metrics.prometheusRule.staleGraceSeconds`.

## In-Cluster HTTP S3 (`ObjectStore`)

When your backup archive lives in an in-cluster S3-compatible service (such as RustFS or MinIO over plain HTTP), configure a read-only `Secret` (including `REGION` for S3 request signing) and `ObjectStore` in the quarantine namespace, and grant egress exclusively to those pods via `quarantineNetworkPolicies.objectStore.peers` (never applied to verification worker Jobs).

1. Create the read-only credentials `Secret` and `barmancloud.cnpg.io/v1` `ObjectStore`:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: orders-prod-ro-s3-creds
  namespace: cnpg-mint-quarantine
type: Opaque
stringData:
  ACCESS_KEY_ID: "REPLACE_WITH_RO_ACCESS_KEY"
  ACCESS_SECRET_KEY: "REPLACE_WITH_RO_SECRET_KEY"
  REGION: "us-east-1"
---
apiVersion: barmancloud.cnpg.io/v1
kind: ObjectStore
metadata:
  name: orders-prod-ro-store
  namespace: cnpg-mint-quarantine
spec:
  configuration:
    destinationPath: "s3://prod-pg-backups/orders/"
    endpointURL: "http://rustfs.storage.svc.cluster.local:9000"
    s3Credentials:
      accessKeyId:
        name: orders-prod-ro-s3-creds
        key: ACCESS_KEY_ID
      secretAccessKey:
        name: orders-prod-ro-s3-creds
        key: ACCESS_SECRET_KEY
      region:
        name: orders-prod-ro-s3-creds
        key: REGION
```

2. Allow ephemeral PostgreSQL pods in `cnpg-mint-quarantine` to reach the in-cluster S3 pods on port `9000` in your Helm `values.yaml`:

```yaml
quarantineNetworkPolicies:
  enabled: true
  kubeApiServer:
    cidrs:
      - 198.51.100.10/32
  objectStore:
    ports:
      - 9000
    cidrs: []
    peers:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: storage
        podSelector:
          matchLabels:
            app.kubernetes.io/name: rustfs
```

## OpenShift (`restricted-v2` SCC)

`cnpg-mint` and `cnpg-mint-worker` work out of the box under OpenShift's default `restricted-v2` Security Context Constraint with zero custom `SecurityContextConstraints` bindings:

- **Arbitrary UID compatibility:** Both the controller `Deployment` and verification worker `Job` pods set `runAsNonRoot: true`, `seccompProfile.type: RuntimeDefault`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, and `capabilities.drop: ["ALL"]` without pinning fixed `runAsUser`, `runAsGroup`, or `fsGroup` IDs. On vanilla Kubernetes (PSS `restricted`), containers run as the image's numeric `USER 65532:65532`; on OpenShift (`restricted-v2`), admission automatically assigns UIDs/GIDs from the project's `MustRunAsRange` allocation.
- **Quarantine `NetworkPolicy` on OpenShift (OVN-Kubernetes):** OpenShift CoreDNS pods run in `openshift-dns` with label `dns.operator.openshift.io/daemonset-dns: default` and listen on container port `5353` (post-DNAT). When enabling `quarantineNetworkPolicies`, override the DNS and CNPG operator namespace settings:

```yaml
quarantineNetworkPolicies:
  enabled: true
  cnpgSystemNamespace: openshift-operators # or cnpg-system depending on how CloudNativePG was installed
  dnsNamespace: openshift-dns
  dnsPodLabels:
    dns.operator.openshift.io/daemonset-dns: default
  dnsPorts:
    - 53
    - 5353
  kubeApiServer:
    cidrs:
      - 198.51.100.10/32
  objectStore:
    cidrs:
      - 203.0.113.20/32
```

## Uninstalling the Chart

```bash
helm uninstall cnpg-mint --namespace cnpg-mint-quarantine
```

> **Note:** Helm does not delete CustomResourceDefinitions (`recoverypolicies.cnpg-mint.io`, `recoveryruns.cnpg-mint.io`) on uninstall. Remove them manually if no longer needed.

## Configuration

The following table lists the configurable parameters of the `cnpg-mint` chart and their default values.

### Controller & Images

| Parameter | Description | Default |
|---|---|---|
| `replicaCount` | Number of controller-manager replicas | `1` |
| `image.repository` | Manager container image repository | `ghcr.io/dusyachkin/cnpg-mint` |
| `image.pullPolicy` | Manager image pull policy | `IfNotPresent` |
| `image.tag` | Manager image tag (defaults to chart `appVersion`) | `""` |
| `worker.image.repository` | Verification worker image repository | `ghcr.io/dusyachkin/cnpg-mint-worker` |
| `worker.image.tag` | Verification worker image tag (defaults to chart `appVersion`) | `""` |
| `imagePullSecrets` | Image pull secrets | `[]` |
| `controller.leaderElect` | Enable leader election for controller-manager | `true` |
| `controller.maxConcurrent` | Maximum number of concurrent DR drills | `1` |
| `controller.reaperInterval` | Interval for orphaned cluster/job cleanup Reaper | `1m` |
| `controller.extraArgs` | Extra CLI arguments passed to `/manager` | `[]` |

### ServiceAccount & RBAC

| Parameter | Description | Default |
|---|---|---|
| `serviceAccount.create` | Create ServiceAccount for the controller | `true` |
| `serviceAccount.automount` | Automount ServiceAccount token | `true` |
| `serviceAccount.annotations` | ServiceAccount annotations | `{}` |
| `serviceAccount.name` | Override ServiceAccount name | `""` |
| `rbac.create` | Create namespace-scoped Role & RoleBinding | `true` |

### Metrics & Monitoring

| Parameter | Description | Default |
|---|---|---|
| `metrics.enabled` | Expose Prometheus metrics endpoint | `true` |
| `metrics.secure` | Serve metrics over HTTPS with K8s authn/authz | `true` |
| `metrics.port` | Optional explicit metrics port override (uses `8443` for HTTPS or `8080` when `secure: false`) | `null` |
| `metrics.rbac.create` | Create RBAC for metrics authentication/authorization | `true` |
| `metrics.service.type` | Metrics Kubernetes Service type | `ClusterIP` |
| `metrics.service.annotations` | Metrics Service annotations | `{}` |
| `metrics.serviceMonitor.enabled` | Create Prometheus Operator `ServiceMonitor` | `false` |
| `metrics.serviceMonitor.namespace` | Optional namespace for `ServiceMonitor` | `""` |
| `metrics.serviceMonitor.interval` | Scrape interval | `30s` |
| `metrics.serviceMonitor.scrapeTimeout` | Scrape timeout | `10s` |
| `metrics.serviceMonitor.honorLabels` | Preserve exported metric labels such as `policy_namespace` without Prometheus prefixing | `false` |
| `metrics.serviceMonitor.additionalLabels` | Extra labels for `ServiceMonitor` discovery | `{}` |
| `metrics.serviceMonitor.insecureSkipVerify` | Skip TLS verification on self-signed HTTPS metrics endpoint | `true` |
| `metrics.prometheusRule.enabled` | Create Prometheus Operator `PrometheusRule` | `false` |
| `metrics.prometheusRule.namespace` | Optional namespace for `PrometheusRule` | `""` |
| `metrics.prometheusRule.additionalLabels` | Extra labels for `PrometheusRule` discovery | `{}` |
| `metrics.prometheusRule.staleGraceSeconds` | Grace period in seconds after a policy's next due cron slot (`cnpg_mint_policy_next_due_timestamp_seconds`) before `CnpgMintDrillStale` fires (also used as the threshold in the Grafana dashboard's `Overdue Drills` panel) | `43200` |
| `metrics.prometheusRule.staleThresholdSeconds` | Fallback age threshold in seconds for `CnpgMintDrillStale` when dynamic schedule metrics are unavailable | `129600` |
| `metrics.prometheusRule.additionalRules` | Extra alerting/recording rules appended to the `PrometheusRule` group | `[]` |
| `metrics.grafanaDashboard.enabled` | Create a ConfigMap containing the pre-built `cnpg-mint` Grafana dashboard JSON (requires `metrics.enabled: true`) | `false` |
| `metrics.grafanaDashboard.namespace` | Optional namespace for the Grafana dashboard ConfigMap | `""` |
| `metrics.grafanaDashboard.labels` | Labels applied to the Grafana dashboard ConfigMap (default enables `kube-prometheus-stack` sidecar discovery) | `{"grafana_dashboard": "1"}` |
| `metrics.grafanaDashboard.annotations` | Optional annotations on the Grafana dashboard ConfigMap (e.g. `grafana_folder`) | `{}` |

### Quarantine NetworkPolicies

| Parameter | Description | Default |
|---|---|---|
| `quarantineNetworkPolicies.enabled` | Create default-deny quarantine `NetworkPolicy` bundle | `false` |
| `quarantineNetworkPolicies.cnpgSystemNamespace` | Namespace where CloudNativePG operator runs | `cnpg-system` |
| `quarantineNetworkPolicies.dnsNamespace` | Namespace where cluster DNS pods run | `kube-system` |
| `quarantineNetworkPolicies.dnsPodLabels` | Label selector for DNS pods | `{"k8s-app": "kube-dns"}` |
| `quarantineNetworkPolicies.dnsPorts` | Destination DNS ports (UDP and TCP; set `[53, 5353]` on OpenShift `openshift-dns`) | `[53]` |
| `quarantineNetworkPolicies.kubeApiServer.ports` | Kubernetes API server ports | `[443, 6443]` |
| `quarantineNetworkPolicies.kubeApiServer.cidrs` | Post-DNAT Kubernetes API server CIDRs | `[]` |
| `quarantineNetworkPolicies.objectStore.ports` | Object storage egress ports (PG pods only) | `[443]` |
| `quarantineNetworkPolicies.objectStore.cidrs` | Read-only object storage CIDRs (PG pods only) | `[]` |
| `quarantineNetworkPolicies.objectStore.peers` | Read-only object storage `NetworkPolicyPeer` selectors (PG pods only) | `[]` |
| `quarantineNetworkPolicies.metricsIngress.enabled` | Allow ingress traffic to the manager metrics port | `true` |
| `quarantineNetworkPolicies.metricsIngress.namespaceSelector` | Namespace selector allowed to scrape manager metrics (`{}` allows all namespaces) | `{}` |

### Pod Scheduling, Resources & Security

| Parameter | Description | Default |
|---|---|---|
| `podAnnotations` | Extra annotations on controller pods | `{}` |
| `podLabels` | Extra labels on controller pods | `{}` |
| `priorityClassName` | PriorityClassName for controller pods | `""` |
| `podSecurityContext` | Pod-level security context (PSS `restricted`) | `runAsNonRoot: true`, `seccompProfile: RuntimeDefault` |
| `securityContext` | Container-level security context | `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `drop: [ALL]` |
| `resources` | CPU/memory requests and limits | `requests: 10m/64Mi`, `limits: 500m/128Mi` |
| `nodeSelector` | Node selector for controller pods | `{}` |
| `tolerations` | Tolerations for controller pods | `[]` |
| `affinity` | Affinity rules for controller pods | `{}` |
| `terminationGracePeriodSeconds` | Pod termination grace period in seconds | `10` |

## Links

- [GitHub Repository](https://github.com/Dusyachkin/cnpg-mint)
- [CSI VolumeSnapshot Recovery Examples](https://github.com/Dusyachkin/cnpg-mint/tree/main/examples/volumesnapshot)
- [pgBackRest & CNPG-I Plugin Recovery Examples](https://github.com/Dusyachkin/cnpg-mint/blob/main/examples/plugins/pgbackrest-policy.yaml)
- [PrometheusRule Alerting Examples](https://github.com/Dusyachkin/cnpg-mint/blob/main/examples/monitoring/prometheusrule.yaml)
- [Security Policy](https://github.com/Dusyachkin/cnpg-mint/blob/main/SECURITY.md)
