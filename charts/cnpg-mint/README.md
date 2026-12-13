# cnpg-mint Helm Chart

> **Status: Alpha (`v1alpha1`)** — `cnpg-mint` is under active development. CRD schemas and Helm values may evolve before `v1beta1`. Always run it in a dedicated quarantine namespace with **read-only** backup credentials.

Automated disaster recovery (DR) verification operator for [CloudNativePG](https://cloudnative-pg.io/).

**cnpg-mint** periodically restores PostgreSQL backups into an isolated quarantine namespace, runs structural corruption checks (`pg_amcheck`) and fail-closed read-only SQL assertions, measures real **RTO** and **RPO** from PostgreSQL recovery logs, exports Prometheus metrics, and cleans up all ephemeral resources automatically.

## Prerequisites

- Kubernetes `1.28+`
- Helm `3.14+`
- [CloudNativePG](https://cloudnative-pg.io/) operator installed
- A dedicated **read-only** `ObjectStore` (e.g., via `plugin-barman-cloud`) in the quarantine namespace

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
        query: "SELECT count(*) > 0 FROM orders"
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
| `controller.watchNamespaces` | Comma-separated namespaces to watch (defaults to release namespace) | `""` |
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
| `metrics.port` | Metrics port (uses `8443` for HTTPS or `8080` when `secure: false`) | `8443` |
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
| `metrics.prometheusRule.staleThresholdSeconds` | Age threshold in seconds before `CnpgMintDrillStale` fires | `129600` |
| `metrics.prometheusRule.additionalRules` | Extra alerting/recording rules appended to the `PrometheusRule` group | `[]` |

### Quarantine NetworkPolicies

| Parameter | Description | Default |
|---|---|---|
| `quarantineNetworkPolicies.enabled` | Create default-deny quarantine `NetworkPolicy` bundle | `false` |
| `quarantineNetworkPolicies.cnpgSystemNamespace` | Namespace where CloudNativePG operator runs | `cnpg-system` |
| `quarantineNetworkPolicies.dnsNamespace` | Namespace where cluster DNS pods run | `kube-system` |
| `quarantineNetworkPolicies.dnsPodLabels` | Label selector for DNS pods | `{"k8s-app": "kube-dns"}` |
| `quarantineNetworkPolicies.kubeApiServer.port` | Kubernetes API server port | `6443` |
| `quarantineNetworkPolicies.kubeApiServer.cidrs` | Post-DNAT Kubernetes API server CIDRs | `[]` |
| `quarantineNetworkPolicies.objectStore.ports` | Object storage egress ports (PG pods only) | `[443]` |
| `quarantineNetworkPolicies.objectStore.cidrs` | Read-only object storage CIDRs (PG pods only) | `[]` |
| `quarantineNetworkPolicies.metricsIngressNamespaceSelector` | Namespace selector allowed to scrape manager metrics | `{}` |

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
- [PrometheusRule Alerting Examples](https://github.com/Dusyachkin/cnpg-mint/blob/main/examples/monitoring/prometheusrule.yaml)
- [Security Policy](https://github.com/Dusyachkin/cnpg-mint/blob/main/SECURITY.md)
