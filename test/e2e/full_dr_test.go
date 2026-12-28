//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/Dusyachkin/cnpg-mint/test/utils"
)

const (
	fullDRS3Namespace      = "e2e-s3"
	fullDRProdNamespace    = "e2e-prod"
	fullDRCNPGNamespace    = "cnpg-system"
	defaultS3Image         = "chrislusf/seaweedfs:latest"
	defaultCNPGPGImage     = "ghcr.io/cloudnative-pg/postgresql:18.1-system-trixie"
	defaultBarmanPluginURL = "https://github.com/cloudnative-pg/plugin-barman-cloud/releases/latest/download/manifest.yaml"
)

var _ = Describe("Full DR Stack", Ordered, Label("full-dr"), func() {
	var installedCertManager bool

	BeforeAll(func() {
		installedCertManager = ensureFullDRCertManager()
		installFullDRCloudNativePG()
		installFullDRBarmanCloudPlugin()
		deployFullDRS3Server()
		deployFullDRQuarantineOperator()
	})

	AfterAll(func() {
		cleanupFullDRNamespaces()
		if installedCertManager {
			utils.UninstallCertManager()
		}
	})

	It("should back up a production CNPG Cluster to S3 and verify quarantine DR recovery with RO creds", func() {
		s3Endpoint := fmt.Sprintf("http://s3.%s.svc.cluster.local:9000", fullDRS3Namespace)
		pgImage := envOrDefault("E2E_CNPG_POSTGRES_IMAGE", defaultCNPGPGImage)

		setupProductionCNPGCluster(s3Endpoint, pgImage)
		seedAndBackupProductionCluster()
		runAndAssertQuarantineFullDrill(s3Endpoint, pgImage)
	})
})

func envOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func ensureFullDRCertManager() bool {
	By("ensuring cert-manager is installed for CloudNativePG and barman-cloud plugin")
	if !utils.IsCertManagerCRDsInstalled() {
		Expect(utils.InstallCertManager()).To(Succeed(), "Failed to install cert-manager")
		waitForDeployment(fullDRCertManagerNS(), "cert-manager", 5*time.Minute)
		waitForDeployment(fullDRCertManagerNS(), "cert-manager-cainjector", 5*time.Minute)
		return true
	}
	return false
}

func fullDRCertManagerNS() string {
	return "cert-manager"
}

func waitForDeployment(ns, name string, timeout time.Duration) {
	cmd := exec.Command("kubectl", "wait", "deployment.apps/"+name,
		"--for=condition=Available",
		"-n", ns,
		fmt.Sprintf("--timeout=%s", timeout),
	)
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), fmt.Sprintf("Deployment %s/%s not Available", ns, name))
}

func installFullDRCloudNativePG() {
	By("installing CloudNativePG operator via Helm")
	repoCmd := exec.Command("helm", "repo", "add", "cnpg", "https://cloudnative-pg.github.io/charts", "--force-update")
	_, err := utils.Run(repoCmd)
	Expect(err).NotTo(HaveOccurred())

	args := []string{
		"upgrade", "--install", "cnpg", "cnpg/cloudnative-pg",
		"--namespace", fullDRCNPGNamespace,
		"--create-namespace",
		"--wait",
		"--timeout", "5m",
	}
	if ver := os.Getenv("E2E_CNPG_CHART_VERSION"); ver != "" {
		args = append(args, "--version", ver)
	}
	installCmd := exec.Command("helm", args...)
	_, err = utils.Run(installCmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to install CloudNativePG Helm chart")
}

func installFullDRBarmanCloudPlugin() {
	By("installing CNPG-I plugin-barman-cloud")
	manifestURL := envOrDefault("E2E_BARMAN_PLUGIN_MANIFEST_URL", defaultBarmanPluginURL)
	cmd := exec.Command("kubectl", "apply", "-f", manifestURL)
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "Failed to apply plugin-barman-cloud manifest")

	waitForDeployment(fullDRCNPGNamespace, "barman-cloud", 5*time.Minute)
}

func deployFullDRS3Server() {
	By("deploying in-cluster S3 storage with separate RW and RO credentials")
	s3Image := envOrDefault("E2E_S3_IMAGE", defaultS3Image)
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %[1]s
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: s3-iam-config
  namespace: %[1]s
data:
  s3.json: |
    {
      "identities": [
        {
          "name": "prod-rw",
          "credentials": [
            {"accessKey": "prod-rw-access", "secretKey": "prod-rw-secret"}
          ],
          "actions": ["Admin", "Read", "List", "Write", "Tagging"]
        },
        {
          "name": "quarantine-ro",
          "credentials": [
            {"accessKey": "quarantine-ro-access", "secretKey": "quarantine-ro-secret"}
          ],
          "actions": ["Read", "List"]
        }
      ]
    }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: s3
  namespace: %[1]s
spec:
  replicas: 1
  selector:
    matchLabels:
      app: s3
  template:
    metadata:
      labels:
        app: s3
    spec:
      containers:
        - name: seaweedfs
          image: %[2]s
          args:
            - server
            - -dir=/data
            - -s3
            - -s3.port=9000
            - -s3.config=/etc/seaweedfs/s3.json
          ports:
            - containerPort: 9000
              name: s3
          readinessProbe:
            tcpSocket:
              port: 9000
            initialDelaySeconds: 2
            periodSeconds: 2
          volumeMounts:
            - name: data
              mountPath: /data
            - name: config
              mountPath: /etc/seaweedfs
              readOnly: true
      volumes:
        - name: data
          emptyDir: {}
        - name: config
          configMap:
            name: s3-iam-config
---
apiVersion: v1
kind: Service
metadata:
  name: s3
  namespace: %[1]s
spec:
  selector:
    app: s3
  ports:
    - name: s3
      port: 9000
      targetPort: 9000
`, fullDRS3Namespace, s3Image)

	Expect(kubectlApplyManifest(manifest)).To(Succeed())
	waitForDeployment(fullDRS3Namespace, "s3", 3*time.Minute)

	By("creating pg-backups S3 bucket")
	Eventually(func(g Gomega) {
		mkBucket := exec.Command("kubectl", "exec", "-n", fullDRS3Namespace, "deploy/s3", "--",
			"sh", "-c", "printf 's3.bucket.create -name pg-backups\n' | weed shell -master=127.0.0.1:9333")
		_, err := utils.Run(mkBucket)
		g.Expect(err).NotTo(HaveOccurred())
	}, time.Minute, 2*time.Second).Should(Succeed())
}

func deployFullDRQuarantineOperator() {
	By("creating PSS-restricted quarantine namespace and deploying cnpg-mint")
	nsYAML := fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %s
  labels:
    pod-security.kubernetes.io/enforce: restricted
`, namespace)
	Expect(kubectlApplyManifest(nsYAML)).To(Succeed())

	installCmd := exec.Command("make", "install")
	_, err := utils.Run(installCmd)
	Expect(err).NotTo(HaveOccurred())

	deployCmd := exec.Command("make", "deploy",
		fmt.Sprintf("IMG=%s", managerImage),
		fmt.Sprintf("WORKER_IMG=%s", workerImage),
	)
	_, err = utils.Run(deployCmd)
	Expect(err).NotTo(HaveOccurred())

	waitForDeployment(namespace, "cnpg-mint-controller-manager", 3*time.Minute)
}

func setupProductionCNPGCluster(s3Endpoint, pgImage string) {
	By("creating production namespace, RW ObjectStore, and CloudNativePG Cluster")
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %[1]s
---
apiVersion: v1
kind: Secret
metadata:
  name: prod-s3-creds
  namespace: %[1]s
type: Opaque
stringData:
  ACCESS_KEY_ID: prod-rw-access
  ACCESS_SECRET_KEY: prod-rw-secret
  REGION: us-east-1
---
apiVersion: barmancloud.cnpg.io/v1
kind: ObjectStore
metadata:
  name: prod-store
  namespace: %[1]s
spec:
  configuration:
    destinationPath: s3://pg-backups/orders/
    endpointURL: %[2]s
    s3Credentials:
      accessKeyId:
        name: prod-s3-creds
        key: ACCESS_KEY_ID
      secretAccessKey:
        name: prod-s3-creds
        key: ACCESS_SECRET_KEY
      region:
        name: prod-s3-creds
        key: REGION
---
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: orders-pg
  namespace: %[1]s
spec:
  instances: 1
  imageName: %[3]s
  storage:
    size: 1Gi
  plugins:
    - name: barman-cloud.cloudnative-pg.io
      isWALArchiver: true
      parameters:
        barmanObjectName: prod-store
`, fullDRProdNamespace, s3Endpoint, pgImage)

	Expect(kubectlApplyManifest(manifest)).To(Succeed())

	By("waiting for production CloudNativePG Cluster orders-pg to become healthy")
	Eventually(func(g Gomega) {
		phase, err := kubectlGetJSONPath(fullDRProdNamespace, "cluster.postgresql.cnpg.io", "orders-pg", "{.status.phase}")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(phase).To(Equal("Cluster in healthy state"))
	}, 6*time.Minute, 3*time.Second).Should(Succeed())
}

func seedAndBackupProductionCluster() {
	By("seeding initial data into orders-pg-1 before base backup")
	seedCmd := exec.Command("kubectl", "exec", "-n", fullDRProdNamespace, "orders-pg-1", "-c", "postgres", "--",
		"psql", "-U", "postgres", "-d", "app", "-c",
		"CREATE TABLE public.dr_orders (id int PRIMARY KEY, total int NOT NULL); "+
			"INSERT INTO public.dr_orders VALUES (1, 50), (2, 100);")
	_, err := utils.Run(seedCmd)
	Expect(err).NotTo(HaveOccurred())

	By("taking an on-demand base Backup via barman-cloud plugin")
	backupYAML := fmt.Sprintf(`apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata:
  name: orders-pg-backup-1
  namespace: %s
spec:
  method: plugin
  pluginConfiguration:
    name: barman-cloud.cloudnative-pg.io
  cluster:
    name: orders-pg
`, fullDRProdNamespace)
	Expect(kubectlApplyManifest(backupYAML)).To(Succeed())

	Eventually(func(g Gomega) {
		phase, err := kubectlGetJSONPath(
			fullDRProdNamespace, "backup.postgresql.cnpg.io", "orders-pg-backup-1", "{.status.phase}",
		)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(phase).To(Equal("completed"))
	}, 5*time.Minute, 3*time.Second).Should(Succeed())

	By("recording a post-backup WAL transaction and forcing WAL archive switch")
	postBackupCmd := exec.Command("kubectl", "exec", "-n", fullDRProdNamespace, "orders-pg-1", "-c", "postgres", "--",
		"psql", "-U", "postgres", "-d", "app", "-c",
		"INSERT INTO public.dr_orders VALUES (3, 150); SELECT pg_switch_wal(); CHECKPOINT;")
	_, err = utils.Run(postBackupCmd)
	Expect(err).NotTo(HaveOccurred())

	By("waiting for the post-backup WAL segment to finish archiving")
	Eventually(func(g Gomega) {
		readyCmd := exec.Command("kubectl", "exec", "-n", fullDRProdNamespace, "orders-pg-1", "-c", "postgres", "--",
			"psql", "-tAc", "SELECT count(*) FROM pg_ls_archive_statusdir() WHERE name LIKE '%.ready'")
		out, err := utils.Run(readyCmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(out).To(ContainSubstring("0"))
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

func runAndAssertQuarantineFullDrill(s3Endpoint, pgImage string) {
	const (
		policyName = "orders-full-dr"
		runName    = "orders-full-dr-run-1"
	)

	By("applying read-only ObjectStore, RecoveryPolicy, and RecoveryRun in quarantine")
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Secret
metadata:
  name: orders-ro-s3-creds
  namespace: %[1]s
type: Opaque
stringData:
  ACCESS_KEY_ID: quarantine-ro-access
  ACCESS_SECRET_KEY: quarantine-ro-secret
  REGION: us-east-1
---
apiVersion: barmancloud.cnpg.io/v1
kind: ObjectStore
metadata:
  name: orders-ro-store
  namespace: %[1]s
spec:
  configuration:
    destinationPath: s3://pg-backups/orders/
    endpointURL: %[2]s
    s3Credentials:
      accessKeyId:
        name: orders-ro-s3-creds
        key: ACCESS_KEY_ID
      secretAccessKey:
        name: orders-ro-s3-creds
        key: ACCESS_SECRET_KEY
      region:
        name: orders-ro-s3-creds
        key: REGION
---
apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryPolicy
metadata:
  name: %[3]s
  namespace: %[1]s
spec:
  schedule: "0 4 * * *"
  concurrencyPolicy: Forbid
  source:
    barmanObjectStore:
      objectStoreName: orders-ro-store
      serverName: orders-pg
  recovery:
    imageName: %[4]s
    storageSize: 1Gi
  verify:
    enabled: true
    requireRPO: true
    rtoThreshold: 10m
    rpoThreshold: 1h
    amcheck:
      mode: btree
      jobs: 1
    schemaCheck:
      enabled: true
    healthChecks:
      invalidIndexes: true
    assertions:
      - name: post-backup-wal-replayed
        database: app
        query: "SELECT count(*) = 3 FROM public.dr_orders"
---
apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryRun
metadata:
  name: %[5]s
  namespace: %[1]s
spec:
  policyRef:
    name: %[3]s
`, namespace, s3Endpoint, policyName, pgImage, runName)

	Expect(kubectlApplyManifest(manifest)).To(Succeed())

	By("waiting for full quarantine DR drill RecoveryRun to reach Succeeded")
	Eventually(func(g Gomega) {
		phase, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.phase}")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(phase).To(Equal("Succeeded"))
	}, 8*time.Minute, 3*time.Second).Should(Succeed())

	By("verifying Transaction RPO extraction, all verification checks, and quarantine cleanup")
	passed, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.passed}")
	Expect(err).NotTo(HaveOccurred())
	Expect(passed).To(Equal("true"))

	rpoSource, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.rpoSource}")
	Expect(err).NotTo(HaveOccurred())
	Expect(rpoSource).To(Equal("Transaction"))

	clusterName, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.clusterName}")
	Expect(err).NotTo(HaveOccurred())
	Expect(clusterName).NotTo(BeEmpty())

	Eventually(func(g Gomega) {
		_, err := kubectlGetJSONPath(namespace, "cluster.postgresql.cnpg.io", clusterName, "{.metadata.name}")
		g.Expect(err).To(HaveOccurred(), "quarantine Cluster should be cleaned up")
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

func cleanupFullDRNamespaces() {
	_, _ = utils.Run(exec.Command("make", "undeploy", "ignore-not-found=true"))
	_, _ = utils.Run(exec.Command("make", "uninstall", "ignore-not-found=true"))
	for _, ns := range []string{namespace, fullDRProdNamespace, fullDRS3Namespace} {
		_, _ = utils.Run(exec.Command("kubectl", "delete", "ns", ns, "--ignore-not-found=true"))
	}
}
