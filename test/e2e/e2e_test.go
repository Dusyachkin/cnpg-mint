//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/Dusyachkin/cnpg-mint/test/utils"
)

// namespace where the project is deployed in
const namespace = "cnpg-mint-quarantine"

// cnpgClusterCRDPath is the fixture CRD applied for e2e manager startup
const cnpgClusterCRDPath = "internal/controller/testdata/cnpg_cluster_crd.yaml"

// serviceAccountName created for the project
const serviceAccountName = "cnpg-mint-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "cnpg-mint-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "cnpg-mint-metrics-binding"

var _ = Describe("Manager", Ordered, func() {
	var controllerPodName string

	// Before running the tests, set up the environment by creating the namespace,
	// enforce the restricted security policy to the namespace, installing CRDs,
	// and deploying the controller.
	BeforeAll(func() {
		By("creating manager namespace")
		createNsCmd := exec.Command("kubectl", "create", "ns", namespace, "--dry-run=client", "-o", "yaml")
		nsManifest, err := utils.Run(createNsCmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to render namespace manifest")
		applyNsCmd := exec.Command("kubectl", "apply", "-f", "-")
		applyNsCmd.Stdin = strings.NewReader(nsManifest)
		_, err = utils.Run(applyNsCmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to apply namespace")

		By("labeling the namespace to enforce the restricted security policy")
		cmd := exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

		By("installing CloudNativePG Cluster CRD fixture")
		cmd = exec.Command("kubectl", "apply", "-f", cnpgClusterCRDPath)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CloudNativePG Cluster CRD fixture")

		By("installing CRDs")
		cmd = exec.Command("make", "install")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		cmd = exec.Command("make", "deploy",
			fmt.Sprintf("IMG=%s", managerImage),
			fmt.Sprintf("WORKER_IMG=%s", workerImage),
		)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func() {
		By("cleaning up the curl pod for metrics")
		cmd := exec.Command("kubectl", "delete", "pod",
			"curl-metrics", "curl-metrics-drill", "-n", namespace, "--ignore-not-found=true")
		_, _ = utils.Run(cmd)

		By("cleaning up the metrics ClusterRoleBinding")
		cmd = exec.Command("kubectl", "delete", "clusterrolebinding", metricsRoleBindingName, "--ignore-not-found=true")
		_, _ = utils.Run(cmd)

		By("undeploying the controller-manager")
		cmd = exec.Command("make", "undeploy", "ignore-not-found=true")
		_, _ = utils.Run(cmd)

		By("uninstalling CRDs")
		cmd = exec.Command("make", "uninstall", "ignore-not-found=true")
		_, _ = utils.Run(cmd)

		By("removing CloudNativePG Cluster CRD fixture")
		cmd = exec.Command("kubectl", "delete", "--ignore-not-found=true", "-f", cnpgClusterCRDPath)
		_, _ = utils.Run(cmd)

		By("removing manager namespace")
		cmd = exec.Command("kubectl", "delete", "ns", namespace, "--ignore-not-found=true")
		_, _ = utils.Run(cmd)
	})

	// After each test, check for failures and collect logs, events,
	// and pod descriptions for debugging.
	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			By("Fetching controller manager pod logs")
			cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
			controllerLogs, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s", err)
			}

			By("Fetching Kubernetes events")
			cmd = exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")
			eventsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s", err)
			}

			By("Fetching curl-metrics logs")
			cmd = exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
			metricsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n %s", metricsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get curl-metrics logs: %s", err)
			}

			By("Fetching controller manager pod description")
			cmd = exec.Command("kubectl", "describe", "pod", controllerPodName, "-n", namespace)
			podDescription, err := utils.Run(cmd)
			if err == nil {
				fmt.Println("Pod description:\n", podDescription)
			} else {
				fmt.Println("Failed to describe controller pod")
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", func() {
			By("validating that the controller-manager pod is running as expected")
			verifyControllerUp := func(g Gomega) {
				By("getting the name of the controller-manager pod")
				cmd := exec.Command("kubectl", "get",
					"pods", "-l", "control-plane=controller-manager",
					"-o", "go-template={{ range .items }}"+
						"{{ if not .metadata.deletionTimestamp }}"+
						"{{ .metadata.name }}"+
						"{{ \"\\n\" }}{{ end }}{{ end }}",
					"-n", namespace,
				)

				podOutput, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				podNames := utils.GetNonEmptyLines(podOutput)
				g.Expect(podNames).To(HaveLen(1), "expected 1 controller pod running")
				controllerPodName = podNames[0]
				g.Expect(controllerPodName).To(ContainSubstring("controller-manager"))

				By("validating the pod's status")
				cmd = exec.Command("kubectl", "get",
					"pods", controllerPodName, "-o", "jsonpath={.status.phase}",
					"-n", namespace,
				)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Running"), "Incorrect controller-manager pod status")
			}
			Eventually(verifyControllerUp).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func() {
			By("creating a ClusterRoleBinding for the service account to allow access to metrics")
			cmd := exec.Command("kubectl", "create", "clusterrolebinding", metricsRoleBindingName,
				"--clusterrole=cnpg-mint-metrics-reader",
				fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
			)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")

			By("validating that the metrics service is available")
			cmd = exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			By("getting the service account token")
			token, err := serviceAccountToken()
			Expect(err).NotTo(HaveOccurred())
			Expect(token).NotTo(BeEmpty())

			By("ensuring the controller pod is ready")
			verifyControllerPodReady := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", controllerPodName, "-n", namespace,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"), "Controller pod not ready")
			}
			Eventually(verifyControllerPodReady, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			verifyMetricsServerStarted := func(g Gomega) {
				cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}
			Eventually(verifyMetricsServerStarted, 3*time.Minute, time.Second).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("creating the curl-metrics pod to access the metrics endpoint")
			curlScript := fmt.Sprintf(
				"for i in $(seq 1 30); do curl -v -k -H 'Authorization: Bearer %s' "+
					"https://%s.%s.svc.cluster.local:8443/metrics && exit 0 || sleep 2; done; exit 1",
				token, metricsServiceName, namespace,
			)
			cmd = exec.Command("kubectl", "run", "curl-metrics", "--restart=Never",
				"--namespace", namespace,
				"--image=curlimages/curl:latest",
				"--overrides",
				fmt.Sprintf(`{
					"spec": {
						"containers": [{
							"name": "curl",
							"image": "curlimages/curl:latest",
							"command": ["/bin/sh", "-c"],
							"args": [%q],
							"securityContext": {
								"readOnlyRootFilesystem": true,
								"allowPrivilegeEscalation": false,
								"capabilities": {
									"drop": ["ALL"]
								},
								"runAsNonRoot": true,
								"runAsUser": 1000,
								"seccompProfile": {
									"type": "RuntimeDefault"
								}
							}
						}],
						"serviceAccountName": "%s"
					}
				}`, curlScript, serviceAccountName))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create curl-metrics pod")

			By("waiting for the curl-metrics pod to complete.")
			verifyCurlUp := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pods", "curl-metrics",
					"-o", "jsonpath={.status.phase}",
					"-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Succeeded"), "curl pod in wrong status")
			}
			Eventually(verifyCurlUp, 5*time.Minute).Should(Succeed())

			By("getting the metrics by checking curl-metrics logs")
			verifyMetricsAvailable := func(g Gomega) {
				metricsOutput, err := getMetricsOutput()
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
				g.Expect(metricsOutput).NotTo(BeEmpty())
				g.Expect(metricsOutput).To(ContainSubstring("< HTTP/1.1 200 OK"))
			}
			Eventually(verifyMetricsAvailable, 2*time.Minute).Should(Succeed())
		})

		// +kubebuilder:scaffold:e2e-webhooks-checks

		It("should reconcile RecoveryPolicy and RecoveryRun with worker verification and arbitrary UID", func() {
			const (
				policyName    = "e2e-orders-dr"
				runName       = "e2e-orders-dr-manual-1"
				arbUIDJobName = "e2e-arbitrary-uid-verify"
				pgPassword    = "e2e-quarantine-secret"
			)

			var clusterName string
			defer func() {
				_ = exec.Command("kubectl", "delete", "job", arbUIDJobName,
					"-n", namespace, "--ignore-not-found=true").Run()
				_ = exec.Command("kubectl", "delete", "recoveryrun", runName,
					"-n", namespace, "--ignore-not-found=true").Run()
				_ = exec.Command("kubectl", "delete", "recoverypolicy", policyName,
					"-n", namespace, "--ignore-not-found=true").Run()
				if clusterName != "" {
					cleanupSimulatedCNPGPrimary(namespace, clusterName)
				}
			}()

			By("applying a RecoveryPolicy CR with pg_amcheck, schemaCheck, healthChecks, and SQL assertions")
			policyYAML := fmt.Sprintf(`apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryPolicy
metadata:
  name: %s
  namespace: %s
spec:
  schedule: "0 3 * * *"
  concurrencyPolicy: Forbid
  source:
    barmanObjectStore:
      objectStoreName: e2e-orders-ro-store
      serverName: orders-pg
  recovery:
    imageName: %s
    storageSize: 1Gi
  verify:
    enabled: true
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
      - name: orders-seeded
        database: postgres
        query: "SELECT EXISTS (SELECT 1 FROM public.e2e_orders WHERE amount = 100)"
`, policyName, namespace, e2ePostgresImage)
			Expect(kubectlApplyManifest(policyYAML)).To(Succeed())

			By("verifying RecoveryPolicy reaches ScheduleValid=True with nextScheduleTime")
			Eventually(func(g Gomega) {
				schedStatus, err := kubectlGetJSONPath(
					namespace, "recoverypolicy", policyName,
					"{.status.conditions[?(@.type=='ScheduleValid')].status}",
				)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(schedStatus).To(Equal("True"))

				nextSched, err := kubectlGetJSONPath(namespace, "recoverypolicy", policyName, "{.status.nextScheduleTime}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(nextSched).NotTo(BeEmpty())
			}, time.Minute, time.Second).Should(Succeed())

			By("creating an on-demand RecoveryRun")
			runYAML := fmt.Sprintf(`apiVersion: cnpg-mint.io/v1alpha1
kind: RecoveryRun
metadata:
  name: %s
  namespace: %s
spec:
  policyRef:
    name: %s
`, runName, namespace, policyName)
			Expect(kubectlApplyManifest(runYAML)).To(Succeed())

			By("waiting for RecoveryRun to add finalizer, enter Restoring, and create the quarantine CNPG Cluster CR")
			Eventually(func(g Gomega) {
				finalizers, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.metadata.finalizers}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(finalizers).To(ContainSubstring("cnpg-mint.io/finalizer"))

				phase, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.phase}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(phase).To(Equal("Restoring"))

				clusterName, err = kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.clusterName}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(clusterName).NotTo(BeEmpty())

				source, err := kubectlGetJSONPath(namespace, "cluster.postgresql.cnpg.io", clusterName,
					"{.spec.bootstrap.recovery.source}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(source).To(Equal("origin"))

				superuser, err := kubectlGetJSONPath(namespace, "cluster.postgresql.cnpg.io", clusterName,
					"{.spec.enableSuperuserAccess}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(superuser).To(Equal("true"))
			}, time.Minute, time.Second).Should(Succeed())

			By("deploying a PSS-restricted TLS PostgreSQL primary fixture for the quarantine Cluster")
			Expect(deploySimulatedCNPGPrimary(namespace, clusterName, pgPassword)).To(Succeed())

			Eventually(func(g Gomega) {
				ready, err := kubectlGetJSONPath(namespace, "pod", clusterName+"-1",
					"{.status.conditions[?(@.type=='Ready')].status}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(ready).To(Equal("True"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("verifying cnpg-mint-worker succeeds under an arbitrary OpenShift-style UID (1000700000:0)")
			Expect(runArbitraryUIDWorkerJob(namespace, arbUIDJobName, clusterName)).To(Succeed())
			Eventually(func(g Gomega) {
				succeeded, err := kubectlGetJSONPath(namespace, "job", arbUIDJobName, "{.status.succeeded}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(succeeded).To(Equal("1"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("marking the quarantine Cluster CR healthy so RecoveryRun transitions through Verifying and CleaningUp")
			patchCmd := exec.Command("kubectl", "patch", "cluster.postgresql.cnpg.io", clusterName,
				"-n", namespace,
				"--subresource=status",
				"--type=merge",
				"-p", `{"status":{"phase":"Cluster in healthy state"}}`,
			)
			_, err := utils.Run(patchCmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for RecoveryRun to complete verification and reach Succeeded")
			Eventually(func(g Gomega) {
				phase, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.phase}")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(phase).To(Equal("Succeeded"))
			}, 3*time.Minute, 2*time.Second).Should(Succeed())

			By("verifying drill outcomes, BaseBackup RPO fallback, and ephemeral resource cleanup")
			drillPassed, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.passed}")
			Expect(err).NotTo(HaveOccurred())
			Expect(drillPassed).To(Equal("true"))

			amcheckPassed, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.amcheckPassed}")
			Expect(err).NotTo(HaveOccurred())
			Expect(amcheckPassed).To(Equal("true"))

			schemaPassed, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.schemaCheckPassed}")
			Expect(err).NotTo(HaveOccurred())
			Expect(schemaPassed).To(Equal("true"))

			healthPassed, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.healthChecksPassed}")
			Expect(err).NotTo(HaveOccurred())
			Expect(healthPassed).To(Equal("true"))

			assertPassed, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.assertionsPassed}")
			Expect(err).NotTo(HaveOccurred())
			Expect(assertPassed).To(Equal("true"))

			rpoSource, err := kubectlGetJSONPath(namespace, "recoveryrun", runName, "{.status.drill.rpoSource}")
			Expect(err).NotTo(HaveOccurred())
			Expect(rpoSource).To(Equal("BaseBackup"))

			policyDrillPassed, err := kubectlGetJSONPath(namespace, "recoverypolicy", policyName, "{.status.lastDrill.passed}")
			Expect(err).NotTo(HaveOccurred())
			Expect(policyDrillPassed).To(Equal("true"))

			Eventually(func(g Gomega) {
				_, clusterErr := kubectlGetJSONPath(namespace, "cluster.postgresql.cnpg.io", clusterName, "{.metadata.name}")
				g.Expect(clusterErr).To(HaveOccurred(), "ephemeral Cluster CR should be deleted")

				_, jobErr := kubectlGetJSONPath(namespace, "job", clusterName+"-verify", "{.metadata.name}")
				g.Expect(jobErr).To(HaveOccurred(), "ephemeral verify Job should be deleted")
			}, time.Minute, time.Second).Should(Succeed())

			By("verifying Prometheus policy and drill SLA metrics on :8443/metrics")
			token, err := serviceAccountToken()
			Expect(err).NotTo(HaveOccurred())
			metricsSnap := scrapeMetricsEndpoint("curl-metrics-drill", token)
			Expect(metricsSnap).To(ContainSubstring(fmt.Sprintf(
				`cnpg_mint_policy_schedule_valid{policy=%q,policy_namespace=%q} 1`, policyName, namespace)))
			Expect(metricsSnap).To(ContainSubstring(fmt.Sprintf(
				`cnpg_mint_drill_status{policy=%q,policy_namespace=%q} 1`, policyName, namespace)))
			Expect(metricsSnap).To(ContainSubstring(fmt.Sprintf(
				`cnpg_mint_runs_total{phase="Succeeded",policy=%q,policy_namespace=%q,result="succeeded"} 1`,
				policyName, namespace)))

			By("deleting RecoveryRun and RecoveryPolicy and verifying finalizer cleanup")
			delRunCmd := exec.Command("kubectl", "delete", "recoveryrun", runName, "-n", namespace, "--wait=true")
			_, err = utils.Run(delRunCmd)
			Expect(err).NotTo(HaveOccurred())

			delPolCmd := exec.Command("kubectl", "delete", "recoverypolicy", policyName, "-n", namespace, "--wait=true")
			_, err = utils.Run(delPolCmd)
			Expect(err).NotTo(HaveOccurred())
		})
	})
})

// serviceAccountToken returns a token for the specified service account in the given namespace.
// It uses the Kubernetes TokenRequest API to generate a token by directly sending a request
// and parsing the resulting token from the API response.
func serviceAccountToken() (string, error) {
	const tokenRequestRawString = `{
		"apiVersion": "authentication.k8s.io/v1",
		"kind": "TokenRequest"
	}`

	By("creating temporary file to store the token request")
	secretName := fmt.Sprintf("%s-token-request", serviceAccountName)
	tokenRequestFile := filepath.Join("/tmp", secretName)
	err := os.WriteFile(tokenRequestFile, []byte(tokenRequestRawString), os.FileMode(0o644))
	if err != nil {
		return "", err
	}

	var out string
	verifyTokenCreation := func(g Gomega) {
		By("executing kubectl command to create the token")
		cmd := exec.Command("kubectl", "create", "--raw", fmt.Sprintf(
			"/api/v1/namespaces/%s/serviceaccounts/%s/token",
			namespace,
			serviceAccountName,
		), "-f", tokenRequestFile)

		output, err := cmd.CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred())

		By("parsing the JSON output to extract the token")
		var token tokenRequest
		err = json.Unmarshal(output, &token)
		g.Expect(err).NotTo(HaveOccurred())

		out = token.Status.Token
	}
	Eventually(verifyTokenCreation).Should(Succeed())

	return out, err
}

// getMetricsOutput retrieves and returns the logs from the curl pod used to access the metrics endpoint.
func getMetricsOutput() (string, error) {
	By("getting the curl-metrics logs")
	cmd := exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
	return utils.Run(cmd)
}

// tokenRequest is a simplified representation of the Kubernetes TokenRequest API response,
// containing only the token field that we need to extract.
type tokenRequest struct {
	Status struct {
		Token string `json:"token"`
	} `json:"status"`
}
