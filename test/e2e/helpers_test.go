//go:build e2e

package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/Dusyachkin/cnpg-mint/test/utils"
)

const (
	e2ePostgresImage  = "postgres:18-alpine"
	e2eCurlImage      = "curlimages/curl:latest"
	e2eArbitraryOSUID = 1000700000
)

func kubectlApplyManifest(manifest string) error {
	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(manifest)
	_, err := utils.Run(cmd)
	return err
}

func kubectlGetJSONPath(ns, resource, name, jsonPath string) (string, error) {
	args := []string{"get", resource, name, "-o", fmt.Sprintf("jsonpath=%s", jsonPath)}
	if ns != "" {
		args = append(args, "-n", ns)
	}
	cmd := exec.Command("kubectl", args...)
	out, err := utils.Run(cmd)
	return strings.TrimSpace(out), err
}

func generateServerTLSBundle(clusterName, ns string) (string, string, string, error) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", "", "", err
	}
	now := time.Now().UTC()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: clusterName + "-ca"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return "", "", "", err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return "", "", "", err
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", "", "", err
	}
	rwHost := clusterName + "-rw"
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: rwHost},
		DNSNames: []string{
			rwHost,
			fmt.Sprintf("%s.%s", rwHost, ns),
			fmt.Sprintf("%s.%s.svc", rwHost, ns),
			fmt.Sprintf("%s.%s.svc.cluster.local", rwHost, ns),
		},
		NotBefore:   now.Add(-5 * time.Minute),
		NotAfter:    now.Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		return "", "", "", err
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		return "", "", "", err
	}

	caPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}))
	srvCertPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}))
	srvKeyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}))
	return caPEM, srvCertPEM, srvKeyPEM, nil
}

func indentPEM(raw string, spaces int) string {
	pad := strings.Repeat(" ", spaces)
	lines := strings.Split(strings.TrimRight(raw, "\n"), "\n")
	for i := range lines {
		lines[i] = pad + lines[i]
	}
	return strings.Join(lines, "\n")
}

// deploySimulatedCNPGPrimary stands up a PSS-restricted PostgreSQL 18 primary pod,
// read-write Service, CA Secret, and superuser Secret matching CNPG naming conventions
// so RecoveryRunReconciler and cnpg-mint-worker execute real TLS verification checks
// without requiring the full CloudNativePG operator in PR smoke tests.
func deploySimulatedCNPGPrimary(ns, clusterName, password string) error {
	caPEM, certPEM, keyPEM, err := generateServerTLSBundle(clusterName, ns)
	if err != nil {
		return fmt.Errorf("generate TLS bundle: %w", err)
	}
	baseBackupTS := time.Now().UTC().Add(-90 * time.Second).Format(time.RFC3339)

	manifest := fmt.Sprintf(`apiVersion: v1
kind: Secret
metadata:
  name: %[1]s-ca
  namespace: %[2]s
type: Opaque
stringData:
  ca.crt: |
%[3]s
---
apiVersion: v1
kind: Secret
metadata:
  name: %[1]s-server-tls
  namespace: %[2]s
type: Opaque
stringData:
  server.crt: |
%[4]s
  server.key: |
%[5]s
---
apiVersion: v1
kind: Secret
metadata:
  name: %[1]s-superuser
  namespace: %[2]s
type: kubernetes.io/basic-auth
stringData:
  username: postgres
  password: %[6]q
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: %[1]s-init
  namespace: %[2]s
data:
  01-seed.sql: |
    CREATE TABLE IF NOT EXISTS public.e2e_orders (
      id integer PRIMARY KEY,
      amount integer NOT NULL
    );
    INSERT INTO public.e2e_orders (id, amount) VALUES (1, 100)
    ON CONFLICT (id) DO NOTHING;
  02-backup-label.sh: |
    #!/bin/sh
    set -eu
    cat <<'EOF' > "$PGDATA/backup_label.old"
    START WAL LOCATION: 0/2000028 (file 000000010000000000000002)
    START TIME: %[7]s
    EOF
---
apiVersion: v1
kind: Pod
metadata:
  name: %[1]s-1
  namespace: %[2]s
  labels:
    e2e.cnpg-mint.io/fixture: %[1]s
spec:
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 70
    runAsGroup: 70
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: postgres
      image: %[8]s
      command:
        - /bin/sh
        - -c
        - |
          cp /tls-src/server.crt /tmp/server.crt &&
          cp /tls-src/server.key /tmp/server.key &&
          chmod 0600 /tmp/server.key &&
          exec docker-entrypoint.sh postgres \
            -c ssl=on \
            -c ssl_cert_file=/tmp/server.crt \
            -c ssl_key_file=/tmp/server.key
      env:
        - name: POSTGRES_PASSWORD
          value: %[6]q
        - name: PGDATA
          value: /var/lib/postgresql/data/pgdata
      ports:
        - containerPort: 5432
          name: postgresql
      readinessProbe:
        exec:
          command:
            - pg_isready
            - -U
            - postgres
            - -h
            - 127.0.0.1
        initialDelaySeconds: 2
        periodSeconds: 2
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop:
            - ALL
      volumeMounts:
        - name: pgdata
          mountPath: /var/lib/postgresql
        - name: pgrun
          mountPath: /run/postgresql
        - name: tmp
          mountPath: /tmp
        - name: init
          mountPath: /docker-entrypoint-initdb.d
          readOnly: true
        - name: tls-src
          mountPath: /tls-src
          readOnly: true
  volumes:
    - name: pgdata
      emptyDir: {}
    - name: pgrun
      emptyDir: {}
    - name: tmp
      emptyDir: {}
    - name: init
      configMap:
        name: %[1]s-init
        defaultMode: 0555
    - name: tls-src
      secret:
        secretName: %[1]s-server-tls
---
apiVersion: v1
kind: Service
metadata:
  name: %[1]s-rw
  namespace: %[2]s
spec:
  selector:
    e2e.cnpg-mint.io/fixture: %[1]s
  ports:
    - name: postgresql
      port: 5432
      targetPort: 5432
`,
		clusterName,
		ns,
		indentPEM(caPEM, 4),
		indentPEM(certPEM, 4),
		indentPEM(keyPEM, 4),
		password,
		baseBackupTS,
		e2ePostgresImage,
	)

	return kubectlApplyManifest(manifest)
}

func cleanupSimulatedCNPGPrimary(ns, clusterName string) {
	delResources := [][]string{
		{"pod", clusterName + "-1"},
		{"service", clusterName + "-rw"},
		{"configmap", clusterName + "-init"},
		{"secret", clusterName + "-ca", clusterName + "-server-tls", clusterName + "-superuser"},
	}
	for _, args := range delResources {
		cmdArgs := append([]string{"delete"}, args...)
		cmdArgs = append(cmdArgs, "-n", ns, "--ignore-not-found=true")
		_, _ = utils.Run(exec.Command("kubectl", cmdArgs...))
	}
}

func runArbitraryUIDWorkerJob(ns, jobName, clusterName string) error {
	verifyCfg := `{"amcheck":{"mode":"btree","jobs":1},"schemaCheck":{"enabled":true},` +
		`"healthChecks":{"invalidIndexes":true},"assertions":[{"name":"orders-seeded",` +
		`"database":"postgres","query":"SELECT EXISTS (SELECT 1 FROM public.e2e_orders WHERE amount = 100)"}],` +
		`"statementTimeout":"30s"}`

	manifest := fmt.Sprintf(`apiVersion: batch/v1
kind: Job
metadata:
  name: %[1]s
  namespace: %[2]s
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: %[3]d
        runAsGroup: 0
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: verify
          image: %[4]s
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL
          env:
            - name: HOME
              value: /tmp
            - name: PGHOST
              value: %[5]s-rw
            - name: PGPORT
              value: "5432"
            - name: PGUSER
              valueFrom:
                secretKeyRef:
                  name: %[5]s-superuser
                  key: username
            - name: PGPASSWORD
              valueFrom:
                secretKeyRef:
                  name: %[5]s-superuser
                  key: password
            - name: PGSSLMODE
              value: verify-ca
            - name: PGSSLROOTCERT
              value: /certs/ca.crt
            - name: MINT_VERIFY_CONFIG
              value: %[6]q
          volumeMounts:
            - name: tmp
              mountPath: /tmp
            - name: pg-ca
              mountPath: /certs
              readOnly: true
      volumes:
        - name: tmp
          emptyDir: {}
        - name: pg-ca
          secret:
            secretName: %[5]s-ca
            items:
              - key: ca.crt
                path: ca.crt
`, jobName, ns, e2eArbitraryOSUID, workerImage, clusterName, verifyCfg)

	return kubectlApplyManifest(manifest)
}

func scrapeMetricsEndpoint(podName, token string) string {
	By(fmt.Sprintf("scraping metrics endpoint via pod %s", podName))
	delCmd := exec.Command("kubectl", "delete", "pod", podName, "-n", namespace, "--ignore-not-found=true")
	_, _ = utils.Run(delCmd)

	curlScript := fmt.Sprintf(
		"for i in $(seq 1 30); do curl -sS -k -f -H 'Authorization: Bearer %s' "+
			"https://%s.%s.svc.cluster.local:8443/metrics && exit 0 || sleep 2; done; exit 1",
		token, metricsServiceName, namespace,
	)
	overrides := fmt.Sprintf(`{
		"spec": {
			"containers": [{
				"name": "curl",
				"image": %q,
				"command": ["/bin/sh", "-c"],
				"args": [%q],
				"securityContext": {
					"readOnlyRootFilesystem": true,
					"allowPrivilegeEscalation": false,
					"capabilities": {"drop": ["ALL"]},
					"runAsNonRoot": true,
					"runAsUser": 1000,
					"seccompProfile": {"type": "RuntimeDefault"}
				}
			}],
			"serviceAccountName": %q
		}
	}`, e2eCurlImage, curlScript, serviceAccountName)

	runCmd := exec.Command("kubectl", "run", podName, "--restart=Never",
		"--namespace", namespace,
		"--image="+e2eCurlImage,
		"--overrides", overrides,
	)
	_, err := utils.Run(runCmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to create metrics scraper pod")

	EventuallyWithOffset(1, func(g Gomega) {
		phase, err := kubectlGetJSONPath(namespace, "pod", podName, "{.status.phase}")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(phase).To(Equal("Succeeded"))
	}, 3*time.Minute, time.Second).Should(Succeed())

	logCmd := exec.Command("kubectl", "logs", podName, "-n", namespace)
	metricsOutput, err := utils.Run(logCmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to read metrics scraper logs")
	return metricsOutput
}
