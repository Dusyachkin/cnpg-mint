package chart_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/Dusyachkin/cnpg-mint/api/v1alpha1"
)

const (
	releaseName      = "cnpg-mint"
	managerRoleName  = "cnpg-mint-manager-role"
	pgPolicyName     = "cnpg-mint-pg-policy"
	verifyJobPolicy  = "cnpg-mint-verify-job-policy"
	managerPolicy    = "cnpg-mint-manager-policy"
	storageNamespace = "storage"
	helmSetFlag      = "--set"
)

func runHelmTemplate(t *testing.T, extraArgs ...string) (string, error) {
	t.Helper()

	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm binary not found in PATH")
	}

	chartDir := filepath.Join("..", "..", "charts", "cnpg-mint")
	args := make([]string, 0, 3+len(extraArgs))
	args = append(args, "template", releaseName, chartDir)
	args = append(args, extraArgs...)

	cmd := exec.Command("helm", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func renderChart(t *testing.T, extraArgs ...string) string {
	t.Helper()

	out, err := runHelmTemplate(t, extraArgs...)
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	return out
}

func decodeManifests(t *testing.T, rendered string) []unstructured.Unstructured {
	t.Helper()

	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(rendered), 4096)
	var docs []unstructured.Unstructured
	for {
		var obj unstructured.Unstructured
		err := dec.Decode(&obj)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered YAML failed: %v", err)
		}
		if len(obj.Object) == 0 {
			continue
		}
		docs = append(docs, obj)
	}
	return docs
}

func decodeNetworkPolicies(t *testing.T, rendered string) map[string]*networkingv1.NetworkPolicy {
	t.Helper()

	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(rendered), 4096)
	policies := make(map[string]*networkingv1.NetworkPolicy)
	for {
		var np networkingv1.NetworkPolicy
		err := dec.Decode(&np)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode NetworkPolicy failed: %v", err)
		}
		if np.Kind != "NetworkPolicy" {
			continue
		}
		cp := np
		policies[np.Name] = &cp
	}
	return policies
}

func decodeDeployment(t *testing.T, rendered string) *appsv1.Deployment {
	t.Helper()

	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(rendered), 4096)
	for {
		var dep appsv1.Deployment
		err := dec.Decode(&dep)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode Deployment failed: %v", err)
		}
		if dep.Kind == "Deployment" {
			return &dep
		}
	}
	t.Fatal("expected Deployment to be rendered")
	return nil
}

func decodeService(t *testing.T, rendered, name string) *corev1.Service {
	t.Helper()

	dec := yaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(rendered), 4096)
	for {
		var svc corev1.Service
		err := dec.Decode(&svc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode Service failed: %v", err)
		}
		if svc.Kind == "Service" && svc.Name == name {
			return &svc
		}
	}
	t.Fatalf("expected Service %s to be rendered", name)
	return nil
}

func assertTCPPorts(t *testing.T, context string, ports []networkingv1.NetworkPolicyPort, want ...int32) {
	t.Helper()

	if len(ports) != len(want) {
		t.Fatalf("%s ports len = %d, want %d (%v): %+v", context, len(ports), len(want), want, ports)
	}
	for i, w := range want {
		if ports[i].Port == nil || ports[i].Port.IntVal != w {
			t.Errorf("%s port[%d] = %v, want %d", context, i, ports[i].Port, w)
		}
		if ports[i].Protocol == nil || *ports[i].Protocol != corev1.ProtocolTCP {
			t.Errorf("%s port[%d] protocol = %v, want TCP", context, i, ports[i].Protocol)
		}
	}
}

func assertVerifyJobPolicyIsolated(t *testing.T, policies map[string]*networkingv1.NetworkPolicy) {
	t.Helper()

	verifyNP, ok := policies[verifyJobPolicy]
	if !ok {
		t.Fatalf("expected %s to be rendered", verifyJobPolicy)
	}
	if len(verifyNP.Spec.Egress) != 2 {
		t.Fatalf("%s egress rule count = %d, want 2 (DNS and PG only)", verifyJobPolicy, len(verifyNP.Spec.Egress))
	}
	for i, rule := range verifyNP.Spec.Egress {
		for _, peer := range rule.To {
			if peer.IPBlock != nil {
				t.Errorf("%s egress[%d] must not contain ipBlock: %+v", verifyJobPolicy, i, peer.IPBlock)
			}
			if peer.NamespaceSelector != nil &&
				peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == storageNamespace {
				t.Errorf("%s egress[%d] must not allow storage namespace peer", verifyJobPolicy, i)
			}
		}
		for _, p := range rule.Ports {
			if p.Port == nil {
				t.Errorf("%s egress[%d] has nil port", verifyJobPolicy, i)
				continue
			}
			if p.Port.IntVal != 53 && p.Port.IntVal != 5432 {
				t.Errorf("%s egress[%d] unexpected port %d (only 53 and 5432 allowed)",
					verifyJobPolicy, i, p.Port.IntVal)
			}
		}
	}
}

func TestHelmChart_QuarantineNetworkPolicies_PeersOnly(t *testing.T) {
	rendered := renderChart(t,
		"--set", "quarantineNetworkPolicies.enabled=true",
		"--set", "quarantineNetworkPolicies.objectStore.ports[0]=9000",
		"--set", "quarantineNetworkPolicies.objectStore.peers[0].namespaceSelector.matchLabels."+
			`kubernetes\.io/metadata\.name=storage`,
		"--set", "quarantineNetworkPolicies.objectStore.peers[0].podSelector.matchLabels."+
			`app\.kubernetes\.io/name=rustfs`,
	)
	policies := decodeNetworkPolicies(t, rendered)
	assertVerifyJobPolicyIsolated(t, policies)

	pgNP, ok := policies[pgPolicyName]
	if !ok {
		t.Fatalf("expected %s to be rendered", pgPolicyName)
	}
	if len(pgNP.Spec.Egress) != 2 {
		t.Fatalf("%s egress rules = %d, want 2 (DNS + objectStore)", pgPolicyName, len(pgNP.Spec.Egress))
	}
	objRule := pgNP.Spec.Egress[1]
	if len(objRule.To) != 1 {
		t.Fatalf("objectStore egress peers = %d, want 1", len(objRule.To))
	}
	peer := objRule.To[0]
	if peer.IPBlock != nil {
		t.Errorf("unexpected ipBlock in peers-only mode: %+v", peer.IPBlock)
	}
	if peer.NamespaceSelector == nil ||
		peer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != storageNamespace {
		t.Errorf("unexpected namespaceSelector: %+v", peer.NamespaceSelector)
	}
	if peer.PodSelector == nil || peer.PodSelector.MatchLabels["app.kubernetes.io/name"] != "rustfs" {
		t.Errorf("unexpected podSelector: %+v", peer.PodSelector)
	}
	if len(objRule.Ports) != 1 || objRule.Ports[0].Port == nil ||
		objRule.Ports[0].Port.IntVal != 9000 || *objRule.Ports[0].Protocol != corev1.ProtocolTCP {
		t.Errorf("unexpected objectStore ports: %+v", objRule.Ports)
	}
}

func TestHelmChart_QuarantineNetworkPolicies_CombinedCIDRsAndPeers(t *testing.T) {
	rendered := renderChart(t,
		"--set", "quarantineNetworkPolicies.enabled=true",
		"--set", "quarantineNetworkPolicies.objectStore.cidrs[0]=203.0.113.20/32",
		"--set", "quarantineNetworkPolicies.objectStore.peers[0].namespaceSelector.matchLabels."+
			`kubernetes\.io/metadata\.name=storage`,
	)
	policies := decodeNetworkPolicies(t, rendered)
	assertVerifyJobPolicyIsolated(t, policies)

	pgNP := policies[pgPolicyName]
	if pgNP == nil || len(pgNP.Spec.Egress) != 2 {
		t.Fatalf("expected %s with 2 egress rules", pgPolicyName)
	}
	objRule := pgNP.Spec.Egress[1]
	if len(objRule.To) != 2 {
		t.Fatalf("objectStore egress peers = %d, want 2", len(objRule.To))
	}
	if objRule.To[0].IPBlock == nil || objRule.To[0].IPBlock.CIDR != "203.0.113.20/32" {
		t.Errorf("expected first peer to be ipBlock 203.0.113.20/32, got %+v", objRule.To[0])
	}
	if objRule.To[1].NamespaceSelector == nil ||
		objRule.To[1].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != storageNamespace {
		t.Errorf("expected second peer to target storage namespace, got %+v", objRule.To[1])
	}
}

func TestHelmChart_QuarantineNetworkPolicies_EmptyPorts(t *testing.T) {
	rendered := renderChart(t,
		"--set", "quarantineNetworkPolicies.enabled=true",
		"--set-json", "quarantineNetworkPolicies.objectStore.ports=[]",
		"--set", "quarantineNetworkPolicies.objectStore.peers[0].namespaceSelector.matchLabels."+
			`kubernetes\.io/metadata\.name=storage`,
	)
	policies := decodeNetworkPolicies(t, rendered)
	pgNP := policies[pgPolicyName]
	if pgNP == nil || len(pgNP.Spec.Egress) != 2 {
		t.Fatalf("expected %s with 2 egress rules", pgPolicyName)
	}
	if len(pgNP.Spec.Egress[1].Ports) != 0 {
		t.Errorf("expected 0 ports when objectStore.ports is empty, got %+v", pgNP.Spec.Egress[1].Ports)
	}
	if strings.Contains(rendered, "ports: null") {
		t.Errorf("rendered YAML must not contain 'ports: null'")
	}
}

func TestHelmChart_ServiceMonitorAndPrometheusRule(t *testing.T) {
	t.Run("default values omit ServiceMonitor and PrometheusRule", func(t *testing.T) {
		rendered := renderChart(t)
		for _, doc := range decodeManifests(t, rendered) {
			if doc.GetKind() == "ServiceMonitor" || doc.GetKind() == "PrometheusRule" {
				t.Errorf("unexpected %s rendered with default values", doc.GetKind())
			}
		}
	})

	t.Run("enabled renders honorLabels and properly escaped PrometheusRule with int64 thresholds", func(t *testing.T) {
		rendered := renderChart(t,
			"--set", "metrics.serviceMonitor.enabled=true",
			"--set", "metrics.serviceMonitor.honorLabels=true",
			"--set", "metrics.prometheusRule.enabled=true",
			"--set", "metrics.prometheusRule.staleGraceSeconds=1728000",
			"--set", "metrics.prometheusRule.staleThresholdSeconds=1209600",
		)

		var foundSM, foundPR bool
		for _, doc := range decodeManifests(t, rendered) {
			switch doc.GetKind() {
			case "ServiceMonitor":
				foundSM = true
				endpoints, found, err := unstructured.NestedSlice(doc.Object, "spec", "endpoints")
				if err != nil || !found || len(endpoints) != 1 {
					t.Fatalf("expected 1 ServiceMonitor endpoint, got found=%v len=%d err=%v",
						found, len(endpoints), err)
				}
				ep, ok := endpoints[0].(map[string]any)
				if !ok {
					t.Fatalf("unexpected endpoint type %T", endpoints[0])
				}
				if honor, _ := ep["honorLabels"].(bool); !honor {
					t.Errorf("ServiceMonitor honorLabels = %v, want true", ep["honorLabels"])
				}
			case "PrometheusRule":
				foundPR = true
			}
		}
		if !foundSM {
			t.Fatal("expected ServiceMonitor to be rendered")
		}
		if !foundPR {
			t.Fatal("expected PrometheusRule to be rendered")
		}

		for _, want := range []string{
			"{{ $labels.policy_namespace }}",
			"{{ $labels.policy }}",
			"{{ $labels.phase }}",
			`{{ $value | printf "%.0f" }}`,
			"cnpg_mint_policy_next_due_timestamp_seconds) > 1728000",
			"> 1209600",
			"more than the 1728000s grace window",
			"CNPG DR verification runs failed in the last 24h ({{ $labels.policy_namespace }}/{{ $labels.policy }})",
			"RecoveryPolicy {{ $labels.policy }} in namespace {{ $labels.policy_namespace }} recorded",
			"CnpgMintScheduleInvalid",
			"cnpg_mint_policy_schedule_valid == 0",
			"cnpg_mint_policy_schedule_valid == 1",
			"cnpg_mint_policy_created_timestamp_seconds",
			"cnpg_mint_policy_suspended == 0",
		} {
			if !strings.Contains(rendered, want) {
				t.Errorf("rendered PrometheusRule missing %q", want)
			}
		}
		for _, forbidden := range []string{
			"{{ $labels.namespace }}",
			"1.2096e+06",
			"1.728e+06",
		} {
			if strings.Contains(rendered, forbidden) {
				t.Errorf("rendered PrometheusRule must not contain %q", forbidden)
			}
		}
	})
}

func TestHelmChart_MetricsPortResolution(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantArg  string
		wantPort int32
		wantName string
	}{
		{
			name:     "default secure metrics uses 8443",
			wantArg:  "--metrics-bind-address=:8443",
			wantPort: 8443,
			wantName: "https",
		},
		{
			name:     "metrics.secure=false defaults to 8080",
			args:     []string{helmSetFlag, "metrics.secure=false"},
			wantArg:  "--metrics-bind-address=:8080",
			wantPort: 8080,
			wantName: "http",
		},
		{
			name:     "explicit metrics.port overrides insecure default",
			args:     []string{helmSetFlag, "metrics.secure=false", helmSetFlag, "metrics.port=9090"},
			wantArg:  "--metrics-bind-address=:9090",
			wantPort: 9090,
			wantName: "http",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rendered := renderChart(t, tc.args...)

			dep := decodeDeployment(t, rendered)
			if len(dep.Spec.Template.Spec.Containers) == 0 {
				t.Fatal("expected at least 1 container in Deployment")
			}
			container := dep.Spec.Template.Spec.Containers[0]
			if !slices.Contains(container.Args, tc.wantArg) {
				t.Errorf("Deployment args %v missing %q", container.Args, tc.wantArg)
			}

			var foundContainerPort bool
			for _, p := range container.Ports {
				if p.Name == tc.wantName && p.ContainerPort == tc.wantPort {
					foundContainerPort = true
					break
				}
			}
			if !foundContainerPort {
				t.Errorf("Deployment ports %+v missing %s:%d", container.Ports, tc.wantName, tc.wantPort)
			}

			svc := decodeService(t, rendered, "cnpg-mint-metrics")
			if len(svc.Spec.Ports) != 1 {
				t.Fatalf("Service ports len = %d, want 1", len(svc.Spec.Ports))
			}
			sp := svc.Spec.Ports[0]
			if sp.Port != tc.wantPort || sp.Name != tc.wantName || sp.TargetPort.StrVal != tc.wantName {
				t.Errorf("Service port = %+v, want port=%d name=%s targetPort=%s",
					sp, tc.wantPort, tc.wantName, tc.wantName)
			}
		})
	}
}

func TestHelmChart_DeploymentWatchNamespaceDownwardAPIOnly(t *testing.T) {
	t.Run("WATCH_NAMESPACE binds metadata.namespace via downward API", func(t *testing.T) {
		rendered := renderChart(t)
		dep := decodeDeployment(t, rendered)
		if len(dep.Spec.Template.Spec.Containers) == 0 {
			t.Fatal("expected at least 1 container in Deployment")
		}

		var watchEnv *corev1.EnvVar
		for i := range dep.Spec.Template.Spec.Containers[0].Env {
			env := &dep.Spec.Template.Spec.Containers[0].Env[i]
			if env.Name == "WATCH_NAMESPACE" {
				watchEnv = env
				break
			}
		}
		if watchEnv == nil {
			t.Fatal("expected WATCH_NAMESPACE env var in manager container")
		}
		if watchEnv.Value != "" {
			t.Errorf("WATCH_NAMESPACE Value = %q, want empty (must use ValueFrom)", watchEnv.Value)
		}
		if watchEnv.ValueFrom == nil || watchEnv.ValueFrom.FieldRef == nil ||
			watchEnv.ValueFrom.FieldRef.FieldPath != "metadata.namespace" {
			t.Errorf("WATCH_NAMESPACE ValueFrom = %+v, want FieldRef metadata.namespace", watchEnv.ValueFrom)
		}
	})

	t.Run("controller.watchNamespaces is rejected by values schema", func(t *testing.T) {
		out, err := runHelmTemplate(t, helmSetFlag, "controller.watchNamespaces=foo")
		if err == nil {
			t.Fatalf("expected helm template to reject controller.watchNamespaces, but it succeeded:\n%s", out)
		}
	})
}

func requirePolicy(
	t *testing.T,
	policies map[string]*networkingv1.NetworkPolicy,
	name string,
) *networkingv1.NetworkPolicy {
	t.Helper()

	np, ok := policies[name]
	if !ok {
		t.Fatalf("expected %s to be rendered", name)
	}
	return np
}

func requireSingleIngressNamespaceSelector(
	t *testing.T,
	np *networkingv1.NetworkPolicy,
	name string,
) *metav1.LabelSelector {
	t.Helper()

	if len(np.Spec.Ingress) != 1 || len(np.Spec.Ingress[0].From) != 1 {
		t.Fatalf("%s ingress = %+v, want 1 rule with 1 peer", name, np.Spec.Ingress)
	}
	sel := np.Spec.Ingress[0].From[0].NamespaceSelector
	if sel == nil {
		t.Fatalf("%s ingress[0].from[0].namespaceSelector is nil, want non-nil", name)
	}
	return sel
}

func assertEgressRuleCountAndAPIPorts(
	t *testing.T,
	np *networkingv1.NetworkPolicy,
	name string,
	wantPorts ...int32,
) {
	t.Helper()

	if len(np.Spec.Egress) != 2 {
		t.Fatalf("%s egress len = %d, want 2 (DNS + kubeApiServer)", name, len(np.Spec.Egress))
	}
	assertTCPPorts(t, name+" kubeApiServer", np.Spec.Egress[1].Ports, wantPorts...)
}

func TestHelmChart_QuarantineNetworkPolicies_MetricsIngressAndApiPorts(t *testing.T) {
	t.Run("default enables open metrics ingress on 8443 and allows API ports 443 and 6443", func(t *testing.T) {
		rendered := renderChart(t,
			helmSetFlag, "quarantineNetworkPolicies.enabled=true",
			helmSetFlag, "quarantineNetworkPolicies.kubeApiServer.cidrs[0]=198.51.100.10/32",
		)
		policies := decodeNetworkPolicies(t, rendered)

		mgrNP := requirePolicy(t, policies, managerPolicy)
		wantTypes := []networkingv1.PolicyType{
			networkingv1.PolicyTypeEgress,
			networkingv1.PolicyTypeIngress,
		}
		if !slices.Equal(mgrNP.Spec.PolicyTypes, wantTypes) {
			t.Errorf("%s policyTypes = %v, want %v", managerPolicy, mgrNP.Spec.PolicyTypes, wantTypes)
		}
		sel := requireSingleIngressNamespaceSelector(t, mgrNP, managerPolicy)
		if len(sel.MatchLabels) != 0 || len(sel.MatchExpressions) != 0 {
			t.Errorf("%s default namespaceSelector = %+v, want empty {}", managerPolicy, sel)
		}
		assertTCPPorts(t, managerPolicy+" ingress", mgrNP.Spec.Ingress[0].Ports, 8443)
		assertEgressRuleCountAndAPIPorts(t, mgrNP, managerPolicy, 443, 6443)

		pgNP := requirePolicy(t, policies, pgPolicyName)
		assertEgressRuleCountAndAPIPorts(t, pgNP, pgPolicyName, 443, 6443)
	})

	t.Run("metricsIngress.enabled=false disables manager ingress", func(t *testing.T) {
		rendered := renderChart(t,
			helmSetFlag, "quarantineNetworkPolicies.enabled=true",
			helmSetFlag, "quarantineNetworkPolicies.metricsIngress.enabled=false",
		)
		policies := decodeNetworkPolicies(t, rendered)
		mgrNP := requirePolicy(t, policies, managerPolicy)
		wantTypes := []networkingv1.PolicyType{networkingv1.PolicyTypeEgress}
		if !slices.Equal(mgrNP.Spec.PolicyTypes, wantTypes) {
			t.Errorf("%s policyTypes = %v, want %v", managerPolicy, mgrNP.Spec.PolicyTypes, wantTypes)
		}
		if len(mgrNP.Spec.Ingress) != 0 {
			t.Errorf("%s ingress len = %d, want 0", managerPolicy, len(mgrNP.Spec.Ingress))
		}
	})

	t.Run("metricsIngress.namespaceSelector restricts ingress matchLabels", func(t *testing.T) {
		rendered := renderChart(t,
			helmSetFlag, "quarantineNetworkPolicies.enabled=true",
			helmSetFlag, "quarantineNetworkPolicies.metricsIngress.namespaceSelector.matchLabels.monitoring=true",
		)
		policies := decodeNetworkPolicies(t, rendered)
		mgrNP := requirePolicy(t, policies, managerPolicy)
		sel := requireSingleIngressNamespaceSelector(t, mgrNP, managerPolicy)
		if len(sel.MatchLabels) != 1 || sel.MatchLabels["monitoring"] != "true" {
			t.Errorf("%s namespaceSelector = %+v, want matchLabels {monitoring: \"true\"}", managerPolicy, sel)
		}
	})

	t.Run("legacy kubeApiServer.port and metricsIngressNamespaceSelector remain supported", func(t *testing.T) {
		rendered := renderChart(t,
			helmSetFlag, "quarantineNetworkPolicies.enabled=true",
			"--set-json", "quarantineNetworkPolicies.kubeApiServer.ports=[]",
			helmSetFlag, "quarantineNetworkPolicies.kubeApiServer.port=6443",
			helmSetFlag, "quarantineNetworkPolicies.kubeApiServer.cidrs[0]=198.51.100.10/32",
			helmSetFlag, "quarantineNetworkPolicies.metricsIngress.enabled=false",
			helmSetFlag, "quarantineNetworkPolicies.metricsIngressNamespaceSelector.matchLabels.metrics=enabled",
		)
		policies := decodeNetworkPolicies(t, rendered)
		mgrNP := requirePolicy(t, policies, managerPolicy)
		sel := requireSingleIngressNamespaceSelector(t, mgrNP, managerPolicy)
		if sel.MatchLabels["metrics"] != "enabled" {
			t.Errorf("legacy namespaceSelector = %+v, want matchLabels {metrics: enabled}", sel)
		}
		assertEgressRuleCountAndAPIPorts(t, mgrNP, managerPolicy+" legacy", 6443)
		pgNP := requirePolicy(t, policies, pgPolicyName)
		assertEgressRuleCountAndAPIPorts(t, pgNP, pgPolicyName+" legacy", 6443)
	})
}

func TestHelmChart_RBACNamespaceScopedEvents(t *testing.T) {
	rendered := renderChart(t)
	var foundManagerRole, coreEventsOK, eventsV1OK bool

	for _, raw := range decodeManifests(t, rendered) {
		switch raw.GetKind() {
		case "Role":
			if raw.GetName() == managerRoleName {
				foundManagerRole = true
				coreEventsOK, eventsV1OK = checkManagerEventsRole(t, raw)
			}
		case "ClusterRole":
			assertNoDataOrEventClusterRole(t, raw)
		}
	}

	if !foundManagerRole {
		t.Fatalf("expected Role %s to be rendered", managerRoleName)
	}
	if !coreEventsOK || !eventsV1OK {
		t.Errorf("manager Role events coverage: core=%v events.k8s.io=%v, want both true", coreEventsOK, eventsV1OK)
	}
}

func TestHelmChart_RBACNamespaceScopedVolumeSnapshots(t *testing.T) {
	rendered := renderChart(t)
	var foundManagerRole bool

	for _, raw := range decodeManifests(t, rendered) {
		switch raw.GetKind() {
		case "Role":
			if raw.GetName() == managerRoleName {
				foundManagerRole = true
				assertManagerVolumeSnapshotsRole(t, raw)
			}
		case "ClusterRole":
			assertNoDataOrEventClusterRole(t, raw)
		}
	}

	if !foundManagerRole {
		t.Fatalf("expected Role %s to be rendered", managerRoleName)
	}
}

func unmarshalRole(t *testing.T, raw unstructured.Unstructured) rbacv1.Role {
	t.Helper()

	data, err := raw.MarshalJSON()
	if err != nil {
		t.Fatalf("marshal Role JSON: %v", err)
	}
	var role rbacv1.Role
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatalf("unmarshal Role: %v", err)
	}
	return role
}

func checkManagerEventsRole(t *testing.T, raw unstructured.Unstructured) (bool, bool) {
	t.Helper()

	role := unmarshalRole(t, raw)
	var coreOK, eventsV1OK bool
	for _, rule := range role.Rules {
		if !slices.Contains(rule.Resources, "events") {
			continue
		}
		if !slices.Equal(rule.Verbs, []string{"create", "patch"}) {
			t.Errorf("events rule verbs = %v, want [create patch]", rule.Verbs)
		}
		coreOK = coreOK || slices.Contains(rule.APIGroups, "")
		eventsV1OK = eventsV1OK || slices.Contains(rule.APIGroups, "events.k8s.io")
	}
	return coreOK, eventsV1OK
}

func assertManagerVolumeSnapshotsRole(t *testing.T, raw unstructured.Unstructured) {
	t.Helper()

	role := unmarshalRole(t, raw)
	var snapshotRules int
	for _, rule := range role.Rules {
		if slices.Contains(rule.Resources, "volumesnapshotcontents") {
			t.Errorf("Role %s must not grant permissions on volumesnapshotcontents: %+v", role.Name, rule)
		}
		if !slices.Contains(rule.APIGroups, "snapshot.storage.k8s.io") &&
			!slices.Contains(rule.Resources, "volumesnapshots") {
			continue
		}
		snapshotRules++
		if !slices.Equal(rule.APIGroups, []string{"snapshot.storage.k8s.io"}) {
			t.Errorf("volumesnapshots rule apiGroups = %v, want [snapshot.storage.k8s.io]", rule.APIGroups)
		}
		if !slices.Equal(rule.Resources, []string{"volumesnapshots"}) {
			t.Errorf("volumesnapshots rule resources = %v, want [volumesnapshots]", rule.Resources)
		}
		if !slices.Equal(rule.Verbs, []string{"get", "list"}) {
			t.Errorf("volumesnapshots rule verbs = %v, want exact [get list]", rule.Verbs)
		}
	}
	if snapshotRules != 1 {
		t.Fatalf("expected 1 snapshot.storage.k8s.io/volumesnapshots rule on %s, got %d", role.Name, snapshotRules)
	}
}

func assertNoDataOrEventClusterRole(t *testing.T, raw unstructured.Unstructured) {
	t.Helper()

	data, err := raw.MarshalJSON()
	if err != nil {
		t.Fatalf("marshal ClusterRole JSON: %v", err)
	}
	var cr rbacv1.ClusterRole
	if err := yaml.Unmarshal(data, &cr); err != nil {
		t.Fatalf("unmarshal ClusterRole: %v", err)
	}
	forbiddenResources := []string{"secrets", "events", "volumesnapshots", "volumesnapshotcontents"}
	for _, rule := range cr.Rules {
		for _, res := range forbiddenResources {
			if slices.Contains(rule.Resources, res) {
				t.Errorf("ClusterRole %s must not grant permissions on %s: %+v", cr.Name, res, rule)
			}
		}
	}
}

func TestExamples_VolumeSnapshotAndPluginManifests(t *testing.T) {
	patterns := []string{
		filepath.Join("..", "..", "examples", "volumesnapshot", "*.yaml"),
		filepath.Join("..", "..", "examples", "plugins", "*.yaml"),
	}
	var files []string
	for _, pattern := range patterns {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatalf("glob %q: %v", pattern, err)
		}
		if len(matches) == 0 {
			t.Fatalf("expected at least 1 example manifest matching %q", pattern)
		}
		files = append(files, matches...)
	}

	for _, path := range files {
		t.Run(filepath.Base(path), func(t *testing.T) {
			rawBytes, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			docs := decodeManifests(t, string(rawBytes))
			if len(docs) == 0 {
				t.Fatalf("expected at least 1 Kubernetes manifest in %s", path)
			}
			for i, doc := range docs {
				validateExampleDocument(t, path, i, doc)
			}
		})
	}
}

func validateExampleDocument(t *testing.T, path string, idx int, doc unstructured.Unstructured) {
	t.Helper()

	if doc.GetAPIVersion() == "" {
		t.Errorf("%s doc[%d] missing apiVersion", path, idx)
	}
	if doc.GetKind() == "" {
		t.Errorf("%s doc[%d] missing kind", path, idx)
	}
	if doc.GetName() == "" && doc.GetGenerateName() == "" {
		t.Errorf("%s doc[%d] (%s) missing metadata.name and metadata.generateName", path, idx, doc.GetKind())
	}
	if doc.GetAPIVersion() != v1alpha1.GroupVersion.String() {
		return
	}

	payload, err := doc.MarshalJSON()
	if err != nil {
		t.Fatalf("%s doc[%d] marshal JSON: %v", path, idx, err)
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()

	switch doc.GetKind() {
	case "RecoveryPolicy":
		var policy v1alpha1.RecoveryPolicy
		if err := dec.Decode(&policy); err != nil {
			t.Errorf("%s doc[%d] strict RecoveryPolicy decode failed: %v", path, idx, err)
		}
	case "RecoveryRun":
		var run v1alpha1.RecoveryRun
		if err := dec.Decode(&run); err != nil {
			t.Errorf("%s doc[%d] strict RecoveryRun decode failed: %v", path, idx, err)
		}
	}
}

func TestHelmChart_GrafanaDashboard(t *testing.T) {
	t.Run("dashboard JSON is valid and synced between examples and chart", func(t *testing.T) {
		exampleBytes, err := os.ReadFile(filepath.Join("..", "..", "examples", "monitoring", "grafana-dashboard.json"))
		if err != nil {
			t.Fatalf("read example dashboard: %v", err)
		}
		chartBytes, err := os.ReadFile(filepath.Join("..", "..", "charts", "cnpg-mint", "dashboards", "cnpg-mint.json"))
		if err != nil {
			t.Fatalf("read chart dashboard: %v", err)
		}
		if !bytes.Equal(exampleBytes, chartBytes) {
			t.Fatalf("examples/monitoring/grafana-dashboard.json and charts/cnpg-mint/dashboards/cnpg-mint.json differ")
		}

		var parsed map[string]any
		if err := json.Unmarshal(exampleBytes, &parsed); err != nil {
			t.Fatalf("dashboard JSON is invalid: %v", err)
		}
		if parsed["uid"] != "cnpg-mint-dr-overview" {
			t.Errorf("dashboard uid = %v, want cnpg-mint-dr-overview", parsed["uid"])
		}
	})

	t.Run("disabled by default", func(t *testing.T) {
		rendered := renderChart(t)
		for _, raw := range decodeManifests(t, rendered) {
			if raw.GetKind() == "ConfigMap" && strings.HasSuffix(raw.GetName(), "-grafana-dashboard") {
				t.Fatalf("expected grafana dashboard ConfigMap not to be rendered by default")
			}
		}
	})

	t.Run("renders ConfigMap with sidecar labels, custom namespace, and valid JSON", func(t *testing.T) {
		rendered := renderChart(t,
			helmSetFlag, "metrics.grafanaDashboard.enabled=true",
			helmSetFlag, "metrics.grafanaDashboard.namespace=monitoring",
			helmSetFlag, "metrics.grafanaDashboard.annotations.grafana_folder=Database",
		)
		cm := requireGrafanaDashboardConfigMap(t, rendered)
		if cm.Namespace != "monitoring" {
			t.Errorf("ConfigMap.Namespace = %q, want monitoring", cm.Namespace)
		}
		if cm.Labels["grafana_dashboard"] != "1" {
			t.Errorf("ConfigMap.Labels[grafana_dashboard] = %q, want 1", cm.Labels["grafana_dashboard"])
		}
		if cm.Annotations["grafana_folder"] != "Database" {
			t.Errorf("ConfigMap.Annotations[grafana_folder] = %q, want Database", cm.Annotations["grafana_folder"])
		}
		payload, ok := cm.Data["cnpg-mint-dr-overview.json"]
		if !ok || payload == "" {
			t.Fatal("expected cnpg-mint-dr-overview.json key in ConfigMap data")
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
			t.Fatalf("rendered ConfigMap dashboard JSON is invalid: %v", err)
		}
	})
}

func requireGrafanaDashboardConfigMap(t *testing.T, rendered string) corev1.ConfigMap {
	t.Helper()

	for _, raw := range decodeManifests(t, rendered) {
		if raw.GetKind() != "ConfigMap" || !strings.HasSuffix(raw.GetName(), "-grafana-dashboard") {
			continue
		}
		data, err := raw.MarshalJSON()
		if err != nil {
			t.Fatalf("marshal ConfigMap: %v", err)
		}
		var cm corev1.ConfigMap
		if err := yaml.Unmarshal(data, &cm); err != nil {
			t.Fatalf("unmarshal ConfigMap: %v", err)
		}
		return cm
	}
	t.Fatal("expected grafana dashboard ConfigMap to be rendered")
	return corev1.ConfigMap{}
}

func TestHelmChart_OpenShiftRestrictedV2AndDNSPorts(t *testing.T) {
	rendered := renderChart(t,
		helmSetFlag, "quarantineNetworkPolicies.enabled=true",
		helmSetFlag, "quarantineNetworkPolicies.dnsNamespace=openshift-dns",
		"--set-json", `quarantineNetworkPolicies.dnsPodLabels={"dns.operator.openshift.io/daemonset-dns":"default"}`,
		helmSetFlag, "quarantineNetworkPolicies.dnsPorts[0]=53",
		helmSetFlag, "quarantineNetworkPolicies.dnsPorts[1]=5353",
	)

	dep := decodeDeployment(t, rendered)
	psc := dep.Spec.Template.Spec.SecurityContext
	if psc == nil || psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot {
		t.Fatalf("expected Deployment RunAsNonRoot=true, got %+v", psc)
	}
	if psc.RunAsUser != nil || psc.RunAsGroup != nil || psc.FSGroup != nil {
		t.Errorf("expected nil RunAsUser/RunAsGroup/FSGroup for OpenShift restricted-v2, got %+v", psc)
	}

	policies := decodeNetworkPolicies(t, rendered)
	for _, name := range []string{pgPolicyName, verifyJobPolicy, managerPolicy} {
		np, ok := policies[name]
		if !ok {
			t.Fatalf("expected NetworkPolicy %s", name)
		}
		dnsRule := np.Spec.Egress[0]
		if len(dnsRule.To) != 1 || dnsRule.To[0].NamespaceSelector == nil ||
			dnsRule.To[0].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "openshift-dns" {
			t.Errorf("%s DNS namespaceSelector = %+v, want openshift-dns", name, dnsRule.To)
		}
		if dnsRule.To[0].PodSelector == nil ||
			dnsRule.To[0].PodSelector.MatchLabels["dns.operator.openshift.io/daemonset-dns"] != "default" {
			t.Errorf("%s DNS podSelector = %+v, want OpenShift default daemonset label", name, dnsRule.To)
		}
		if len(dnsRule.Ports) != 4 {
			t.Fatalf("%s DNS ports len = %d, want 4 (UDP/TCP 53 and 5353): %+v", name, len(dnsRule.Ports), dnsRule.Ports)
		}
		wantPorts := []struct {
			proto corev1.Protocol
			port  int32
		}{
			{corev1.ProtocolUDP, 53},
			{corev1.ProtocolTCP, 53},
			{corev1.ProtocolUDP, 5353},
			{corev1.ProtocolTCP, 5353},
		}
		for i, want := range wantPorts {
			got := dnsRule.Ports[i]
			if got.Protocol == nil || *got.Protocol != want.proto || got.Port == nil || got.Port.IntVal != want.port {
				t.Errorf("%s DNS port[%d] = %+v, want %s/%d", name, i, got, want.proto, want.port)
			}
		}
	}
}
