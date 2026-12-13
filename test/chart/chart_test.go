package chart_test

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
)

const (
	releaseName      = "cnpg-mint"
	pgPolicyName     = "cnpg-mint-pg-policy"
	verifyJobPolicy  = "cnpg-mint-verify-job-policy"
	storageNamespace = "storage"
)

func renderChart(t *testing.T, extraArgs ...string) string {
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
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, string(out))
	}
	return string(out)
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

	t.Run("enabled renders honorLabels and properly escaped PrometheusRule with int64 threshold", func(t *testing.T) {
		rendered := renderChart(t,
			"--set", "metrics.serviceMonitor.enabled=true",
			"--set", "metrics.serviceMonitor.honorLabels=true",
			"--set", "metrics.prometheusRule.enabled=true",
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
			"> 1209600",
			"more than 1209600 seconds",
			"CNPG DR verification runs failed in the last 24h ({{ $labels.policy_namespace }}/{{ $labels.policy }})",
			"RecoveryPolicy {{ $labels.policy }} in namespace {{ $labels.policy_namespace }} recorded",
		} {
			if !strings.Contains(rendered, want) {
				t.Errorf("rendered PrometheusRule missing %q", want)
			}
		}
		for _, forbidden := range []string{
			"{{ $labels.namespace }}",
			"1.2096e+06",
		} {
			if strings.Contains(rendered, forbidden) {
				t.Errorf("rendered PrometheusRule must not contain %q", forbidden)
			}
		}
	})
}
