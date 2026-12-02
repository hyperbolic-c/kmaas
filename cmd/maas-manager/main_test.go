package main

import "testing"

func TestParseNodeSelectorEnvBoolAndCallbackConfig(t *testing.T) {
	sel, err := parseNodeSelector("")
	if err != nil || sel != nil {
		t.Fatalf("expected nil selector for empty input, got %v err=%v", sel, err)
	}

	// Valid selector including valid empty Kubernetes label value.
	sel, err = parseNodeSelector("nvidia.com/gpu.present=true, gpu-pool = a100, node-role.kubernetes.io/gpu=")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sel) != 3 || sel["nvidia.com/gpu.present"] != "true" || sel["gpu-pool"] != "a100" || sel["node-role.kubernetes.io/gpu"] != "" {
		t.Fatalf("unexpected parsed selector: %+v", sel)
	}

	// Reject malformed segments, empty segments, duplicate keys, and invalid K8s label names/values.
	badSelectors := []string{
		"onlykey",
		"=val",
		",",
		"a=b,",
		",a=b",
		"a=b,,c=d",
		"gpu=a,gpu=b",
		"invalid key=val",
		"key=invalid value with spaces",
		"-badkey=val",
	}
	for _, bad := range badSelectors {
		if _, err := parseNodeSelector(bad); err == nil {
			t.Fatalf("expected error for malformed selector %q", bad)
		}
	}

	// Strict boolean env parsing.
	t.Setenv("TEST_BOOL_TRUE", "true")
	t.Setenv("TEST_BOOL_FALSE", "false")
	t.Setenv("TEST_BOOL_BAD", "off")
	if v, err := envOrDefaultBool("TEST_BOOL_TRUE", false); err != nil || !v {
		t.Fatalf("expected true, got v=%v err=%v", v, err)
	}
	if v, err := envOrDefaultBool("TEST_BOOL_FALSE", true); err != nil || v {
		t.Fatalf("expected false, got v=%v err=%v", v, err)
	}
	if _, err := envOrDefaultBool("TEST_BOOL_BAD", true); err == nil {
		t.Fatalf("expected error for invalid boolean env value 'off' instead of falling back to true")
	}
	if v, err := envOrDefaultBool("TEST_BOOL_UNSET", false); err != nil || v {
		t.Fatalf("expected fallback false when unset, got v=%v err=%v", v, err)
	}

	// Callback config validation: controller-url requires cluster-id.
	if err := validateCallbackConfig("", ""); err != nil {
		t.Fatalf("expected empty controller-url allowed without cluster-id: %v", err)
	}
	if err := validateCallbackConfig("https://ctrl.example.com", "gpu-cluster-1"); err != nil {
		t.Fatalf("expected valid callback config: %v", err)
	}
	if err := validateCallbackConfig("https://ctrl.example.com", ""); err == nil {
		t.Fatalf("expected error when controller-url is set without cluster-id")
	}
}
