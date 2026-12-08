package kafka

import (
	"os"
	"strings"
	"testing"
)

func TestEnsureSchemaRegistryHostBypassesProxy_AddsHost(t *testing.T) {
	t.Setenv("NO_PROXY", "localhost,127.0.0.1,192.168.122.0/24")
	t.Setenv("no_proxy", "localhost,127.0.0.1,192.168.122.0/24")

	EnsureSchemaRegistryHostBypassesProxy("http://192.168.122.50:30081")

	for _, env := range []string{"NO_PROXY", "no_proxy"} {
		v := os.Getenv(env)
		parts := strings.Split(v, ",")
		found := false
		for _, p := range parts {
			if strings.TrimSpace(p) == "192.168.122.50" {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s must contain 192.168.122.50, got %q", env, v)
		}
	}
}

func TestEnsureSchemaRegistryHostBypassesProxy_Idempotent(t *testing.T) {
	t.Setenv("NO_PROXY", "localhost,192.168.122.50")
	os.Unsetenv("no_proxy")

	EnsureSchemaRegistryHostBypassesProxy("http://192.168.122.50:30081")
	EnsureSchemaRegistryHostBypassesProxy("http://192.168.122.50:30081")

	v := os.Getenv("NO_PROXY")
	count := 0
	for _, p := range strings.Split(v, ",") {
		if strings.TrimSpace(p) == "192.168.122.50" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("NO_PROXY must contain 192.168.122.50 exactly once, got %q (count %d)", v, count)
	}
	if got := os.Getenv("no_proxy"); got != "192.168.122.50" {
		t.Fatalf("no_proxy = %q, want 192.168.122.50", got)
	}
}

func TestEnsureSchemaRegistryHostBypassesProxy_EmptyURLNoOp(t *testing.T) {
	t.Setenv("NO_PROXY", "localhost")
	t.Setenv("no_proxy", "localhost")
	EnsureSchemaRegistryHostBypassesProxy("")
	if got := os.Getenv("NO_PROXY"); got != "localhost" {
		t.Fatalf("empty URL must not modify NO_PROXY, got %q", got)
	}
}

func TestEnsureSchemaRegistryHostBypassesProxy_ParsesHostnameOnly(t *testing.T) {
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	EnsureSchemaRegistryHostBypassesProxy("https://registry.example.com:8081/path")
	if !strings.Contains(os.Getenv("NO_PROXY"), "registry.example.com") {
		t.Fatalf("NO_PROXY must contain registry.example.com, got %q", os.Getenv("NO_PROXY"))
	}
	if strings.Contains(os.Getenv("NO_PROXY"), ":8081") {
		t.Fatalf("NO_PROXY must contain hostname without port, got %q", os.Getenv("NO_PROXY"))
	}
}

func TestSchemaRegistryConfPorted(t *testing.T) {
	conf := SchemaRegistryConf("http://registry:8081", "")
	if conf["url"] != "http://registry:8081" {
		t.Fatalf("url = %q", conf["url"])
	}
	if _, ok := conf["basic.auth.user.info"]; ok {
		t.Fatalf("empty auth must not set basic.auth.user.info")
	}
	conf2 := SchemaRegistryConf("http://registry:8081", "user:pass")
	if conf2["basic.auth.user.info"] != "user:pass" {
		t.Fatalf("auth = %q", conf2["basic.auth.user.info"])
	}
}
