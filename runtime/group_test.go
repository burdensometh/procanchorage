package runtime

import (
	"os"
	"strings"
	"testing"

	"procanchorage/graph"
)

func TestChildEnvironmentPreservesLegacySinglePortContract(t *testing.T) {
	launch := Launch{
		Service: "legacy", Generation: 7, Address: "127.0.0.1:9000",
		Spec:      graph.Service{Listen: "127.0.0.1:0"},
		Listeners: make([]*os.File, 1),
		Endpoints: []Endpoint{{Name: "primary", Address: "127.0.0.1:9000", FD: 3, Primary: true}},
	}
	env := environmentMap(childEnvironment(launch))
	if env[ListenerEnv] != "3" || env[StartGateEnv] != "4" {
		t.Fatalf("legacy descriptors changed: fd=%s gate=%s", env[ListenerEnv], env[StartGateEnv])
	}
	if env[AddressEnv] != "127.0.0.1:9000" {
		t.Fatalf("legacy address = %q", env[AddressEnv])
	}
	if env[ListenersEnv] != "primary=3" {
		t.Fatalf("listeners = %q", env[ListenersEnv])
	}
	if env[ListenGroupEnv] != "" {
		t.Fatalf("legacy service advertises a group: %q", env[ListenGroupEnv])
	}
}

func TestChildEnvironmentDescribesEveryGroupEndpoint(t *testing.T) {
	launch := Launch{
		Service: "grouped", Generation: 9, Address: "127.0.0.1:9000",
		Spec: graph.Service{
			Listen:      "127.0.0.1:9000",
			ListenGroup: &graph.ListenGroup{Name: "edge"},
		},
		Listeners: make([]*os.File, 3),
		Endpoints: []Endpoint{
			{Name: "primary", Address: "127.0.0.1:9000", FD: 3, Primary: true},
			{Name: "admin", Address: "127.0.0.1:9001", FD: 4},
			{Name: "metrics", Address: "127.0.0.1:9002", FD: 5},
		},
	}
	env := environmentMap(childEnvironment(launch))
	if env[StartGateEnv] != "6" {
		t.Fatalf("start gate follows the last listener: %q", env[StartGateEnv])
	}
	if env[ListenerEnv] != "3" {
		t.Fatalf("primary descriptor changed: %q", env[ListenerEnv])
	}
	if env[ListenersEnv] != "primary=3,admin=4,metrics=5" {
		t.Fatalf("listeners = %q", env[ListenersEnv])
	}
	if env[AddressEnv] != "primary=127.0.0.1:9000,admin=127.0.0.1:9001,metrics=127.0.0.1:9002" {
		t.Fatalf("addresses = %q", env[AddressEnv])
	}
	if env[ListenGroupEnv] != "edge" {
		t.Fatalf("group = %q", env[ListenGroupEnv])
	}
}

func TestParseListenersEnvRoundTrips(t *testing.T) {
	specs, err := parseListenersEnv("primary=3,admin=4", 3)
	if err != nil || len(specs) != 2 || specs[0].name != "primary" || specs[1].fd != 4 {
		t.Fatalf("parsed = %+v, %v", specs, err)
	}
	for _, bad := range []string{"primary", "primary=2", "primary=3,primary=4", "Primary=3", "primary=3,admin=3"} {
		if _, err := parseListenersEnv(bad, 3); err == nil {
			t.Errorf("accepted invalid listener map %q", bad)
		}
	}
	if specs, err := parseListenersEnv("", 3); err != nil || len(specs) != 0 {
		t.Fatalf("empty map = %+v, %v", specs, err)
	}
}

func environmentMap(env []string) map[string]string {
	out := make(map[string]string, len(env))
	for _, entry := range env {
		if key, value, found := strings.Cut(entry, "="); found {
			out[key] = value
		}
	}
	return out
}

func TestParseAddressEnvHandlesSingleNamedEndpoint(t *testing.T) {
	// A one-endpoint group may use any endpoint name; the bare address must map
	// to that name rather than the literal "primary".
	got := parseAddressEnv("127.0.0.1:9000", []listenerSpec{{name: "admin", fd: 3}})
	if got["admin"] != "127.0.0.1:9000" || len(got) != 1 {
		t.Fatalf("single named endpoint = %+v", got)
	}
	multi := parseAddressEnv("primary=127.0.0.1:9000,admin=127.0.0.1:9001", []listenerSpec{{name: "primary", fd: 3}, {name: "admin", fd: 4}})
	if multi["primary"] != "127.0.0.1:9000" || multi["admin"] != "127.0.0.1:9001" {
		t.Fatalf("multi endpoint = %+v", multi)
	}
}
