package graph

import (
	"strings"
	"testing"
)

func TestReserveOnPauseAliasesCanonicalize(t *testing.T) {
	for _, raw := range []string{
		`{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"],"listen":"127.0.0.1:18080","reserve_on_pause":true}}}`,
		`{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"],"listen":"127.0.0.1:18080","keep_port_on_pause":true}}}`,
		`{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"],"listen":"127.0.0.1:18080","reserve_port_on_pause":true}}}`,
	} {
		manifest, err := Decode(strings.NewReader(raw))
		if err != nil {
			t.Fatalf("decode %s: %v", raw, err)
		}
		service := manifest.Services["a"]
		if !service.ReserveOnPause {
			t.Fatalf("reservation policy not canonicalized for %s: %+v", raw, service)
		}
		if service.KeepPortOnPause || service.ReservePortOnPause {
			t.Fatalf("alias fields must be cleared after normalization: %+v", service)
		}
	}

	// reserve_on_pause on an ephemeral port is a contract error.
	bad := `{"version":1,"revision":1,"services":{"a":{"command":["/bin/true"],"reserve_on_pause":true}}}`
	if _, err := Decode(strings.NewReader(bad)); err == nil {
		t.Fatal("reserve_on_pause with ephemeral listen must be rejected")
	}
}
