package local2

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"procanchorage/graph2"
)

func TestPathRefRoundTrip(t *testing.T) {
	refs := []graph2.Ref{
		graph2.MustRef(graph2.DefaultDomain, "api"),
		graph2.MustRef("billing", "worker-1"),
		graph2.MustRef("a-b", "c-1"),
	}
	for _, ref := range refs {
		segment := pathRef(ref)
		if strings.Contains(segment, "/") {
			t.Fatalf("path segment %q must not contain a slash", segment)
		}
		restored, err := parsePathRef(segment)
		if err != nil || restored != ref {
			t.Fatalf("round trip %s -> %q -> %+v, %v", ref, segment, restored, err)
		}
	}
	for _, bad := range []string{"api", "billing", "billing/api", "billing..api", ".api", "billing."} {
		if _, err := parsePathRef(bad); err == nil {
			t.Errorf("accepted invalid path segment %q", bad)
		}
	}
}

func TestMuxCapturesQualifiedRefAsSingleSegment(t *testing.T) {
	mux := http.NewServeMux()
	var captured string
	mux.HandleFunc("GET /v2/services/{service}/process", func(w http.ResponseWriter, r *http.Request) {
		ref, err := refPath(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		captured = ref.Qualified()
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	ref := graph2.MustRef("billing", "api")
	request, err := http.NewRequest(http.MethodGet, server.URL+"/v2/services/"+pathRef(ref)+"/process", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent || captured != ref.Qualified() {
		t.Fatalf("status=%d captured=%q want %s", response.StatusCode, captured, ref.Qualified())
	}
}
