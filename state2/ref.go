// Package state2 persists the version 2 supervisor document. Service
// identifiers are graph2.Ref values, so the same bare name can exist in two
// domains without colliding. A migrated native version 1 document keeps its
// historical receipts: their bare service names bind to the default domain.
package state2

import (
	"encoding/json"

	"procanchorage/graph2"
)

// Ref is the on-disk representation used for every nested service reference
// (instances, leases, receipts and view payloads). Unlike a JSON map key it
// always emits the fully qualified form, including the explicit "default/"
// prefix, so a text round trip can never drop the domain. A zero value is
// preserved as null for global receipts that name no service.
type Ref graph2.Ref

func AsRef(ref graph2.Ref) Ref { return Ref(ref) }

func (ref Ref) Ref() graph2.Ref { return graph2.Ref(ref) }

func (ref Ref) IsZero() bool { return graph2.Ref(ref).IsZero() }

func (ref Ref) Valid() bool { return graph2.Ref(ref).Valid() }

func (ref Ref) String() string { return graph2.Ref(ref).String() }

func (ref Ref) MarshalJSON() ([]byte, error) {
	if ref.IsZero() {
		return []byte("null"), nil
	}
	return json.Marshal(graph2.Ref(ref).Qualified())
}

func (ref *Ref) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		*ref = Ref{}
		return nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return err
	}
	parsed, err := graph2.ParseQualified(text)
	if err != nil {
		return err
	}
	*ref = Ref(parsed)
	return nil
}

// keyFor renders a ref for use as a JSON object key. Map keys always carry
// the explicit domain, including "default/" for the default domain, so a
// round trip through text cannot strip the domain off a key.
func keyFor(ref graph2.Ref) string {
	return ref.Qualified()
}

// parseKey restores a ref from an explicit map key.
func parseKey(text string) (graph2.Ref, error) {
	return graph2.ParseQualified(text)
}
