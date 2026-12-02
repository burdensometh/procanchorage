// Package graph2 defines the version 2 launch manifest. A service is
// identified by a Ref: a domain plus a service name. Two domains may each
// declare a service with the same bare name; a Ref keeps them distinct.
package graph2

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// DefaultDomain is assigned to every service and dependency declared by a
// native version 1 manifest when it is reopened under the version 2 model.
const DefaultDomain = "default"

var (
	domainToken  = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")
	serviceToken = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")
)

// MaxRefLength bounds the qualified "domain/name" identifier used on disk,
// on the control socket and in child environment values.
const MaxRefLength = 128

// Ref identifies one service within one domain.
type Ref struct {
	Domain string `json:"domain"`
	Name   string `json:"name"`
}

// ValidName reports whether token is an acceptable bare service name.
func ValidName(name string) bool { return serviceToken.MatchString(name) }

// ValidDomain reports whether token is an acceptable domain identifier.
func ValidDomain(domain string) bool { return domainToken.MatchString(domain) }

// IsZero reports whether the ref is the empty value.
func (ref Ref) IsZero() bool { return ref.Domain == "" && ref.Name == "" }

// Valid reports whether both components satisfy the token grammar.
func (ref Ref) Valid() bool { return ValidDomain(ref.Domain) && ValidName(ref.Name) }

// String renders the canonical qualified identifier. A ref in the default
// domain renders as its bare name so legacy v1 identifiers stay legible.
func (ref Ref) String() string {
	if ref.Domain == "" || ref.Domain == DefaultDomain {
		return ref.Name
	}
	return ref.Domain + "/" + ref.Name
}

// Qualified always renders the explicit "domain/name" form, even for the
// default domain. It is used for cross-domain dependencies whose bare name
// would otherwise resolve to the declaring service's own domain.
func (ref Ref) Qualified() string {
	if ref.Domain == "" {
		return ref.Name
	}
	return ref.Domain + "/" + ref.Name
}

// MarshalJSON emits the fully qualified form so a text round trip never
// drops the domain, or null for the zero ref. A bare default-domain name is
// still accepted when decoding.
func (ref Ref) MarshalJSON() ([]byte, error) {
	if ref.IsZero() {
		return []byte("null"), nil
	}
	if !ref.Valid() {
		return nil, fmt.Errorf("cannot marshal invalid service reference %q/%q", ref.Domain, ref.Name)
	}
	return json.Marshal(ref.Qualified())
}

// MarshalText lets Ref serve as a JSON object key and always carries the
// explicit domain for the same round-trip guarantee.
func (ref Ref) MarshalText() ([]byte, error) {
	if ref.IsZero() {
		return []byte(""), nil
	}
	if !ref.Valid() {
		return nil, fmt.Errorf("cannot marshal invalid service reference %q/%q", ref.Domain, ref.Name)
	}
	return []byte(ref.Qualified()), nil
}

// UnmarshalText parses a bare or qualified reference, complementing
// MarshalText for JSON object keys. An empty token yields the zero ref.
func (ref *Ref) UnmarshalText(raw []byte) error {
	if len(raw) == 0 {
		*ref = Ref{}
		return nil
	}
	parsed, err := ParseRef(string(raw))
	if err != nil {
		return err
	}
	*ref = parsed
	return nil
}

// UnmarshalJSON accepts both a bare name (resolved later against a context
// domain) and a qualified "domain/name" reference. Bare references keep an
// empty domain here; resolution against the declaring service's domain
// happens during Normalize.
func (ref *Ref) UnmarshalJSON(raw []byte) error {
	if string(raw) == "null" {
		*ref = Ref{}
		return nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return errors.New("service reference must be a string")
	}
	parsed, err := ParseRef(text)
	if err != nil {
		return err
	}
	*ref = parsed
	return nil
}

// ParseRef parses a bare name or a qualified "domain/name" reference. A bare
// name has an empty domain and is resolved to a context domain later.
func ParseRef(text string) (Ref, error) {
	if text == "" || len(text) > MaxRefLength || strings.ContainsAny(text, "\x00\r\n\t ") {
		return Ref{}, fmt.Errorf("invalid service reference %q", text)
	}
	if !strings.Contains(text, "/") {
		if !ValidName(text) {
			return Ref{}, fmt.Errorf("invalid service reference %q", text)
		}
		return Ref{Name: text}, nil
	}
	domain, name, found := strings.Cut(text, "/")
	if !found || strings.Contains(name, "/") || !ValidDomain(domain) || !ValidName(name) {
		return Ref{}, fmt.Errorf("invalid qualified service reference %q", text)
	}
	return Ref{Domain: domain, Name: name}, nil
}

// ParseQualified parses a reference that must name its domain explicitly. It
// is used for operator queries that have no declaring domain for context.
func ParseQualified(text string) (Ref, error) {
	ref, err := ParseRef(text)
	if err != nil {
		return Ref{}, err
	}
	if ref.Domain == "" {
		return Ref{}, fmt.Errorf("reference %q must be qualified as domain/name", text)
	}
	return ref, nil
}

// In renders a bare reference inside contextDomain. An already qualified
// reference is returned unchanged.
func In(text, contextDomain string) (Ref, error) {
	ref, err := ParseRef(text)
	if err != nil {
		return Ref{}, err
	}
	if ref.Domain != "" {
		return ref, nil
	}
	if !ValidDomain(contextDomain) {
		return Ref{}, fmt.Errorf("invalid dependency domain %q", contextDomain)
	}
	ref.Domain = contextDomain
	return ref, nil
}

// MustRef constructs a Ref from validated literals; it panics on bad input
// and exists only for tests and fixed constants.
func MustRef(domain, name string) Ref {
	ref := Ref{Domain: domain, Name: name}
	if !ref.Valid() {
		panic(fmt.Sprintf("invalid ref %q/%q", domain, name))
	}
	return ref
}
