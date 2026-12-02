package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"procanchorage/graph/jsondoc"
)

const (
	ManifestVersion = 1
	MaxManifest     = 2 << 20
	MaxServices     = 256
)

var serviceName = regexp.MustCompile("^[a-z][a-z0-9-]{0,63}$")
var envName = regexp.MustCompile("^[A-Za-z_][A-Za-z_0-9]{0,63}$")

type Manifest struct {
	Version  int                `json:"version"`
	Revision uint64             `json:"revision"`
	Services map[string]Service `json:"services"`
}

type Service struct {
	Command   []string          `json:"command"`
	Directory string            `json:"directory,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	After     []string          `json:"after,omitempty"`
	Listen    string            `json:"listen"`
	Disabled  bool              `json:"disabled,omitempty"`
	Probe     Probe             `json:"probe"`
	Restart   Restart           `json:"restart"`
	StopMS    int               `json:"stop_ms"`
}

type Probe struct {
	Path      string `json:"path"`
	EveryMS   int    `json:"every_ms"`
	TimeoutMS int    `json:"timeout_ms"`
	StartupMS int    `json:"startup_ms"`
}

type Restart struct {
	Mode      string         `json:"mode"`
	BaseMS    int            `json:"base_ms"`
	MaximumMS int            `json:"maximum_ms"`
	StableMS  int            `json:"stable_ms"`
	Budget    *RestartBudget `json:"budget,omitempty"`
}

// RestartBudget bounds automatic restarts after abnormal exits. At most Limit
// restarts are admitted inside any rolling WindowMS interval. The zero pointer
// means automatic restarts are not budgeted.
type RestartBudget struct {
	Limit    int `json:"limit"`
	WindowMS int `json:"window_ms"`
}

func Decode(reader io.Reader) (Manifest, error) {
	var manifest Manifest
	if err := jsondoc.Decode(reader, MaxManifest, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	return Normalize(manifest)
}

func Normalize(input Manifest) (Manifest, error) {
	if input.Version != ManifestVersion || input.Revision == 0 {
		return Manifest{}, errors.New("manifest requires version 1 and a positive revision")
	}
	if input.Services == nil || len(input.Services) > MaxServices {
		return Manifest{}, fmt.Errorf("manifest requires a services object with at most %d services", MaxServices)
	}
	out := Manifest{
		Version: input.Version, Revision: input.Revision,
		Services: make(map[string]Service, len(input.Services)),
	}
	addresses := make(map[string]string)
	for _, name := range Names(input.Services) {
		if !ValidName(name) {
			return Manifest{}, fmt.Errorf("invalid service name %q", name)
		}
		service, err := normalizeService(input.Services[name])
		if err != nil {
			return Manifest{}, fmt.Errorf("service %s: %w", name, err)
		}
		address, _ := netip.ParseAddrPort(service.Listen)
		if address.Port() != 0 {
			if other := addresses[service.Listen]; other != "" {
				return Manifest{}, fmt.Errorf("services %s and %s request the same fixed listener %s", other, name, service.Listen)
			}
			addresses[service.Listen] = name
		}
		out.Services[name] = service
	}
	return out, nil
}

func normalizeService(service Service) (Service, error) {
	if len(service.Command) == 0 || len(service.Command) > 64 {
		return Service{}, errors.New("command must contain 1–64 arguments")
	}
	if !cleanAbsolutePath(service.Command[0]) {
		return Service{}, errors.New("executable must be a clean absolute path")
	}
	for _, arg := range service.Command {
		if len(arg) > 4096 || strings.ContainsRune(arg, 0) {
			return Service{}, errors.New("invalid command argument")
		}
	}
	if service.Directory != "" && !cleanAbsolutePath(service.Directory) {
		return Service{}, errors.New("directory must be a clean absolute path")
	}
	service.Command = slices.Clone(service.Command)
	env, err := normalizeEnv(service.Env)
	if err != nil {
		return Service{}, err
	}
	service.Env = env
	if len(service.After) > MaxServices {
		return Service{}, errors.New("too many dependencies")
	}
	service.After = slices.Clone(service.After)
	slices.Sort(service.After)
	for i, name := range service.After {
		if !ValidName(name) || (i > 0 && service.After[i-1] == name) {
			return Service{}, fmt.Errorf("invalid or repeated dependency %q", name)
		}
	}
	if service.Listen == "" {
		service.Listen = "127.0.0.1:0"
	}
	address, err := netip.ParseAddrPort(service.Listen)
	if err != nil || address.Addr().Zone() != "" || !address.Addr().IsLoopback() {
		return Service{}, errors.New("listen must be a numeric loopback IP and port")
	}
	service.Listen = netip.AddrPortFrom(address.Addr().Unmap(), address.Port()).String()
	if err := normalizeProbe(&service.Probe); err != nil {
		return Service{}, err
	}
	if err := normalizeRestart(&service.Restart); err != nil {
		return Service{}, err
	}
	if err := defaultMS(&service.StopMS, 1500, 20, 30000, "stop_ms"); err != nil {
		return Service{}, err
	}
	return service, nil
}

func normalizeEnv(input map[string]string) (map[string]string, error) {
	if len(input) > 64 {
		return nil, errors.New("too many environment entries")
	}
	if len(input) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		if !envName.MatchString(key) || strings.HasPrefix(key, "PROCANCHORAGE_") ||
			strings.ContainsRune(value, 0) || len(value) > 4096 {
			return nil, fmt.Errorf("invalid environment entry %q", key)
		}
		out[key] = value
	}
	return out, nil
}

func normalizeProbe(probe *Probe) error {
	if probe.Path == "" {
		probe.Path = "/ready"
	}
	if !strings.HasPrefix(probe.Path, "/") || strings.HasPrefix(probe.Path, "//") ||
		strings.ContainsAny(probe.Path, "?#\\\r\n\t ") || len(probe.Path) > 128 {
		return errors.New("probe.path must be an absolute HTTP path")
	}
	if _, err := url.ParseRequestURI(probe.Path); err != nil {
		return errors.New("probe.path contains invalid HTTP escaping")
	}
	if err := defaultMS(&probe.EveryMS, 100, 10, 60000, "probe.every_ms"); err != nil {
		return err
	}
	if err := defaultMS(&probe.TimeoutMS, 80, 5, 30000, "probe.timeout_ms"); err != nil {
		return err
	}
	if err := defaultMS(&probe.StartupMS, 3000, 20, 120000, "probe.startup_ms"); err != nil {
		return err
	}
	if probe.TimeoutMS > probe.StartupMS {
		return errors.New("probe timeout exceeds the startup window")
	}
	return nil
}

func normalizeRestart(restart *Restart) error {
	if restart.Mode == "" {
		restart.Mode = "on-failure"
	}
	switch restart.Mode {
	case "never", "on-failure", "always":
	default:
		return errors.New("restart.mode must be never, on-failure or always")
	}
	if err := defaultMS(&restart.BaseMS, 200, 10, 120000, "restart.base_ms"); err != nil {
		return err
	}
	if err := defaultMS(&restart.MaximumMS, 2000, 10, 300000, "restart.maximum_ms"); err != nil {
		return err
	}
	if err := defaultMS(&restart.StableMS, 5000, 20, 3600000, "restart.stable_ms"); err != nil {
		return err
	}
	if restart.BaseMS > restart.MaximumMS {
		return errors.New("restart base exceeds the maximum")
	}
	return normalizeRestartBudget(restart)
}

func normalizeRestartBudget(restart *Restart) error {
	if restart.Budget == nil {
		return nil
	}
	budget := *restart.Budget
	if budget.Limit < 1 || budget.Limit > 64 {
		return errors.New("restart.budget.limit must be in [1, 64]")
	}
	if budget.WindowMS < 100 || budget.WindowMS > 86400000 {
		return errors.New("restart.budget.window_ms must be in [100, 86400000] milliseconds")
	}
	if budget.WindowMS < restart.MaximumMS {
		return errors.New("restart.budget.window_ms must cover the restart maximum backoff")
	}
	restart.Budget = &budget
	return nil
}

func defaultMS(value *int, fallback, minimum, maximum int, field string) error {
	if *value == 0 {
		*value = fallback
	}
	if *value < minimum || *value > maximum {
		return fmt.Errorf("%s must be in [%d, %d] milliseconds", field, minimum, maximum)
	}
	return nil
}

func cleanAbsolutePath(path string) bool {
	return len(path) <= 4096 && filepath.IsAbs(path) && filepath.Clean(path) == path && !strings.ContainsRune(path, 0)
}

func ValidName(name string) bool {
	return serviceName.MatchString(name)
}

func Names[V any](values map[string]V) []string {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func Milliseconds(ms int) time.Duration {
	return time.Duration(ms) * time.Millisecond
}

func Digest(manifest Manifest) string {
	raw, _ := json.Marshal(manifest)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
