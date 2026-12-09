package server

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// FeatureStage mirrors Kubernetes/etcd KEP-4578 feature gate lifecycle stages.
type FeatureStage string

const (
	StageAlpha FeatureStage = "ALPHA"
	StageBeta  FeatureStage = "BETA"
	StageGA    FeatureStage = "GA"
)

// FeatureSpec defines a single server feature gate.
type FeatureSpec struct {
	Name          string       `json:"name"`
	Stage         FeatureStage `json:"stage"`
	Default       bool         `json:"default"`
	LockToDefault bool         `json:"lock_to_default"`
	Enabled       bool         `json:"enabled"`
}

var defaultFeatureSpecs = []FeatureSpec{
	{Name: "RangeStream", Stage: StageBeta, Default: true},
	{Name: "DistinctLeaseExpiryRevs", Stage: StageBeta, Default: true},
	{Name: "AdaptiveCompression", Stage: StageBeta, Default: true},
	{Name: "CorruptCheck", Stage: StageBeta, Default: true},
	{Name: "InitialCorruptCheck", Stage: StageAlpha, Default: false},
	{Name: "TxnModeWriteWithSharedBuffer", Stage: StageGA, Default: true, LockToDefault: true},
}

// FeatureGates holds parsed server-level feature gate state (KEP-4578/KEP-4647).
type FeatureGates struct {
	specs map[string]FeatureSpec
}

// NewFeatureGates creates a FeatureGates instance with all defaults applied.
func NewFeatureGates() *FeatureGates {
	fg := &FeatureGates{specs: make(map[string]FeatureSpec, len(defaultFeatureSpecs))}
	for _, sp := range defaultFeatureSpecs {
		sp.Enabled = sp.Default
		fg.specs[sp.Name] = sp
	}
	return fg
}

// Set parses a comma-separated "Name=true,Other=false" specification.
func (fg *FeatureGates) Set(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		parts := strings.SplitN(entry, "=", 2)
		if len(parts) != 2 {
			return fmt.Errorf("invalid feature gate %q (want Name=true|false)", entry)
		}
		name := strings.TrimSpace(parts[0])
		val, err := strconv.ParseBool(strings.TrimSpace(parts[1]))
		if err != nil {
			return fmt.Errorf("invalid feature gate boolean %q: %w", entry, err)
		}
		sp, ok := fg.specs[name]
		if !ok {
			return fmt.Errorf("unknown feature gate %q", name)
		}
		if sp.LockToDefault && val != sp.Default {
			return fmt.Errorf("cannot change locked %s feature gate %q from %v", sp.Stage, name, sp.Default)
		}
		sp.Enabled = val
		fg.specs[name] = sp
	}
	return nil
}

// Enabled reports whether the named feature gate is enabled.
func (fg *FeatureGates) Enabled(name string) bool {
	if fg == nil {
		return false
	}
	return fg.specs[name].Enabled
}

// List returns all feature gate specs sorted by name.
func (fg *FeatureGates) List() []FeatureSpec {
	out := make([]FeatureSpec, 0, len(fg.specs))
	for _, sp := range fg.specs {
		out = append(out, sp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
