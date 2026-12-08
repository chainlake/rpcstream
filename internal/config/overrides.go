package config

import (
	"strings"
)

// OverrideOptions mirrors rpcstream/config/overrides.py apply_runtime_overrides parameters.
type OverrideOptions struct {
	Mode              *string
	From              any
	FromSet           bool
	To                any
	ToSet             bool
	Entities          []string
	EntitiesSet       bool
	EOSEnabled        *bool
	EngineConcurrency *int
}

// ApplyRuntimeOverrides mirrors rpcstream/config/overrides.py.
func ApplyRuntimeOverrides(base *PipelineConfig, opts OverrideOptions) (*PipelineConfig, error) {
	// Shallow copy then deep for slices where needed.
	clone := *base
	clone.Entities = append([]string(nil), base.Entities...)
	// Copy chain etc. (structs copy fine)
	changed := false

	if opts.Mode != nil {
		clone.Pipeline.Mode = opts.Mode
		changed = true
	}
	if opts.FromSet {
		clone.Pipeline.From = opts.From
		changed = true
	}
	if opts.ToSet {
		clone.Pipeline.To = opts.To
		changed = true
	}
	// Infer mode if not explicitly set (mirrors Python: if mode is None: infer from to)
	if opts.Mode == nil {
		inferred := "realtime"
		if clone.Pipeline.To != nil {
			if s, ok := clone.Pipeline.To.(string); ok && strings.TrimSpace(s) == "" {
				// empty string => treat as not set (realtime)
			} else {
				inferred = "backfill"
			}
		}
		m := inferred
		// Only override if not already set to inferred? Always set to inferred when Mode==nil
		// (matches Python which sets pipeline["mode"] = inferred)
		clone.Pipeline.Mode = &m
		// Consider this a change for naming if original To presence differs?
		if base.Pipeline.Mode == nil || strings.ToLower(strings.TrimSpace(*base.Pipeline.Mode)) != inferred {
			changed = true
		}
	}
	// Realtime clears end block.
	if clone.Pipeline.Mode != nil && strings.ToLower(strings.TrimSpace(*clone.Pipeline.Mode)) == "realtime" {
		clone.Pipeline.To = nil
	}

	if opts.EntitiesSet {
		clone.Entities = append([]string(nil), opts.Entities...)
		changed = true
	}
	if opts.EOSEnabled != nil {
		clone.Kafka.EOS.Enabled = *opts.EOSEnabled
		changed = true
	}
	if opts.EngineConcurrency != nil {
		clone.Engine.Concurrency = *opts.EngineConcurrency
		changed = true
	}

	if changed {
		modeStr := ""
		if clone.Pipeline.Mode != nil {
			modeStr = *clone.Pipeline.Mode
		}
		name := BuildPipelineName(clone.Chain.Name, clone.Chain.Network, modeStr, clone.Pipeline.From, clone.Pipeline.To)
		clone.Pipeline.Name = &name
	}

	if _, err := NormalizePipeline(clone.Pipeline); err != nil {
		return nil, err
	}
	if err := clone.Validate(); err != nil {
		return nil, err
	}
	return &clone, nil
}
