// Package evm DAG helpers mirror rpcstream/adapters/evm/dag.py.
// Entity dependency resolution is used by the planner and config resolver
// to determine which internal entities must be fetched for a requested sink set.
package evm

import "strings"

// Order constants mirror Python SINK_ENTITY_ORDER / INTERNAL_ENTITY_ORDER.
var SinkEntityOrder = []string{"block", "transaction", "log", "token_transfer", "trace", "raw_envelope"}

var InternalEntityOrder = []string{"block", "transaction", "receipt", "log", "trace", "raw_envelope"}

// EntityDependencies mirrors Python ENTITY_DEPENDENCIES.
var EntityDependencies = map[string][]string{
	"block":          {"block"},
	"transaction":    {"block", "transaction", "receipt"},
	"log":            {"block", "receipt", "log"},
	"token_transfer": {"log"},
	"trace":          {"block", "trace"},
	"receipt":        {"block", "receipt"},
	"raw_envelope":   {"raw_envelope"},
}

// ResolveInternalEntities mirrors Python resolve_internal_entities.
func ResolveInternalEntities(requested []string) []string {
	reqSet := map[string]bool{}
	for _, e := range requested {
		e = strings.ToLower(strings.TrimSpace(e))
		if e != "" {
			reqSet[e] = true
		}
	}
	internal := map[string]bool{}
	pending := []string{}
	for e := range reqSet {
		pending = append(pending, e)
	}
	for len(pending) > 0 {
		entity := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if internal[entity] {
			continue
		}
		internal[entity] = true
		deps, ok := EntityDependencies[entity]
		if !ok {
			deps = []string{entity}
		}
		for _, d := range deps {
			if !internal[d] {
				pending = append(pending, d)
			}
		}
	}
	out := []string{}
	for _, e := range InternalEntityOrder {
		if internal[e] {
			out = append(out, e)
		}
	}
	return out
}

// ResolveSinkEntities mirrors Python resolve_sink_entities.
func ResolveSinkEntities(requested []string) []string {
	reqSet := map[string]bool{}
	for _, e := range requested {
		e = strings.ToLower(strings.TrimSpace(e))
		if e != "" {
			reqSet[e] = true
		}
	}
	out := []string{}
	for _, e := range SinkEntityOrder {
		if reqSet[e] {
			out = append(out, e)
		}
	}
	return out
}

// TopicKindForEntity mirrors Python topic_kind_for_entity.
func TopicKindForEntity(entity string) string {
	if entity == "token_transfer" || entity == "raw_envelope" {
		return ""
	}
	if entity == "transaction" {
		return "enriched"
	}
	return "raw"
}
