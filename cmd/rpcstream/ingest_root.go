package main

import (
	"fmt"
	"strings"

	"github.com/chainlake/rpcstream/internal/config"
)

// runIngestFromRoot mirrors the Python root command (`rpcstream --from ... --to ...`).
// No subcommand = ingest, with --from/--to/--entity flags controlling mode.
func runIngestFromRoot() error {
	cfg, rt, log, err := loadCfg()
	if err != nil {
		return err
	}
	if fromFlag != "" {
		rt.StartCursor = fromFlag
	}
	if toFlag > 0 {
		end := toFlag
		rt.EndCursor = &end
		rt.PipelineMode = "backfill"
	}
	if entityFlag != "" {
		cfg.Entities = splitEntities(entityFlag)
		rt.Entities = cfg.Entities
		// Re-resolve internal entities for the overridden set.
		rt.Internal = resolveInternal(rt.ChainType, cfg.Entities)
	}
	if rt.PipelineMode == "backfill" || rt.EndCursor != nil {
		return runBackfillWithRT(rt)
	}
	return runRealtime(rt, log)
}

func splitEntities(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if n := strings.TrimSpace(p); n != "" {
			out = append(out, n)
		}
	}
	return out
}

func resolveInternal(chainType string, entities []string) []string {
	// Mirror config.resolveInternalEntities: block context is implied by log/receipt.
	set := map[string]bool{}
	for _, e := range entities {
		set[e] = true
	}
	out := append([]string{}, entities...)
	if (set["log"] || set["receipt"]) && !set["block"] {
		out = append(out, "block")
	}
	return out
}

var _ = config.RuntimeConfig{}
var _ = fmt.Sprintf
