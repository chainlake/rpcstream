// Package chain routes chain types to fetch implementations.
// Mirrors rpcstream/adapters/__init__.py build_chain_adapter dispatch.
package chain

import (
	"context"
	"fmt"

	"github.com/chainlake/rpcstream/internal/chain/evm"
	"github.com/chainlake/rpcstream/internal/chain/sui"
	"github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/rpc"
	"github.com/chainlake/rpcstream/internal/runner"
)

// FetchFunc reuses the runner fetch shape (single definition, no cycles:
// runner never imports chain).
type FetchFunc = runner.FetchFunc

// ForChain returns the fetcher for a chain type + entity set.
func ForChain(chainType string, s *rpc.Scheduler, entities []string) (FetchFunc, error) {
	switch chainType {
	case "evm":
		return func(ctx context.Context, cursor int64) (engine.RowBundle, rpc.PhaseStat, error) {
			return evm.Fetch(ctx, s, cursor, entities)
		}, nil
	case "sui":
		return nil, sui.ErrNotImplemented("fetcher")
	default:
		return nil, fmt.Errorf("unknown chain type %q", chainType)
	}
}

// PrimaryUnit mirrors the chain profile primary_unit (block | checkpoint | ...).
func PrimaryUnit(chainType string) string {
	if chainType == "sui" {
		return sui.PrimaryUnit
	}
	return "block"
}
