package main

import (
	"context"
	"strings"
	"testing"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/config"
)

func TestBuildStorageSinkRequiresRuntimeChainUID(t *testing.T) {
	rt := &config.RuntimeConfig{SinkType: "parquet_s3"}
	if _, err := buildStorageSink(context.Background(), rt, &config.PipelineConfig{}, nil, checkpoint.Identity{}, nil); err == nil || !strings.Contains(err.Error(), "chain_uid") {
		t.Fatalf("expected missing chain_uid startup error, got %v", err)
	}
	rt.ChainUID = "evm:1"
	cid := checkpoint.Identity{ChainUID: "evm:56"}
	if _, err := buildStorageSink(context.Background(), rt, &config.PipelineConfig{}, nil, cid, nil); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("expected chain_uid mismatch startup error, got %v", err)
	}
}
