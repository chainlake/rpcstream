package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/config"
	"github.com/chainlake/rpcstream/internal/sink"
	"github.com/chainlake/rpcstream/internal/storage"
)

// buildStorageSink wires parquet_s3 / databricks (mirror main.py sink setup).
// The file store is shared with wireRunner's resume so checkpoint reads and
// writes go through one path.
func buildStorageSink(ctx context.Context, rt *config.RuntimeConfig, cfg *config.PipelineConfig, store *checkpoint.FileStore, cid checkpoint.Identity, log logIface) (sink.Interface, error) {
	if rt.SinkType != "parquet_s3" && rt.SinkType != "databricks" {
		return nil, fmt.Errorf("unknown storage sink %q", rt.SinkType)
	}
	chainUID := strings.TrimSpace(rt.ChainUID)
	if chainUID == "" {
		return nil, fmt.Errorf("storage sink requires a non-empty chain_uid from the active chain profile")
	}
	if cidChainUID := strings.TrimSpace(cid.ChainUID); cidChainUID != "" && cidChainUID != chainUID {
		return nil, fmt.Errorf("storage sink chain_uid mismatch: runtime=%q checkpoint=%q", chainUID, cidChainUID)
	}
	scfg := storage.SinkConfig{
		Name: rt.SinkType, ChainSlug: rt.NetworkLabel,
		CheckpointID: cid, DLQTopic: rt.Topics.DLQ,
		ChainUID: chainUID,
		Logger:   log,
		// Uptime Kuma push monitor heartbeat (fire-and-forget after flush).
		KumaPushURL: strings.TrimSpace(os.Getenv("KUMA_PUSH_URL")),
	}
	if store != nil && store.Path() != "" {
		// Isolate spool directories per checkpoint file so a backfill
		// (checkpoint-backfill.json) never clears realtime spool data.
		base := strings.TrimSuffix(filepath.Base(store.Path()), filepath.Ext(store.Path()))
		scfg.SpoolDir = filepath.Join(filepath.Dir(store.Path()), "spool-"+base)
	}
	flush := rt.Flush
	if flush.IntervalSeconds <= 0 && cfg != nil {
		flush = cfg.EffectiveFlush(rt.SinkType)
	}
	flushSet := true
	if flush.FlushOnShutdown != nil {
		flushSet = *flush.FlushOnShutdown
	}
	scfg.FlushInterval = time.Duration(flush.IntervalSeconds * float64(time.Second))
	scfg.TargetFileBytes = int64(flush.TargetFileSizeMB * 1024 * 1024)
	scfg.MaxFileBytes = int64(flush.MaxFileSizeMB * 1024 * 1024)
	scfg.MaxBufferRecords = flush.MaxBufferRecords
	scfg.MaxTotalRows = flush.MaxBufferRecords
	scfg.MaxBufferBytes = int64(flush.MaxBufferBytesMB * 1024 * 1024)
	scfg.FlushMaxRows = flush.MaxRows
	scfg.FlushMaxBlock = flush.MaxBlocks
	scfg.FlushOnShutdown = flushSet
	scfg.FlushOnShutdownSet = true
	if rt.SinkType == "parquet_s3" {
		c := cfg.S3
		endpoint := firstEnv("S3_ENDPOINT", c.Endpoint)
		bucket := firstEnv("S3_BUCKET", c.Bucket)
		region := firstEnv("S3_REGION", c.Region)
		accessKey := os.Getenv(c.AccessKeyEnv)
		secretKey := os.Getenv(c.SecretKeyEnv)
		if bucket == "" {
			return nil, fmt.Errorf("parquet_s3: bucket is empty")
		}
		up, err := storage.NewS3Uploader(ctx, endpoint, bucket, region, accessKey, secretKey, c.UseSSL)
		if err != nil {
			return nil, err
		}
		if store != nil && store.Path() != "" {
			up.SetStagingDir(filepath.Join(filepath.Dir(store.Path()), "staging"))
		}
		scfg.Uploader = up
		scfg.Prefix = c.Prefix
		scfg.Checkpoint = store
		if pfx := strings.Trim(c.Prefix, "/"); pfx != "" {
			scfg.CheckpointKey = pfx + "/_checkpoint/checkpoint.json"
		} else {
			scfg.CheckpointKey = "_checkpoint/checkpoint.json"
		}
	} else {
		c := cfg.Databricks
		if rt.Databricks != nil {
			c = *rt.Databricks
		}
		host := firstEnv(c.HostEnv, c.Host)
		token := os.Getenv(c.TokenEnv)
		if host == "" || token == "" {
			return nil, fmt.Errorf("databricks sink needs %s and %s in the environment", c.HostEnv, c.TokenEnv)
		}
		// Normalize scheme: DATABRICKS_HOST is often set as a bare hostname
		// (dbc-xxx.cloud.databricks.com); without https:// the HTTP client
		// fails with "unsupported protocol scheme".
		if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
			host = "https://" + host
		}
		up := storage.NewDatabricksUploader(host, token, c.Catalog, c.Schema, c.Volume, c.Prefix)
		if store != nil && store.Path() != "" {
			up.SetStagingDir(filepath.Join(filepath.Dir(store.Path()), "staging"))
		}
		scfg.Uploader = up
		// The uploader's baseDir already contains databricks.prefix; keep the
		// object key relative so the prefix is not applied twice.
		scfg.Prefix = ""
		scfg.OmitChainPartition = c.IncludeChainPartition != nil && !*c.IncludeChainPartition
		scfg.Checkpoint = store
		scfg.CheckpointKey = "_checkpoint/checkpoint.json"
	}
	s := storage.NewSink(scfg)
	topicToEntity := map[string]string{}
	for e, t := range rt.Topics.Main {
		topicToEntity[t] = e
	}
	topicToEntity[rt.Topics.DLQ] = "_dlq"
	s.SetTopics(topicToEntity)
	// Checkpoint/state rows are acked without storing (file drives resume).
	s.SetSystemTopics(rt.Topics.Checkpoint, rt.Topics.WatermarkState)
	return s, nil
}

func firstEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
