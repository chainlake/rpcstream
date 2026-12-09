package main

import (
	"context"
	"fmt"
	"os"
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
	scfg := storage.SinkConfig{
		Name: rt.SinkType, ChainSlug: rt.NetworkLabel,
		CheckpointID: cid, DLQTopic: rt.Topics.DLQ,
		Logger: log,
		// Uptime Kuma push monitor heartbeat (fire-and-forget after flush).
		KumaPushURL: strings.TrimSpace(os.Getenv("KUMA_PUSH_URL")),
	}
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
		scfg.Uploader = up
		scfg.Prefix = c.Prefix
		scfg.FlushMaxRows = c.FlushMaxRows
		scfg.FlushMaxBlock = int64(c.FlushMaxBlocks)
		scfg.FlushInterval = time.Duration(c.FlushIntervalSec * float64(time.Second))
		scfg.Checkpoint = store
		scfg.CheckpointKey = strings.Trim(c.Prefix, "/") + "/_checkpoint/checkpoint.json"
	} else {
		c := cfg.Databricks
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
		scfg.Uploader = up
		scfg.Prefix = c.Prefix
		scfg.FlushMaxRows = c.FlushMaxRows
		scfg.FlushMaxBlock = int64(c.FlushMaxBlocks)
		scfg.FlushInterval = time.Duration(c.FlushIntervalSec * float64(time.Second))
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
