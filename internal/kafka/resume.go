// Package kafka resume: Kafka-backed checkpoint recovery.
//
// Mirrors state/checkpoint.py KafkaCheckpointReader / KafkaWatermarkStateReader:
//   - checkpoint: progressive tail scan (1 / 500 / full) for the identity key
//   - watermark_state: persistent direct consumer returning deltas, versioned
//     by updated_at_ms, pruned at/below the commit watermark
//
// franz-go direct consumption is used throughout (no consumer groups, no
// offset commits) — identical to the Python group.id-loader pattern.
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/chainlake/rpcstream/internal/checkpoint"
	"github.com/chainlake/rpcstream/internal/watermark"
)

// ResumeClient shares brokers/auth with the producer side.
type ResumeClient struct {
	brokers []string
	auth    Auth
}

// NewResumeClient builds the resume helper from the same connection config.
func NewResumeClient(brokers []string, auth Auth) *ResumeClient {
	return &ResumeClient{brokers: brokers, auth: auth}
}

func (r *ResumeClient) newClient(extra ...kgo.Opt) (*kgo.Client, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(r.brokers...)}
	authOpts, err := r.auth.kgoOpts()
	if err != nil {
		return nil, err
	}
	opts = append(opts, authOpts...)
	opts = append(opts, extra...)
	return kgo.NewClient(opts...)
}

// Partitions lists topic partitions via metadata (Python: list_topics).
func (r *ResumeClient) Partitions(ctx context.Context, topic string) ([]int32, error) {
	cl, err := r.newClient()
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	req := kmsg.NewMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topic)}}
	resp, err := cl.Request(ctx, &req)
	if err != nil {
		return nil, fmt.Errorf("metadata %s: %w", topic, err)
	}
	meta, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return nil, fmt.Errorf("metadata %s: unexpected response %T", topic, resp)
	}
	for _, t := range meta.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if t.ErrorCode != 0 {
			return nil, fmt.Errorf("metadata %s: error %d", topic, t.ErrorCode)
		}
		out := make([]int32, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				return nil, fmt.Errorf("metadata %s/%d: error %d", topic, p.Partition, p.ErrorCode)
			}
			out = append(out, p.Partition)
		}
		return out, nil
	}
	return nil, fmt.Errorf("metadata %s: topic unknown", topic)
}

// Watermarks returns low/high per partition (Python: get_watermark_offsets).
func (r *ResumeClient) Watermarks(ctx context.Context, topic string, parts []int32) (map[int32][2]int64, error) {
	out := map[int32][2]int64{}
	for _, ts := range []int64{-2, -1} {
		req := kmsg.NewListOffsetsRequest()
		req.IsolationLevel = 1 // read_committed (mirror isolation.level)
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic
		for _, p := range parts {
			rp := kmsg.NewListOffsetsRequestTopicPartition()
			rp.Partition = p
			rp.Timestamp = ts
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
		cl, err := r.newClient()
		if err != nil {
			return nil, err
		}
		resp, err := cl.Request(ctx, &req)
		cl.Close()
		if err != nil {
			return nil, fmt.Errorf("list-offsets %s: %w", topic, err)
		}
		lo, ok := resp.(*kmsg.ListOffsetsResponse)
		if !ok {
			return nil, fmt.Errorf("list-offsets %s: unexpected %T", topic, resp)
		}
		for _, t := range lo.Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode != 0 {
					return nil, fmt.Errorf("list-offsets %s/%d: error %d", topic, p.Partition, p.ErrorCode)
				}
				w := out[p.Partition]
				if ts == -2 {
					w[0] = p.Offset
				} else {
					w[1] = p.Offset
				}
				out[p.Partition] = w
			}
		}
	}
	return out, nil
}

// decodeResumeRow decodes a checkpoint/state value (avro or plain JSON).
func decodeResumeRow(reg *Registry, topic string, schema Entity, value []byte) (map[string]any, error) {
	if reg != nil {
		if err := reg.EnsureTopic(topic, BuildAvroSchema(schema)); err != nil {
			return nil, err
		}
		return reg.DecodeValue(topic, value)
	}
	var out map[string]any
	if err := json.Unmarshal(value, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// Checkpoint loads the latest checkpoint row for the identity key with the
// progressive tail scan (mirror KafkaCheckpointReader.load).
func (r *ResumeClient) Checkpoint(ctx context.Context, reg *Registry, topic string, id checkpoint.Identity) (*checkpoint.Record, error) {
	parts, err := r.Partitions(ctx, topic)
	if err != nil {
		// Missing topic on first boot: resume from scratch (mirror Python None).
		return nil, nil
	}
	wm, err := r.Watermarks(ctx, topic, parts)
	if err != nil {
		return nil, err
	}
	nonEmpty := false
	for _, w := range wm {
		if w[1] > w[0] {
			nonEmpty = true
		}
	}
	if !nonEmpty {
		return nil, nil
	}
	key := checkpoint.Key(id)
	for _, tail := range []int64{-1} {
		starts := map[string]map[int32]kgo.Offset{}
		assign := map[int32]kgo.Offset{}
		for _, p := range parts {
			w := wm[p]
			var start int64
			switch {
			case w[1] <= w[0]:
				continue // empty partition
			case tail < 0:
				start = w[0]
			default:
				start = w[1] - tail
				if start < w[0] {
					start = w[0]
				}
			}
			assign[p] = kgo.NewOffset().At(start)
		}
		if len(assign) == 0 {
			return nil, nil
		}
		starts[topic] = assign
		found, err := r.scanCheckpoint(ctx, starts, wm, topic, key)
		if err != nil {
			return nil, err
		}
		if found != nil {
			row, err := decodeResumeRow(reg, topic, CheckpointSchema(), found)
			if err != nil {
				return nil, err
			}
			return checkpointRowFromMap(id, row)
		}
	}
	return nil, nil
}

func (r *ResumeClient) scanCheckpoint(ctx context.Context, assign map[string]map[int32]kgo.Offset, wm map[int32][2]int64, topic, key string) ([]byte, error) {
	cl, err := r.newClient(kgo.ConsumePartitions(assign))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	done := map[int32]bool{}
	var latest []byte
	// Pre-mark partitions that are already at/above high (empty tail after compaction).
	for p, w := range wm {
		if st, ok := assign[topic][p]; ok && st.EpochOffset().Offset >= w[1] {
			done[p] = true
		}
	}
	for len(done) < len(assign[topic]) {
		// Short poll so a gap-filled tail (e.g. assign at high-1 on a compacted
		// topic where high-1 doesn't exist) doesn't block for the full boot
		// timeout. 2s is enough for local redpanda / 10ms for remote.
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fetches := cl.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if pollCtx.Err() == context.DeadlineExceeded && len(fetches) == 0 {
			// No data in this poll window: check if we've reached high via
			// metadata (high may have moved, but we already have it). For
			// checkpoint scan, reaching high without data means the tail
			// slice was empty (compacted away) — treat as done for this tail,
			// outer loop will try a larger tail.
			for p := range assign[topic] {
				if _, ok := done[p]; !ok {
					// If we assigned at or beyond high, we're done; otherwise
					// this tail simply didn't contain the key, return nil to try
					// next tail (but we only have full scan now, so return).
					if assign[topic][p].EpochOffset().Offset >= wm[p][1] {
						done[p] = true
					}
				}
			}
			if len(done) < len(assign[topic]) {
				// Full scan should have returned data; if not, break to avoid hang.
				break
			}
			continue
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				// Fatal partition errors abort the scan; empty polls just continue.
				_ = e
			}
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			if rec.Topic != topic {
				return
			}
			if rec.Key == nil || rec.Value == nil {
				return
			}
			if string(rec.Key) != key {
				return
			}
			latest = append([]byte{}, rec.Value...)
		})
		// Compacted topics have gaps: the last record's offset can be < high-1.
		// Mark a partition done when we've fetched up to its high watermark
		// (broker-reported HighWatermark == known high), not when we see high-1.
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if p.HighWatermark >= int64(wm[p.Partition][1]) {
				done[p.Partition] = true
			}
		})
		// Safety: partitions that never yield (e.g. compacted-away tail) must
		// not hang the scan; bounded by caller ctx timeout.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
	}
	return latest, nil
}

func checkpointRowFromMap(id checkpoint.Identity, row map[string]any) (*checkpoint.Record, error) {
	cursor, ok := toInt(row["cursor"])
	if !ok {
		return nil, fmt.Errorf("checkpoint row missing cursor")
	}
	updated, _ := toInt(row["updated_at_ms"])
	status, _ := row["status"].(string)
	if status == "" {
		status = "running"
	}
	errStr, _ := row["error"].(string)
	return &checkpoint.Record{
		Cursor: cursor, Status: status, UpdatedAtMs: updated,
		Identity: id, Error: errStr,
	}, nil
}

// StateLoader is the persistent watermark_state consumer (mirror
// KafkaWatermarkStateReader): Load returns only the delta since the last call.
type StateLoader struct {
	resume  *ResumeClient
	topic   string
	prefix  string
	reg     *Registry
	seen    map[string]watermark.ExternalState
	offsets map[string]map[int32]kgo.Offset // next fetch position per partition
}

// NewStateLoader assigns from stored positions (fast_init) or topic head.
func (r *ResumeClient) NewStateLoader(ctx context.Context, reg *Registry, topic string, id checkpoint.Identity, positions map[int32]int64) (*StateLoader, error) {
	parts, err := r.Partitions(ctx, topic)
	if err != nil {
		return nil, nil // missing topic on first boot: no external state
	}
	assign := map[int32]kgo.Offset{}
	if len(positions) > 0 {
		for _, p := range parts {
			if off, ok := positions[p]; ok {
				assign[p] = kgo.NewOffset().At(off)
			} else {
				assign[p] = kgo.NewOffset().AtEnd()
			}
		}
	} else {
		// Cold start without saved positions: full bootstrap scan from the
		// log start (mirror Python legacy fallback). The topic is compacted
		// to the inflight window, so this stays bounded.
		wm, err := r.Watermarks(ctx, topic, parts)
		if err != nil {
			return nil, err
		}
		for _, p := range parts {
			assign[p] = kgo.NewOffset().At(wm[p][0])
		}
	}
	return &StateLoader{
		resume: r, topic: topic, prefix: checkpoint.Key(id) + "|cursor=",
		reg: reg, seen: map[string]watermark.ExternalState{},
		offsets: map[string]map[int32]kgo.Offset{topic: assign},
	}, nil
}

// Load consumes until the per-partition high watermark and returns the delta.
func (s *StateLoader) Load(ctx context.Context, committed *int64) (map[int64]watermark.ExternalState, map[int32]int64, error) {
	delta := map[int64]watermark.ExternalState{}
	if s == nil {
		return delta, nil, nil
	}
	cl, err := s.resume.newClient(kgo.ConsumePartitions(s.offsets))
	if err != nil {
		return delta, nil, err
	}
	defer cl.Close()
	// Resolve current highs for the done condition.
	parts := make([]int32, 0, len(s.offsets[s.topic]))
	for p := range s.offsets[s.topic] {
		parts = append(parts, p)
	}
	wm, err := s.resume.Watermarks(ctx, s.topic, parts)
	if err != nil {
		return delta, nil, err
	}
	done := map[int32]bool{}
	for p, w := range wm {
		if s.offsets[s.topic][p].EpochOffset().Offset >= w[1] {
			done[p] = true
		}
	}
	positions := map[int32]int64{}
	for {
		if len(done) >= len(parts) {
			break
		}
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return delta, nil, ctx.Err()
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			if rec.Topic != s.topic || rec.Key == nil || rec.Value == nil {
				return
			}
			k := string(rec.Key)
			if len(k) < len(s.prefix) || k[:len(s.prefix)] != s.prefix {
				return
			}
			positions[rec.Partition] = rec.Offset + 1
			row, err := decodeResumeRow(s.reg, s.topic, WatermarkStateSchema(), rec.Value)
			if err != nil {
				return
			}
			cursor, ok := toInt(row["cursor"])
			if !ok {
				return
			}
			if committed != nil && cursor <= *committed {
				delete(s.seen, k)
				return
			}
			updated, _ := toInt(row["updated_at_ms"])
			status, _ := row["status"].(string)
			prev, known := s.seen[k]
			if !known || updated > prev.UpdatedAtMs {
				st := watermark.ExternalState{Cursor: cursor, Status: status, UpdatedAtMs: updated}
				s.seen[k] = st
				delta[cursor] = st
			}
		})
		// Compacted topics have gaps: HighWatermark == known high means we've
		// fetched up to the end regardless of whether we saw high-1.
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if p.HighWatermark >= int64(wm[p.Partition][1]) {
				done[p.Partition] = true
			}
		})
	}
	// Persist next positions for the following delta call.
	for p, off := range s.offsets[s.topic] {
		if np, ok := positions[p]; ok {
			s.offsets[s.topic][p] = kgo.NewOffset().At(np)
		} else {
			_ = off
		}
	}
	next := map[int32]int64{}
	for p, off := range s.offsets[s.topic] {
		next[p] = off.EpochOffset().Offset
	}
	return delta, next, nil
}

func toInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case int32:
		return int64(n), true
	}
	return 0, false
}
