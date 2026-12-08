package runner

import (
	"context"
	"time"

	"github.com/chainlake/rpcstream/internal/engine"
	"github.com/chainlake/rpcstream/internal/watermark"
)

// TxRows groups rows for one topic inside an EOS transaction.
type TxRows struct {
	Topic string
	Rows  []map[string]any
}

// Transactor is the EOS sink surface (implemented by the kafka adapter).
type Transactor interface {
	SendTransaction(ctx context.Context, batches []TxRows) (engine.DeliveryFuture, error)
}

// WithTransactor enables the EOS path (mirror eos_enabled engine branch).
// Callers must run a single worker (concurrency=1) for strict serial order.
func (r *Runner) WithTransactor(t Transactor, checkpointTopic, stateTopic string) *Runner {
	r.tx = t
	r.txCheckpointTopic = checkpointTopic
	r.txStateTopic = stateTopic
	return r
}

type eosResult struct {
	rows      int
	watermark int64
}

// eosCommit mirrors the EOS branch: business rows + cursor_state + watermark
// in one transaction, then watermark advance on commit.
func (r *Runner) eosCommit(ctx context.Context, cursor int64, bundle map[string][]map[string]any) (eosResult, error) {
	r.wm.MarkEmitted(cursor)
	batches := []TxRows{}
	rows := 0
	for entity, eRows := range bundle {
		topic, ok := r.topics[entity]
		if !ok || len(eRows) == 0 {
			continue
		}
		rowsAny := make([]map[string]any, 0, len(eRows))
		for _, row := range eRows {
			if row != nil {
				rowsAny = append(rowsAny, row)
			}
		}
		rows += len(rowsAny)
		batches = append(batches, TxRows{Topic: topic, Rows: rowsAny})
	}
	var wmValue int64
	if adv := r.wm.PreviewCompleted(cursor); adv != nil {
		wmValue = *adv
		batches = append(batches, TxRows{
			Topic: r.txCheckpointTopic,
			Rows:  []map[string]any{watermarkCheckpointRow(r.wm.Identity(), wmValue)},
		})
	} else {
		wmValue = cursor // not yet contiguous; checkpoint row omitted like Python (None)
	}
	sctx, cancel := context.WithTimeout(ctx, r.cfg.SinkTimeout)
	defer cancel()
	fut, err := r.tx.SendTransaction(sctx, batches)
	if err != nil {
		return eosResult{}, err
	}
	if fut != nil {
		wctx, wcancel := context.WithTimeout(ctx, r.cfg.SinkTimeout)
		defer wcancel()
		if err := fut.Wait(wctx); err != nil {
			return eosResult{}, err
		}
	}
	return eosResult{rows: rows, watermark: wmValue}, nil
}

func watermarkCheckpointRow(id watermark.Identity, cursor int64) map[string]any {
	row := id.CheckpointRow(cursor, "running")
	row["ingest_timestamp"] = time.Now().UnixMilli()
	return row
}
