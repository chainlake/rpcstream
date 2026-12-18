package storage

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// journalObject is one Parquet object in an in-flight micro-batch.
//
// The journal is written before any upload and updated after each object
// commit. On restart it lets the sink distinguish:
//   - nothing committed      -> safe to reprocess from the old checkpoint
//   - some/all objects done  -> promote the staged files and finish the
//     checkpoint without re-uploading data
//   - checkpoint already done-> journal is removed
type journalObject struct {
	Entity    string `json:"entity"`
	TempKey   string `json:"temp_key"`
	FinalKey  string `json:"final_key"`
	Rows      int    `json:"rows"`
	First     int64  `json:"first"`
	Last      int64  `json:"last"`
	SHA256    string `json:"sha256,omitempty"`
	Committed bool   `json:"committed"`
}

type batchJournal struct {
	BatchID      string          `json:"batch_id"`
	TargetCursor int64           `json:"target_cursor"`
	CreatedAtMs  int64           `json:"created_at_ms"`
	Objects      []journalObject `json:"objects"`
}

type batchObject struct {
	journalObject
	body    []byte
	bodyLen int
}

type flushBatch struct {
	journal batchJournal
	objects []batchObject
}

func (b *flushBatch) toJournal() *batchJournal {
	j := &batchJournal{
		BatchID:      b.journal.BatchID,
		TargetCursor: b.journal.TargetCursor,
		CreatedAtMs:  b.journal.CreatedAtMs,
		Objects:      make([]journalObject, len(b.objects)),
	}
	for i := range b.objects {
		j.Objects[i] = b.objects[i].journalObject
	}
	return j
}

// writeJournal persists the journal atomically (tmp + fsync + rename).
func writeJournal(path string, j *batchJournal) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(j, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func loadJournal(path string) (*batchJournal, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var j batchJournal
	if err := json.Unmarshal(data, &j); err != nil {
		return nil, err
	}
	return &j, nil
}

func removeJournal(path string) {
	if path != "" {
		_ = os.Remove(path)
	}
}

// stagingKey places temporary objects under a hidden _staging/<batch>/ tree
// outside the hive partition directories so readers never scan them.
func stagingKey(prefix, batchID, finalKey string) string {
	base := strings.Trim(prefix, "/")
	rel := strings.TrimLeft(finalKey, "/")
	if base != "" {
		if strings.HasPrefix(rel, base+"/") {
			rel = strings.TrimPrefix(rel, base+"/")
		}
		return base + "/_staging/" + batchID + "/" + rel
	}
	return "_staging/" + batchID + "/" + rel
}

var atomicBatchSeq atomic.Int64

func newBatchID() string {
	return time.Now().UTC().Format("20060102T150405.000000000Z") + "-" + strconv.FormatInt(atomicBatchSeq.Add(1), 10)
}
