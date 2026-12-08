// Package checkpoint implements file-backed resume for non-Kafka sinks.
// Mirrors rpcstream/state/file_checkpoint.py.
//
// Resume semantics: the durable resume point is the checkpoint cursor written
// by the storage sink. Per-cursor state rows are NOT persisted — in-run gaps
// stay in WatermarkManager memory and an uncommitted tail is reprocessed on
// restart (at-least-once; downstream bronze dedupes on (block_number, id)).
package checkpoint

import (
	"encoding/json"
	"os"
	"path/filepath"
)

// Identity is the minimal checkpoint identity (mirrors CheckpointIdentity.key).
type Identity struct {
	Pipeline    string
	ChainUID    string
	ChainType   string
	Network     string
	Mode        string
	PrimaryUnit string
	Entities    []string
}

// Record mirrors CheckpointRecord.
type Record struct {
	Cursor      int64
	Status      string
	UpdatedAtMs int64
	Identity    Identity
	Error       string
}

// FileStore persists the checkpoint atomically (write tmp + rename).
type FileStore struct {
	path string
}

// NewFileStore creates the store; parent dirs are created on first save.
func NewFileStore(path string) *FileStore { return &FileStore{path: path} }

func (s *FileStore) Path() string { return s.path }

// Load mirrors FileCheckpointReader.load with the identity-mismatch guard:
// a checkpoint from a different pipeline/key resumes from scratch.
func (s *FileStore) Load(id Identity) (*Record, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var payload struct {
		Cursor      int64    `json:"cursor"`
		Status      string   `json:"status"`
		UpdatedAtMs int64    `json:"updated_at_ms"`
		Pipeline    string   `json:"pipeline"`
		ChainUID    string   `json:"chain_uid"`
		ChainType   string   `json:"chain_type"`
		Network     string   `json:"network"`
		Mode        string   `json:"mode"`
		PrimaryUnit string   `json:"primary_unit"`
		Entities    []string `json:"entities"`
		Error       string   `json:"error"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, nil // corrupt file -> resume from scratch (mirror Python)
	}
	stored := Identity{
		Pipeline: payload.Pipeline, ChainUID: payload.ChainUID,
		ChainType: payload.ChainType, Network: payload.Network,
		Mode: payload.Mode, PrimaryUnit: payload.PrimaryUnit, Entities: payload.Entities,
	}
	if Key(stored) != Key(id) ||
		stored.ChainUID != id.ChainUID ||
		stored.ChainType != id.ChainType ||
		stored.Network != id.Network {
		return nil, nil // identity mismatch -> scratch
	}
	if payload.Status == "" {
		payload.Status = "running"
	}
	return &Record{
		Cursor: payload.Cursor, Status: payload.Status,
		UpdatedAtMs: payload.UpdatedAtMs, Identity: id, Error: payload.Error,
	}, nil
}

// Save writes the checkpoint atomically.
func (s *FileStore) Save(rec *Record) error {
	if dir := filepath.Dir(s.path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	payload := map[string]any{
		"cursor": rec.Cursor, "status": rec.Status, "updated_at_ms": rec.UpdatedAtMs,
		"pipeline": rec.Identity.Pipeline, "chain_uid": rec.Identity.ChainUID,
		"chain_type": rec.Identity.ChainType, "network": rec.Identity.Network,
		"mode": rec.Identity.Mode, "primary_unit": rec.Identity.PrimaryUnit,
		"entities": rec.Identity.Entities, "error": rec.Error,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
