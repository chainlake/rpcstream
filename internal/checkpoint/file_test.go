package checkpoint_test

import (
	"path/filepath"
	"testing"

	"github.com/chainlake/rpcstream/internal/checkpoint"
)

func testID() checkpoint.Identity {
	return checkpoint.Identity{
		Pipeline: "bsc_mainnet_realtime_chainhead", ChainUID: "evm:56",
		ChainType: "evm", Network: "mainnet", Mode: "realtime",
		PrimaryUnit: "block", Entities: []string{"block", "transaction"},
	}
}

func TestSaveLoadRoundtrip(t *testing.T) {
	store := checkpoint.NewFileStore(filepath.Join(t.TempDir(), "sub", "checkpoint.json"))
	if rec, err := store.Load(testID()); err != nil || rec != nil {
		t.Fatalf("missing file must load nil, got %v/%v", rec, err)
	}
	if err := store.Save(&checkpoint.Record{Cursor: 42, Status: "running", UpdatedAtMs: 1, Identity: testID()}); err != nil {
		t.Fatal(err)
	}
	rec, err := store.Load(testID())
	if err != nil || rec == nil || rec.Cursor != 42 {
		t.Fatalf("roundtrip failed: %v/%v", rec, err)
	}
}

func TestIdentityMismatchResumesScratch(t *testing.T) {
	dir := t.TempDir()
	store := checkpoint.NewFileStore(filepath.Join(dir, "checkpoint.json"))
	if err := store.Save(&checkpoint.Record{Cursor: 99, Identity: testID()}); err != nil {
		t.Fatal(err)
	}
	other := testID()
	other.ChainUID = "evm:1" // switched chain, same path
	if rec, _ := store.Load(other); rec != nil {
		t.Fatalf("identity mismatch must resume from scratch, got %v", rec.Cursor)
	}
}

func TestKeyStability(t *testing.T) {
	if got := checkpoint.Key(testID()); got != "pipeline=bsc_mainnet_realtime_chainhead|entities=block,transaction" {
		t.Fatalf("bad key %q", got)
	}
	if got := checkpoint.CursorStateKey(testID(), 7); got != checkpoint.Key(testID())+"|cursor=7" {
		t.Fatalf("bad state key %q", got)
	}
}
