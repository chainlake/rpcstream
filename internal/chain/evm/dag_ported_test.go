package evm_test

import (
	"reflect"
	"testing"

	"github.com/chainlake/rpcstream/internal/chain/evm"
)

func TestTokenTransferIsSinkOnly(t *testing.T) {
	if got := evm.ResolveSinkEntities([]string{"token_transfer"}); !reflect.DeepEqual(got, []string{"token_transfer"}) {
		t.Fatalf("sink token_transfer = %v, want [token_transfer]", got)
	}
	if got := evm.ResolveInternalEntities([]string{"token_transfer"}); !reflect.DeepEqual(got, []string{"block", "receipt", "log"}) {
		t.Fatalf("internal token_transfer = %v, want [block receipt log]", got)
	}
}

func TestTransactionInternalEntitiesIncludeBlock(t *testing.T) {
	if got := evm.ResolveInternalEntities([]string{"transaction"}); !reflect.DeepEqual(got, []string{"block", "transaction", "receipt"}) {
		t.Fatalf("internal transaction = %v, want [block transaction receipt]", got)
	}
}

func TestLogInternalIncludesBlockAndReceipt(t *testing.T) {
	got := evm.ResolveInternalEntities([]string{"log"})
	want := []string{"block", "receipt", "log"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("log internal = %v, want %v", got, want)
	}
}

func TestTraceInternalIncludesBlock(t *testing.T) {
	got := evm.ResolveInternalEntities([]string{"trace"})
	want := []string{"block", "trace"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("trace internal = %v, want %v", got, want)
	}
}

func TestBlockInternalIsSelf(t *testing.T) {
	got := evm.ResolveInternalEntities([]string{"block"})
	if !reflect.DeepEqual(got, []string{"block"}) {
		t.Fatalf("block internal = %v", got)
	}
}

func TestRawEnvelopeEntities(t *testing.T) {
	if got := evm.ResolveInternalEntities([]string{"raw_envelope"}); !reflect.DeepEqual(got, []string{"raw_envelope"}) {
		t.Fatalf("raw_envelope internal = %v", got)
	}
	if got := evm.ResolveSinkEntities([]string{"raw_envelope"}); !reflect.DeepEqual(got, []string{"raw_envelope"}) {
		t.Fatalf("raw_envelope sink = %v", got)
	}
}

func TestSinkOrderPreserved(t *testing.T) {
	got := evm.ResolveSinkEntities([]string{"trace", "block", "log"})
	// SINK_ENTITY_ORDER is block, transaction, log, token_transfer, trace, raw_envelope
	want := []string{"block", "log", "trace"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sink order = %v, want %v", got, want)
	}
}

func TestInternalDedupAndCaseInsensitive(t *testing.T) {
	got := evm.ResolveInternalEntities([]string{"Transaction", " transaction ", "LOG"})
	// transaction => block,transaction,receipt ; log => block,receipt,log
	want := []string{"block", "transaction", "receipt", "log"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("dedup case insensitive = %v, want %v", got, want)
	}
}

func TestTopicKindForEntity(t *testing.T) {
	cases := []struct {
		entity string
		kind   string
	}{
		{"token_transfer", ""},
		{"raw_envelope", ""},
		{"transaction", "enriched"},
		{"block", "raw"},
		{"log", "raw"},
		{"trace", "raw"},
	}
	for _, c := range cases {
		if got := evm.TopicKindForEntity(c.entity); got != c.kind {
			t.Fatalf("kind %s = %q, want %q", c.entity, got, c.kind)
		}
	}
}

func TestCombinedTokenTransferAndTrace(t *testing.T) {
	got := evm.ResolveInternalEntities([]string{"token_transfer", "trace"})
	// token_transfer -> log -> block, receipt, log ; trace -> block,trace
	want := []string{"block", "receipt", "log", "trace"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("combined = %v, want %v", got, want)
	}
}
