package sink_test

import (
	"context"
	"testing"

	"github.com/chainlake/rpcstream/internal/sink"
)

func TestBlackholeCounts(t *testing.T) {
	bh := sink.NewBlackhole()
	ctx := context.Background()

	// send topic-a 2 rows
	f, err := bh.Send(ctx, "topic-a", []map[string]any{{"id": "1"}, {"id": "2"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Wait(ctx); err != nil {
		t.Fatalf("wait should succeed: %v", err)
	}
	// simulate send_transaction: two topics
	_, _ = bh.SendTx([][2]any{
		{"topic-a", []map[string]any{{"id": "3"}}},
		{"topic-b", []map[string]any{{"id": "4"}, {"id": "5"}}},
	})

	if bh.Messages != 5 {
		t.Fatalf("Messages = %d, want 5", bh.Messages)
	}
	if bh.Batches != 1 {
		t.Fatalf("Batches = %d, want 1", bh.Batches)
	}
	if bh.TransactionCount != 1 {
		t.Fatalf("TransactionCount = %d, want 1", bh.TransactionCount)
	}
	if bh.TopicCount["topic-a"] != 3 {
		t.Fatalf("topic-a = %d, want 3", bh.TopicCount["topic-a"])
	}
	if bh.TopicCount["topic-b"] != 2 {
		t.Fatalf("topic-b = %d, want 2", bh.TopicCount["topic-b"])
	}
}

func TestBlackholeConcurrentSafe(t *testing.T) {
	bh := sink.NewBlackhole()
	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			_, _ = bh.Send(ctx, "t", []map[string]any{{"id": "x"}})
		}
		close(done)
	}()
	for i := 0; i < 100; i++ {
		_, _ = bh.Send(ctx, "t", []map[string]any{{"id": "y"}})
	}
	<-done
	if bh.Messages != 200 {
		t.Fatalf("Messages = %d want 200", bh.Messages)
	}
}
