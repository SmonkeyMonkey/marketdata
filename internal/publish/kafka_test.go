package publish

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kgo"

	"marketdata/internal/config"
	"marketdata/internal/model"
)

// With Kafka unreachable and the buffer full, Publish waits for space; a
// shutdown (ctx canceled) must end that wait instead of hanging.
func TestPublishReturnsOnShutdownWhenBufferIsFull(t *testing.T) {
	k, err := NewKafka(config.Kafka{Brokers: []string{"127.0.0.1:1"}, TopicTrades: "trades"},
		slog.New(slog.NewTextHandler(io.Discard, nil)), kgo.MaxBufferedRecords(1))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = k.Close(ctx)
	}()

	tr := model.Trade{Exchange: "x", Symbol: "BTC-USD", TradeID: "1", Price: decimal.NewFromInt(1), Size: decimal.NewFromInt(1)}
	if err := k.Publish(context.Background(), []model.Event{tr}); err != nil { // fills the buffer
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- k.Publish(ctx, []model.Event{tr}) }()
	time.Sleep(50 * time.Millisecond) // let it block on the full buffer
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Publish = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Publish still blocked after shutdown")
	}
}
