package pepper

import (
	"context"

	"github.com/agberohq/pepper/internal/bus"
	"github.com/agberohq/pepper/internal/metrics"
)

// countingBus adds transport metrics to a bus.Bus, so each backend stays free of
// a metrics dependency and every transport reports the same way.
type countingBus struct {
	inner   bus.Bus
	metrics metrics.Sink
}

func newCountingBus(inner bus.Bus, sink metrics.Sink) bus.Bus {
	if inner == nil || sink == nil {
		return inner
	}
	return &countingBus{inner: inner, metrics: sink}
}

func (b *countingBus) sent(n int, op string) {
	b.metrics.Counter(metrics.MetricTransportBytesSent, int64(n), map[string]string{"op": op})
}

// dropped counts a message the transport refused to accept.
func (b *countingBus) dropped(op string) {
	b.metrics.Counter(metrics.MetricTransportDropped, 1, map[string]string{"op": op})
}

func (b *countingBus) Publish(topic string, data []byte) error {
	err := b.inner.Publish(topic, data)
	if err != nil {
		b.dropped("publish")
		return err
	}
	b.sent(len(data), "publish")
	return nil
}

func (b *countingBus) PushOne(ctx context.Context, topic string, data []byte) error {
	err := b.inner.PushOne(ctx, topic, data)
	if err != nil {
		b.dropped("push")
		return err
	}
	b.sent(len(data), "push")
	return nil
}

func (b *countingBus) Subscribe(ctx context.Context, topic string) (<-chan bus.Message, error) {
	ch, err := b.inner.Subscribe(ctx, topic)
	if err != nil {
		return nil, err
	}
	return b.recv(ch), nil
}

func (b *countingBus) SubscribePrefix(ctx context.Context, prefix string) (<-chan bus.Message, error) {
	ch, err := b.inner.SubscribePrefix(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return b.recv(ch), nil
}

// recv forwards messages, counting bytes on the way through. The forward blocks,
// so it never drops: this wrapper is observability, not flow control. The
// goroutine ends when the source channel closes, which the backends do on Close
// or context cancellation.
func (b *countingBus) recv(src <-chan bus.Message) <-chan bus.Message {
	out := make(chan bus.Message)
	go func() {
		defer close(out)
		for m := range src {
			b.metrics.Counter(metrics.MetricTransportBytesRecv, int64(len(m.Data)), nil)
			out <- m
		}
	}()
	return out
}

func (b *countingBus) Addr() string { return b.inner.Addr() }
func (b *countingBus) Close() error { return b.inner.Close() }
