package tester

import (
	"context"
	"testing"
	"time"

	"github.com/lovoo/goka"
	"github.com/lovoo/goka/codec"
	"github.com/stretchr/testify/require"
)

type failingT struct {
	failed bool
}

func (ft *failingT) Errorf(format string, args ...any) {
	ft.failed = true
}

func (ft *failingT) Fatalf(format string, args ...any) {
	ft.failed = true
}

func (ft *failingT) Fatal(a ...any) {
	ft.failed = true
}

func TestTesterInvalidGroup(t *testing.T) {
	var ft failingT
	gkt := New(&ft)

	goka.NewProcessor(nil,
		goka.DefineGroup("", goka.Input("input", new(codec.Int64), func(ctx goka.Context, msg any) {
			// nothing called
		})),
		goka.WithTester(gkt))

	// make sure that an invalid group graph fails the test
	require.True(t, ft.failed)
}

func TestTesterConsume(t *testing.T) {
	var ft failingT
	gkt := New(&ft)

	var (
		value     string
		key       string
		timestamp time.Time
	)
	proc, err := goka.NewProcessor(nil,
		goka.DefineGroup("test", goka.Input("input", new(codec.String), func(ctx goka.Context, msg any) {
			value = msg.(string)
			key = ctx.Key()
			timestamp = ctx.Timestamp()
		})),
		goka.WithTester(gkt))

	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		require.NoError(t, proc.Run(ctx))
	}()

	// consume with default time (now)
	gkt.Consume("input", "some-key", "value")
	require.EqualValues(t, "some-key", key)
	require.EqualValues(t, "value", value)
	// the test should not take longer than 1 second
	require.True(t, timestamp.IsZero())

	// consume with timestamp option
	gkt.Consume("input", "anotherkey", "value", WithTime(time.Unix(123, 0)))
	require.EqualValues(t, "anotherkey", key)
	require.EqualValues(t, "value", value)
	// the test should not take longer than 1 second
	require.EqualValues(t, 123, timestamp.Unix())

	// stop the processor and wait for it to finish
	cancel()
	<-done
}

func TestTesterConsumeWhileStopping(t *testing.T) {
	gkt := New(t)

	proc, err := goka.NewProcessor(nil,
		goka.DefineGroup("test", goka.Input("input", new(codec.String), func(ctx goka.Context, msg any) {
			time.Sleep(50 * time.Millisecond)
		})),
		goka.WithTester(gkt))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- proc.Run(ctx)
	}()
	proc.WaitForReady()

	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		gkt.Consume("input", "key", "value")
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()
	<-consumed
	require.NoError(t, <-done)
}

func TestSessionCatchupAfterClose(t *testing.T) {
	gkt := New(t)
	gkt.pushMessage("input", "key", []byte("value"), time.Time{}, nil)

	for range 50 {
		session := newCgSession(context.Background(), 0, newConsumerGroup(t, gkt), []string{"input"})
		session.cancel()
		session.claims["input"].close()

		require.NotPanics(t, func() { session.catchupAndWait() })
	}
}
