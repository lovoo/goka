package integrationtest

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lovoo/goka"
	"github.com/lovoo/goka/codec"
	"github.com/lovoo/goka/storage"
	"github.com/lovoo/goka/tester"
	"github.com/stretchr/testify/require"
)

// closeWatch is a storage that records whether it was closed while an
// iterator over it was open or being made. LevelDB's storage
// dereferences nil there rather than failing; the tester's memory
// storage does not, so this one says so instead.
type closeWatch struct {
	storage.Storage

	mu        sync.Mutex
	iterating int  // iterators being made or not yet released
	violated  bool // Close came while iterating > 0

	// hold, when set, is called inside each Iterator call before the
	// iterator is made.
	hold func()
}

func (c *closeWatch) Iterator() (storage.Iterator, error) {
	c.mu.Lock()
	c.iterating++
	c.mu.Unlock()
	if c.hold != nil {
		c.hold()
	}
	it, err := c.Storage.Iterator()
	if err != nil {
		c.release()
		return nil, err
	}
	return &watchedIterator{Iterator: it, release: c.release}, nil
}

func (c *closeWatch) release() {
	c.mu.Lock()
	c.iterating--
	c.mu.Unlock()
}

func (c *closeWatch) Close() error {
	c.mu.Lock()
	if c.iterating > 0 {
		c.violated = true
	}
	c.mu.Unlock()
	return c.Storage.Close()
}

type watchedIterator struct {
	storage.Iterator
	release func()
	once    sync.Once
}

func (w *watchedIterator) Release() {
	w.Iterator.Release()
	w.once.Do(w.release)
}

// TestVisitIteratorOutlivesNoStop pins that a partition's storage is
// never closed while a visit's iterator over it is open or being made.
// The visit's first Iterator call is held while the processor is shut
// down, as a rebalance's revoke would. Stop must wait for the visit, so
// the storage's Close can only follow the iterator's release. Before the
// fix the iterator was made before the visit joined the partition's
// runner group, so nothing held Stop back and Close came at once, inside
// the held call. The hold waits up to two seconds for such a Close: with
// the fix none can come, and without it one comes as soon as Stop runs.
func TestVisitIteratorOutlivesNoStop(t *testing.T) {
	gkt := tester.New(t)

	var (
		mu          sync.Mutex
		stores      []*closeWatch
		entered     = make(chan struct{})
		closing     = make(chan struct{})
		holdOnce    sync.Once
		closingOnce sync.Once
	)
	// The first Iterator call, on any partition, is held.
	hold := func() {
		holdOnce.Do(func() {
			close(entered)
			select {
			case <-closing:
			case <-time.After(2 * time.Second):
			}
		})
	}
	signal := func() { closingOnce.Do(func() { close(closing) }) }
	inner := gkt.StorageBuilder()
	builder := func(topic string, partition int32) (storage.Storage, error) {
		st, err := inner(topic, partition)
		if err != nil {
			return nil, err
		}
		w := &closeWatch{Storage: st, hold: hold}
		mu.Lock()
		stores = append(stores, w)
		mu.Unlock()
		return &closeSignal{closeWatch: w, signal: signal}, nil
	}

	proc, err := goka.NewProcessor(nil,
		goka.DefineGroup("visit-close",
			goka.Input(goka.Stream("input"), new(codec.String), func(ctx goka.Context, msg any) {
				ctx.SetValue(msg)
			}),
			goka.Visitor("visitor", func(ctx goka.Context, meta any) {
				ctx.SetValue(ctx.Value())
			}),
			goka.Persist(new(codec.String)),
		),
		goka.WithTester(gkt),
		goka.WithStorageBuilder(builder),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	procDone := make(chan struct{})
	go func() {
		defer close(procDone)
		_ = proc.Run(ctx)
	}()
	require.NoError(t, proc.WaitForReadyContext(ctx))
	for k := 0; k < 10; k++ {
		gkt.Consume("input", fmt.Sprintf("key-%d", k), "value")
	}

	visitDone := make(chan struct{})
	go func() {
		defer close(visitDone)
		_, _ = proc.VisitAllWithStats(context.Background(), "visitor", nil)
	}()
	<-entered
	cancel()
	<-visitDone
	<-procDone

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, stores)
	for _, w := range stores {
		w.mu.Lock()
		violated := w.violated
		w.mu.Unlock()
		require.False(t, violated, "a storage was closed while a visit's iterator over it was open or being made")
	}
}

// closeSignal calls signal after each Close, so the held Iterator call
// can stop waiting as soon as any storage has been closed.
type closeSignal struct {
	*closeWatch
	signal func()
}

func (c *closeSignal) Close() error {
	err := c.closeWatch.Close()
	c.signal()
	return err
}
