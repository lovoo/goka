package goka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lovoo/goka/storage"
)

// unstartedVisitProcessor is a partition processor with a visitor, as a
// rebalance adds it to the processor: Start has not run. Its table's
// storage cannot be made, so Start fails once it has set up its runners.
func unstartedVisitProcessor() *PartitionProcessor {
	builder := func(topic string, partition int32) (storage.Storage, error) {
		return nil, errors.New("no storage")
	}
	return &PartitionProcessor{
		log:            defaultLogger,
		graph:          DefineGroup("group"),
		visitCallbacks: map[string]ProcessCallback{"visit": func(Context, any) {}},
		visitInput:     make(chan *visit, 1),
		state:          NewSignal(PPStateIdle, PPStateRecovering, PPStateRunning, PPStateStopping, PPStateStopped).SetState(PPStateIdle),
		table:          newPartitionTable("group-table", 0, nil, nil, nil, builder, defaultLogger, NewSimpleBackoff(time.Millisecond, time.Millisecond), time.Millisecond),
	}
}

// TestVisitValuesBeforeStart pins that a visit reaching a partition that a
// rebalance has added, but not started yet, is aborted. It used to
// dereference the runner group that only Start makes.
func TestVisitValuesBeforeStart(t *testing.T) {
	var visited int64
	err := unstartedVisitProcessor().VisitValues(context.Background(), "visit", nil, &visited)
	require.ErrorIs(t, err, ErrVisitAborted)
	require.Zero(t, visited)
}

// TestVisitValuesRacesStart visits a partition while it starts, for the
// race detector: the visit must read the runner group under the lock Start
// sets it under. The visit fails either way, since the table never opens.
func TestVisitValuesRacesStart(t *testing.T) {
	for i := 0; i < 50; i++ {
		pp := unstartedVisitProcessor()
		started := make(chan error)
		go func() { started <- pp.Start(context.Background(), context.Background()) }()
		var visited int64
		require.Error(t, pp.VisitValues(context.Background(), "visit", nil, &visited))
		require.Error(t, <-started)
	}
}
