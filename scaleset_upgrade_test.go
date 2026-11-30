package outrunner

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/actions/scaleset"
)

type acquisitionClient struct {
	*blockingMessageClient
	ctx       context.Context
	requested []int64
	acquired  []int64
	err       error
}

func (c *acquisitionClient) AcquireJobs(ctx context.Context, ids []int64) ([]int64, error) {
	c.ctx = ctx
	c.requested = ids
	return c.acquired, c.err
}

func TestGroupedClientAcquiresJobsThroughSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ids := []int64{12, 34}
	failure := errors.New("session acquisition failed")
	for _, err := range []error{nil, failure} {
		inner := &acquisitionClient{acquired: []int64{34}, err: err}
		client := NewGroupMessageClient(inner, nil, "pool")
		got, gotErr := client.AcquireJobs(ctx, ids)
		if inner.ctx != ctx || !reflect.DeepEqual(inner.requested, ids) {
			t.Fatal("acquisition did not preserve session context and request IDs")
		}
		if !reflect.DeepEqual(got, inner.acquired) || !errors.Is(gotErr, err) {
			t.Fatalf("acquisition = %v, %v; want %v, %v", got, gotErr, inner.acquired, err)
		}
	}
}

func TestGroupedAvailableJobRetainsDiscoveryTurn(t *testing.T) {
	group := newReadyGroupedTestScheduler(t, 1,
		groupedTestPool{name: "a", max: 1}, groupedTestPool{name: "b", max: 1})
	holder := group.order[group.pollTurn%len(group.order)]
	offer, poll := group.beginPoll(holder, func(error) {})
	if offer != 1 {
		t.Fatalf("discovery offer = %d, want 1", offer)
	}
	group.finishPoll(holder, poll, &scaleset.RunnerScaleSetMessage{
		JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 12}}},
	}, nil)
	if got := group.order[group.pollTurn%len(group.order)]; got != holder {
		t.Fatalf("available job moved discovery turn to %s, want %s", got, holder)
	}
}
