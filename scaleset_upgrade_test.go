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

type scaleTestAcquirer struct {
	requested []int64
	acquired  []int64
	err       error
	calls     int
}

func (a *scaleTestAcquirer) AcquireJobs(_ context.Context, ids []int64) ([]int64, error) {
	a.calls++
	a.requested = append(a.requested[:0], ids...)
	return a.acquired, a.err
}

func TestScaleCachesStatisticsAndRetriesAvailableJobs(t *testing.T) {
	client := newMockClient()
	provisioner := newMockProvisioner()
	scaler := newTestScaler(client, provisioner)
	acquirer := &scaleTestAcquirer{err: errors.New("acquisition failed")}
	scaler.acquirer = acquirer
	defer scaler.Shutdown(context.Background())

	message := &scaleset.RunnerScaleSetMessage{
		Statistics: &scaleset.RunnerScaleSetStatistic{TotalAssignedJobs: 1},
		JobAvailableMessages: []*scaleset.JobAvailable{
			{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 12}},
			{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 34}},
		},
	}
	if err := scaler.Scale(context.Background(), message); !errors.Is(err, acquirer.err) {
		t.Fatalf("Scale acquisition error = %v, want %v", err, acquirer.err)
	}
	if scaler.desired != 0 {
		t.Fatalf("desired runners after failed acquisition = %d, want 0", scaler.desired)
	}
	if !reflect.DeepEqual(acquirer.requested, []int64{12, 34}) {
		t.Fatalf("acquired request IDs = %v, want [12 34]", acquirer.requested)
	}

	acquirer.err = nil
	acquirer.acquired = []int64{12, 34}
	if err := scaler.Scale(context.Background(), message); err != nil {
		t.Fatalf("Scale redelivery: %v", err)
	}
	if acquirer.calls != 2 {
		t.Fatalf("acquire calls = %d, want 2 for message redelivery", acquirer.calls)
	}
	if scaler.desired != 1 {
		t.Fatalf("desired runners after successful redelivery = %d, want 1", scaler.desired)
	}
	if err := scaler.Scale(context.Background(), nil); err != nil {
		t.Fatalf("Scale nil poll: %v", err)
	}
	if scaler.desired != 1 {
		t.Fatalf("desired runners after nil poll = %d, want cached 1", scaler.desired)
	}
	if err := scaler.Scale(context.Background(), &scaleset.RunnerScaleSetMessage{MessageID: 1}); err != nil {
		t.Fatalf("Scale message without statistics: %v", err)
	}
	if scaler.desired != 1 {
		t.Fatalf("desired runners without statistics = %d, want cached 1", scaler.desired)
	}
}

func TestScaleCancelledContextDoesNotProcessOrAcknowledge(t *testing.T) {
	client := newMockClient()
	scaler := newTestScaler(client, newMockProvisioner())
	defer scaler.Shutdown(context.Background())
	acquirer := &scaleTestAcquirer{acquired: []int64{12}}
	scaler.acquirer = acquirer

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := scaler.Scale(ctx, &scaleset.RunnerScaleSetMessage{
		JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 12}}},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Scale error = %v, want context.Canceled", err)
	}
	if acquirer.calls != 0 {
		t.Fatalf("acquire calls = %d, want 0 for canceled context", acquirer.calls)
	}
}
