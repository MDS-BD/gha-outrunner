package outrunner

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"testing"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/google/uuid"
)

type redeliveryMessageClient struct {
	message    *scaleset.RunnerScaleSetMessage
	acquireErr error
	events     []string
	deleted    []int
	cancel     context.CancelFunc
}

func (c *redeliveryMessageClient) Session() scaleset.RunnerScaleSetSession {
	return scaleset.RunnerScaleSetSession{SessionID: uuid.New(), Statistics: &scaleset.RunnerScaleSetStatistic{}}
}

func (c *redeliveryMessageClient) GetMessage(context.Context, int, int) (*scaleset.RunnerScaleSetMessage, error) {
	return c.message, nil
}

func (c *redeliveryMessageClient) AcquireJobs(_ context.Context, ids []int64) ([]int64, error) {
	c.events = append(c.events, "acquire")
	return ids, c.acquireErr
}

func (c *redeliveryMessageClient) DeleteMessage(_ context.Context, id int) error {
	c.events = append(c.events, "ack")
	c.deleted = append(c.deleted, id)
	if c.cancel != nil {
		c.cancel()
	}
	return nil
}

func TestListenerRedeliversFailedAcquisitionBeforeAcknowledging(t *testing.T) {
	failure := errors.New("acquisition failed")
	client := &redeliveryMessageClient{
		message: &scaleset.RunnerScaleSetMessage{
			MessageID:            0,
			Statistics:           &scaleset.RunnerScaleSetStatistic{},
			JobAvailableMessages: []*scaleset.JobAvailable{{JobMessageBase: scaleset.JobMessageBase{RunnerRequestID: 12}}},
		},
		acquireErr: failure,
	}
	scaler := newTestScaler(newMockClient(), newMockProvisioner())
	scaler.acquirer = client
	defer scaler.Shutdown(context.Background())
	l, err := listener.New(client, listener.Config{ScaleSetID: 1, MaxRunners: 1, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Run(context.Background(), scaler); !errors.Is(err, failure) {
		t.Fatalf("failed acquisition returned %v, want %v", err, failure)
	}
	if len(client.deleted) != 0 {
		t.Fatalf("failed acquisition acknowledged messages %v", client.deleted)
	}

	client.acquireErr = nil
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client.cancel = cancel
	if err := l.Run(ctx, scaler); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("successful redelivery: %v", err)
	}
	if !reflect.DeepEqual(client.deleted, []int{0}) {
		t.Fatalf("acknowledged messages = %v, want [0]", client.deleted)
	}
	if !reflect.DeepEqual(client.events, []string{"acquire", "acquire", "ack"}) {
		t.Fatalf("processing order = %v, want failed acquire, successful acquire, ack", client.events)
	}
}
