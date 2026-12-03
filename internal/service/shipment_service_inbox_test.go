package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"shipment-service/internal/model"
)

type fakeTxManager struct{}

func (fakeTxManager) WithinTransaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type fakeInbox struct {
	fresh bool
	err   error
}

func (f *fakeInbox) MarkProcessed(context.Context, string, string, string) (bool, error) {
	return f.fresh, f.err
}

type fakeShipmentRepository struct {
	createCalls int
	created     *model.Shipment
	byOrder     *model.Shipment
	err         error
}

func (f *fakeShipmentRepository) Create(context.Context, *model.Shipment) error { return nil }
func (f *fakeShipmentRepository) CreateIfNotExists(_ context.Context, shipment *model.Shipment) (bool, error) {
	f.createCalls++
	if f.err != nil {
		return false, f.err
	}
	shipment.ID = 15
	f.created = shipment
	return true, nil
}
func (f *fakeShipmentRepository) GetByID(context.Context, int64) (*model.Shipment, error) {
	return nil, nil
}
func (f *fakeShipmentRepository) GetByIDForUpdate(context.Context, int64) (*model.Shipment, error) {
	return nil, nil
}
func (f *fakeShipmentRepository) GetByOrderID(context.Context, int64) (*model.Shipment, error) {
	return nil, nil
}
func (f *fakeShipmentRepository) GetByOrderIDForUpdate(context.Context, int64) (*model.Shipment, error) {
	return f.byOrder, nil
}
func (f *fakeShipmentRepository) Update(context.Context, *model.Shipment) error { return nil }
func (f *fakeShipmentRepository) Delete(context.Context, int64) error           { return nil }

type fakeOutbox struct {
	events []*model.OutboxEvent
}

func TestCancelFromRefundInbox(t *testing.T) {
	repo := &fakeShipmentRepository{byOrder: &model.Shipment{ID: 15, OrderID: 42, CustomerID: 7, Status: model.ShipmentStatusPending}}
	outbox := &fakeOutbox{}
	service := NewShipmentService(repo, outbox, &fakeInbox{fresh: true}, fakeTxManager{}, logrus.NewEntry(logrus.New()))

	if err := service.CancelFromRefund(context.Background(), 42, "evt-refund", "payment.refunded"); err != nil {
		t.Fatalf("CancelFromRefund error: %v", err)
	}
	if repo.byOrder.Status != model.ShipmentStatusCancelled {
		t.Fatalf("shipment status = %s, want %s", repo.byOrder.Status, model.ShipmentStatusCancelled)
	}
	if len(outbox.events) != 1 || outbox.events[0].CausationID != "evt-refund" {
		t.Fatalf("refund cancellation event not written: %#v", outbox.events)
	}
}

func (f *fakeOutbox) Create(_ context.Context, event *model.OutboxEvent) error {
	f.events = append(f.events, event)
	return nil
}
func (f *fakeOutbox) GetByID(context.Context, int64) (*model.OutboxEvent, error) {
	return nil, nil
}
func (f *fakeOutbox) Update(context.Context, *model.OutboxEvent) error { return nil }
func (f *fakeOutbox) Delete(context.Context, int64) error              { return nil }
func (f *fakeOutbox) GetUnpublished(context.Context, int) ([]*model.OutboxEvent, error) {
	return nil, nil
}
func (f *fakeOutbox) ClaimUnpublished(context.Context, int, time.Duration) ([]*model.OutboxEvent, error) {
	return nil, nil
}
func (f *fakeOutbox) MarkPublished(context.Context, int64) error { return nil }
func (f *fakeOutbox) Park(context.Context, int64, string) error  { return nil }
func (f *fakeOutbox) DeletePublishedBefore(context.Context, time.Time) (int64, error) {
	return 0, nil
}
func (f *fakeOutbox) CountPending(context.Context) (int64, int64, error) { return 0, 0, nil }

func TestCreateFromPaymentInbox(t *testing.T) {
	inboxErr := errors.New("inbox unavailable")

	tests := []struct {
		name       string
		fresh      bool
		inboxErr   error
		wantErr    bool
		wantCreate int
		wantEvents int
	}{
		{
			name:       "fresh event creates a pending shipment",
			fresh:      true,
			wantCreate: 1,
			wantEvents: 1,
		},
		{
			name:       "duplicate event is a no-op",
			fresh:      false,
			wantCreate: 0,
			wantEvents: 0,
		},
		{
			name:       "inbox failure aborts the transaction",
			fresh:      true,
			inboxErr:   inboxErr,
			wantErr:    true,
			wantCreate: 0,
			wantEvents: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := &fakeShipmentRepository{}
			outbox := &fakeOutbox{}
			service := NewShipmentService(
				repo,
				outbox,
				&fakeInbox{fresh: tt.fresh, err: tt.inboxErr},
				fakeTxManager{},
				logrus.NewEntry(logrus.New()),
			)

			err := service.CreateFromPayment(context.Background(), 42, 7, "evt-1", "payment.successful")

			if (err != nil) != tt.wantErr {
				t.Fatalf("error mismatch: %v", err)
			}
			if repo.createCalls != tt.wantCreate {
				t.Fatalf("create calls: got %d want %d", repo.createCalls, tt.wantCreate)
			}
			if tt.wantCreate == 1 {
				if repo.created == nil || repo.created.Status != model.ShipmentStatusPending {
					t.Fatalf("expected PENDING shipment, got %#v", repo.created)
				}
			}
			if len(outbox.events) != tt.wantEvents {
				t.Fatalf("outbox events: got %d want %d", len(outbox.events), tt.wantEvents)
			}
			if len(outbox.events) == 1 {
				event := outbox.events[0]
				if event.EventID == "" || event.CorrelationID != "order-42" || event.CausationID != "evt-1" {
					t.Fatalf("event metadata missing: %#v", event)
				}
			}
		})
	}
}
