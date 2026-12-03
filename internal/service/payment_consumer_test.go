package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/edamasop/events"
	"github.com/edamasop/messaging"
	"github.com/sirupsen/logrus"

	"shipment-service/internal/schema"
)

type fakeShipmentService struct {
	calls       int
	refundCalls int
	orderID     int64
	customerID  int64
	eventID     string
	eventType   string
	err         error
}

func (f *fakeShipmentService) Create(context.Context, *schema.ShipmentCreate) (*schema.ShipmentResponse, error) {
	return nil, nil
}
func (f *fakeShipmentService) GetByID(context.Context, int64) (*schema.ShipmentResponse, error) {
	return nil, nil
}
func (f *fakeShipmentService) GetByOrderID(context.Context, int64) (*schema.ShipmentResponse, error) {
	return nil, nil
}
func (f *fakeShipmentService) Update(context.Context, int64, *schema.ShipmentUpdate) (*schema.ShipmentResponse, error) {
	return nil, nil
}
func (f *fakeShipmentService) CreateFromPayment(_ context.Context, orderID, customerID int64, eventID, eventType string) error {
	f.calls++
	f.orderID = orderID
	f.customerID = customerID
	f.eventID = eventID
	f.eventType = eventType
	return f.err
}
func (f *fakeShipmentService) CancelFromRefund(_ context.Context, orderID int64, eventID, eventType string) error {
	f.refundCalls++
	f.orderID = orderID
	f.eventID = eventID
	f.eventType = eventType
	return f.err
}
func (f *fakeShipmentService) Delete(context.Context, int64) error { return nil }

func TestHandlePaymentSuccessfulShipment(t *testing.T) {
	transient := errors.New("database is down")

	tests := []struct {
		name       string
		payload    string
		err        error
		wantCalls  int
		wantRetry  bool
		wantErr    bool
		wantStatus string
	}{
		{
			name:       "creates a pending shipment",
			payload:    `{"id":7,"order_id":42,"customer_id":5,"status":"success"}`,
			wantCalls:  1,
			wantStatus: "PENDING",
		},
		{
			name:      "business rejection is not retried",
			payload:   `{"id":7,"order_id":42,"customer_id":5,"status":"success"}`,
			err:       ErrInvalidArgument,
			wantCalls: 1,
			wantErr:   true,
		},
		{
			name:      "transient failure is retried",
			payload:   `{"id":7,"order_id":42,"customer_id":5,"status":"success"}`,
			err:       transient,
			wantCalls: 1,
			wantRetry: true,
			wantErr:   true,
		},
		{
			name:      "invalid payload",
			payload:   `{not-json`,
			wantCalls: 0,
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeShipmentService{err: tt.err}
			consumer := NewPaymentConsumer(fake, logrus.NewEntry(logrus.New()))

			result := consumer.HandlePaymentSuccessful(context.Background(), messaging.Event{
				ID:   "evt-payment-9",
				Type: string(events.PaymentStatusSuccessful),
				Data: json.RawMessage(tt.payload),
			})

			if (result.Err != nil) != tt.wantErr {
				t.Fatalf("error mismatch: %v", result.Err)
			}
			if result.Retry != tt.wantRetry {
				t.Fatalf("retry mismatch: got %v want %v", result.Retry, tt.wantRetry)
			}
			if fake.calls != tt.wantCalls {
				t.Fatalf("calls: got %d want %d", fake.calls, tt.wantCalls)
			}
			if tt.wantCalls > 0 && (fake.eventID != "evt-payment-9" || fake.eventType != string(events.PaymentStatusSuccessful)) {
				t.Fatalf("event metadata not forwarded: id=%q type=%q", fake.eventID, fake.eventType)
			}
			if tt.wantStatus != "" {
				if len(result.Attributes) != 1 || result.Attributes[0].Value != tt.wantStatus {
					t.Fatalf("unexpected attributes: %#v", result.Attributes)
				}
			}
		})
	}
}

func TestHandlePaymentRefundedShipment(t *testing.T) {
	fake := &fakeShipmentService{}
	consumer := NewPaymentConsumer(fake, logrus.NewEntry(logrus.New()))
	result := consumer.HandlePaymentRefunded(context.Background(), messaging.Event{
		ID:   "evt-refund-9",
		Type: string(events.PaymentStatusRefunded),
		Data: json.RawMessage(`{"id":7,"order_id":42,"customer_id":5,"status":"refunded"}`),
	})
	if result.Err != nil || result.Retry {
		t.Fatalf("refund result = %#v", result)
	}
	if fake.refundCalls != 1 || fake.orderID != 42 || fake.eventID != "evt-refund-9" || fake.eventType != string(events.PaymentStatusRefunded) {
		t.Fatalf("refund event was not forwarded: %#v", fake)
	}
	if len(result.Attributes) != 1 || result.Attributes[0].Value != "CANCELLED" {
		t.Fatalf("unexpected attributes: %#v", result.Attributes)
	}
}
