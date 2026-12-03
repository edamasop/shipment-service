package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/edamasop/events"
	"github.com/edamasop/messaging"
	"github.com/sirupsen/logrus"
)

const paymentEventTimeout = 15 * time.Second

// PaymentConsumer turns a successful payment into a PENDING shipment. The
// shipment is not marked SHIPPING here: that transition means the parcel was
// physically handed to the carrier and stays a manual operation.
type PaymentConsumer struct {
	shipments Shipment
	log       *logrus.Entry
}

func NewPaymentConsumer(shipments Shipment, log *logrus.Entry) *PaymentConsumer {
	return &PaymentConsumer{shipments: shipments, log: log.WithField("consumer", "payment")}
}

// PaymentSuccessfulEventAttributes extracts the business ids from the event.
func PaymentSuccessfulEventAttributes(event messaging.Event) []messaging.Attribute {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		return nil
	}

	return []messaging.Attribute{
		{Key: "order.id", Value: payment.OrderID},
		{Key: "payment.id", Value: payment.ID},
		{Key: "payment.status", Value: payment.Status},
	}
}

// HandlePaymentSuccessful creates the shipment row and returns whether Kafka
// should retry the message.
func (c *PaymentConsumer) HandlePaymentSuccessful(
	ctx context.Context,
	event messaging.Event,
) messaging.HandlerResult {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		c.log.WithError(err).Warn("invalid payment.successful payload")
		return messaging.HandlerResult{Err: fmt.Errorf("decode payment.successful payload: %w", err)}
	}

	ctx, cancel := context.WithTimeout(ctx, paymentEventTimeout)
	defer cancel()

	if err := c.shipments.CreateFromPayment(ctx, payment.OrderID, payment.CustomerID, event.ID, event.Type); err != nil {
		if errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrInvalidStatusTransition) {
			c.log.WithError(err).WithField("order_id", payment.OrderID).Error("payment event cannot create shipment")
			return messaging.HandlerResult{Retry: false, Err: err}
		}

		c.log.WithError(err).WithField("order_id", payment.OrderID).Warn("could not create shipment")
		return messaging.HandlerResult{Retry: true, Err: err}
	}

	c.log.WithField("order_id", payment.OrderID).Info("payment accepted; shipment created in PENDING")

	return messaging.HandlerResult{
		Attributes: []messaging.Attribute{
			{Key: "shipment.status", Value: "PENDING"},
		},
	}
}

// PaymentRefundedEventAttributes extracts identifiers for traces and logs.
func PaymentRefundedEventAttributes(event messaging.Event) []messaging.Attribute {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		return nil
	}
	return []messaging.Attribute{
		{Key: "order.id", Value: payment.OrderID},
		{Key: "payment.id", Value: payment.ID},
		{Key: "payment.status", Value: payment.Status},
	}
}

// HandlePaymentRefunded cancels the shipment while it is still awaiting a
// carrier. A parcel already handed to the carrier is sent to the DLQ for manual
// handling instead of being marked as cancelled inaccurately.
func (c *PaymentConsumer) HandlePaymentRefunded(ctx context.Context, event messaging.Event) messaging.HandlerResult {
	var payment events.PaymentPayload
	if err := json.Unmarshal(event.Data, &payment); err != nil {
		return messaging.HandlerResult{Err: fmt.Errorf("decode payment.refunded payload: %w", err)}
	}
	ctx, cancel := context.WithTimeout(ctx, paymentEventTimeout)
	defer cancel()
	if err := c.shipments.CancelFromRefund(ctx, payment.OrderID, event.ID, event.Type); err != nil {
		if errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrInvalidStatusTransition) {
			return messaging.HandlerResult{Retry: false, Err: err}
		}
		return messaging.HandlerResult{Retry: true, Err: err}
	}
	return messaging.HandlerResult{Attributes: []messaging.Attribute{{Key: "shipment.status", Value: "CANCELLED"}}}
}
