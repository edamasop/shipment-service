package repository

import (
	"context"
	"shipment-service/internal/model"
	"shipment-service/internal/repository/postgres"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Shipment interface {
	Create(ctx context.Context, shipment *model.Shipment) error
	// CreateIfNotExists inserts the shipment and reports whether this call
	// created it. A duplicate order_id is not an error: it returns (false, nil)
	// and leaves the existing row untouched, so the caller can stay inside the
	// same transaction without triggering an aborted PostgreSQL transaction.
	CreateIfNotExists(ctx context.Context, shipment *model.Shipment) (bool, error)
	GetByID(ctx context.Context, id int64) (*model.Shipment, error)
	GetByIDForUpdate(ctx context.Context, id int64) (*model.Shipment, error)
	GetByOrderID(ctx context.Context, orderID int64) (*model.Shipment, error)
	GetByOrderIDForUpdate(ctx context.Context, orderID int64) (*model.Shipment, error)
	Update(ctx context.Context, shipment *model.Shipment) error
	Delete(ctx context.Context, id int64) error
}

type Inbox interface {
	MarkProcessed(ctx context.Context, consumer, eventID, eventType string) (bool, error)
}

type Outbox interface {
	Create(ctx context.Context, event *model.OutboxEvent) error
	GetByID(ctx context.Context, id int64) (*model.OutboxEvent, error)
	Update(ctx context.Context, event *model.OutboxEvent) error
	Delete(ctx context.Context, id int64) error
	GetUnpublished(ctx context.Context, limit int) ([]*model.OutboxEvent, error)
	ClaimUnpublished(ctx context.Context, limit int, lease time.Duration) ([]*model.OutboxEvent, error)
	MarkPublished(ctx context.Context, id int64) error
	Park(ctx context.Context, id int64, reason string) error
	DeletePublishedBefore(ctx context.Context, before time.Time) (int64, error)
	CountPending(ctx context.Context) (pending int64, parked int64, err error)
}

type Repository struct {
	Shipment  Shipment
	Outbox    Outbox
	TxManager TxManager
	Inbox     Inbox
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{
		postgres.NewShipmentRepository(db),
		postgres.NewOutboxRepository(db),
		postgres.NewTxManager(db),
		postgres.NewInboxRepository(db),
	}
}
