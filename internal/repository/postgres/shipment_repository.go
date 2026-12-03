package postgres

import (
	"context"
	"errors"
	"shipment-service/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ShipmentRepository struct {
	db *pgxpool.Pool
}

func NewShipmentRepository(db *pgxpool.Pool) *ShipmentRepository {
	return &ShipmentRepository{
		db: db,
	}
}

func (r *ShipmentRepository) querier(ctx context.Context) Querier {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return tx
	}

	return r.db
}

func (r *ShipmentRepository) Create(ctx context.Context, shipment *model.Shipment) error {
	q := r.querier(ctx)

	return q.QueryRow(ctx, `
		INSERT INTO shipments
		(order_id, customer_id, status, shipped_at, delivered_at)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, created_at, updated_at`,
		shipment.OrderID,
		shipment.CustomerID,
		shipment.Status,
		shipment.ShippedAt,
		shipment.DeliveredAt,
	).Scan(
		&shipment.ID,
		&shipment.CreatedAt,
		&shipment.UpdatedAt,
	)
}

// CreateIfNotExists is the race-safe variant of Create used by the Kafka
// consumer. ON CONFLICT DO NOTHING does not abort the surrounding transaction
// (a plain INSERT that violates the unique constraint would, making every
// following statement fail with SQLSTATE 25P02). If the row already exists the
// caller can load it and treat the redelivery as a no-op.
func (r *ShipmentRepository) CreateIfNotExists(ctx context.Context, shipment *model.Shipment) (bool, error) {
	q := r.querier(ctx)

	err := q.QueryRow(ctx, `
		INSERT INTO shipments
		(order_id, customer_id, status, shipped_at, delivered_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (order_id) DO NOTHING
		RETURNING id, created_at, updated_at`,
		shipment.OrderID,
		shipment.CustomerID,
		shipment.Status,
		shipment.ShippedAt,
		shipment.DeliveredAt,
	).Scan(
		&shipment.ID,
		&shipment.CreatedAt,
		&shipment.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return true, nil
}

func (r *ShipmentRepository) GetByID(ctx context.Context, id int64) (*model.Shipment, error) {
	q := r.querier(ctx)

	shipment := new(model.Shipment)

	err := q.QueryRow(ctx, `
		SELECT
			id,
			order_id,
			customer_id,
			status,
			created_at,
			updated_at,
			shipped_at,
			delivered_at,
			carrier,
			tracking_number
		FROM shipments
		WHERE id=$1`,
		id,
	).Scan(
		&shipment.ID,
		&shipment.OrderID,
		&shipment.CustomerID,
		&shipment.Status,
		&shipment.CreatedAt,
		&shipment.UpdatedAt,
		&shipment.ShippedAt,
		&shipment.DeliveredAt,
		&shipment.Carrier,
		&shipment.TrackingNumber,
	)

	if err != nil {
		return nil, err
	}

	return shipment, nil
}

// GetByIDForUpdate is used only from a transaction when a status transition
// must be serialized with other updates to the same shipment.
func (r *ShipmentRepository) GetByIDForUpdate(ctx context.Context, id int64) (*model.Shipment, error) {
	q := r.querier(ctx)

	shipment := new(model.Shipment)

	err := q.QueryRow(ctx, `
		SELECT
			id,
			order_id,
			customer_id,
			status,
			created_at,
			updated_at,
			shipped_at,
			delivered_at,
			carrier,
			tracking_number
		FROM shipments
		WHERE id=$1
		FOR UPDATE`,
		id,
	).Scan(
		&shipment.ID,
		&shipment.OrderID,
		&shipment.CustomerID,
		&shipment.Status,
		&shipment.CreatedAt,
		&shipment.UpdatedAt,
		&shipment.ShippedAt,
		&shipment.DeliveredAt,
		&shipment.Carrier,
		&shipment.TrackingNumber,
	)
	if err != nil {
		return nil, err
	}

	return shipment, nil
}

func (r *ShipmentRepository) GetByOrderID(ctx context.Context, orderID int64) (*model.Shipment, error) {
	return r.getByOrderID(ctx, orderID, false)
}

func (r *ShipmentRepository) GetByOrderIDForUpdate(ctx context.Context, orderID int64) (*model.Shipment, error) {
	return r.getByOrderID(ctx, orderID, true)
}

func (r *ShipmentRepository) getByOrderID(ctx context.Context, orderID int64, forUpdate bool) (*model.Shipment, error) {
	q := r.querier(ctx)

	shipment := new(model.Shipment)

	query := `
		SELECT
			id,
			order_id,
			customer_id,
			status,
			created_at,
			updated_at,
			shipped_at,
			delivered_at,
			carrier,
			tracking_number
		FROM shipments
		WHERE order_id=$1`
	if forUpdate {
		query += " FOR UPDATE"
	}

	err := q.QueryRow(ctx, query, orderID).Scan(
		&shipment.ID,
		&shipment.OrderID,
		&shipment.CustomerID,
		&shipment.Status,
		&shipment.CreatedAt,
		&shipment.UpdatedAt,
		&shipment.ShippedAt,
		&shipment.DeliveredAt,
		&shipment.Carrier,
		&shipment.TrackingNumber,
	)

	if err != nil {
		return nil, err
	}

	return shipment, nil
}

func (r *ShipmentRepository) Update(ctx context.Context, shipment *model.Shipment) error {
	q := r.querier(ctx)

	err := q.QueryRow(ctx, `
		UPDATE shipments
		SET
			order_id=$2,
			customer_id=$3,
			status=$4,
			shipped_at=$5,
			delivered_at=$6,
			carrier=$7,
			tracking_number=$8,
			updated_at=now()
		WHERE id=$1
		RETURNING updated_at`,
		shipment.ID,
		shipment.OrderID,
		shipment.CustomerID,
		shipment.Status,
		shipment.ShippedAt,
		shipment.DeliveredAt,
		shipment.Carrier,
		shipment.TrackingNumber,
	).Scan(&shipment.UpdatedAt)

	return err
}

func (r *ShipmentRepository) Delete(ctx context.Context, id int64) error {
	q := r.querier(ctx)

	_, err := q.Exec(ctx,
		`DELETE FROM shipments WHERE id=$1`,
		id,
	)

	return err
}
