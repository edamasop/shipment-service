package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type InboxRepository struct {
	db *pgxpool.Pool
}

func NewInboxRepository(db *pgxpool.Pool) *InboxRepository {
	return &InboxRepository{db: db}
}

func (r *InboxRepository) querier(ctx context.Context) Querier {
	if tx, ok := ctx.Value(txKey{}).(pgx.Tx); ok {
		return tx
	}

	return r.db
}

func (r *InboxRepository) MarkProcessed(
	ctx context.Context,
	consumer string,
	eventID string,
	eventType string,
) (bool, error) {
	if eventID == "" {
		return true, nil
	}

	tag, err := r.querier(ctx).Exec(ctx, `
		INSERT INTO inbox_events (consumer, event_id, event_type)
		VALUES ($1, $2, $3)
		ON CONFLICT (consumer, event_id) DO NOTHING`,
		consumer, eventID, eventType,
	)
	if err != nil {
		return false, err
	}

	return tag.RowsAffected() == 1, nil
}
