package repository

import (
	"context"

	"notifier/internal/domain"

	"github.com/jackc/pgx/v5/pgxpool"
)

type EventRepository struct {
	pool *pgxpool.Pool
}

func NewEventRepository(pool *pgxpool.Pool) *EventRepository {
	return &EventRepository{pool: pool}
}

func (r *EventRepository) Create(ctx context.Context, e domain.Event) error {
	const query = `
    INSERT INTO events (
        event_id, user_id, order_id, event_type,
        payload, status, retry_count, correlation_id
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`

	_, err := r.pool.Exec(ctx, query,
		e.EventID,
		e.UserID,
		e.OrderID,
		e.EventType,
		e.Payload,
		e.Status,
		e.RetryCount,
		e.CorrelationID,
	)
	return err
}

func (r *EventRepository) GetByID(ctx context.Context, id string) (domain.Event, error) {
	const query = `
		SELECT event_id, user_id, order_id, event_type, payload,
		       status, retry_count, COALESCE(error_message, ''), correlation_id,
		       created_at, updated_at
		FROM events
		WHERE event_id = $1`

	var e domain.Event
	err := r.pool.QueryRow(ctx, query, id).Scan(
		&e.EventID,
		&e.UserID,
		&e.OrderID,
		&e.EventType,
		&e.Payload,
		&e.Status,
		&e.RetryCount,
		&e.ErrorMessage,
		&e.CorrelationID,
		&e.CreatedAt,
		&e.UpdatedAt,
	)
	return e, err
}

// ListFilter описывает параметры выборки списка событий.
// UserID обязателен; EventType и Status — опциональны (пустая строка = не фильтровать).
// Limit и Offset управляют пагинацией.
type ListFilter struct {
	UserID    string
	EventType string
	Status    string
	Limit     int
	Offset    int
}

// List возвращает страницу событий пользователя с учётом фильтров.
// Для списка выбираем только поля, нужные роуту: без payload.
func (r *EventRepository) List(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	const query = `
		SELECT event_id, order_id, event_type, status, created_at
		FROM events
		WHERE user_id = $1
		  AND ($2 = '' OR event_type = $2)
		  AND ($3 = '' OR status = $3)
		ORDER BY created_at DESC
		LIMIT $4 OFFSET $5`

	rows, err := r.pool.Query(ctx, query, f.UserID, f.EventType, f.Status, f.Limit, f.Offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []domain.Event
	for rows.Next() {
		var e domain.Event
		if err := rows.Scan(&e.EventID, &e.OrderID, &e.EventType, &e.Status, &e.CreatedAt); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// ListPending выбирает до limit событий со статусом pending для публикации.
// В отличие от List, тянем ВСЕ поля (включая payload) — они нужны, чтобы
// собрать сообщение для RabbitMQ.
func (r *EventRepository) ListPending(ctx context.Context, limit int) ([]domain.Event, error) {
	const query = `
		SELECT event_id, user_id, order_id, event_type, payload,
		       status, retry_count, COALESCE(error_message, ''), correlation_id,
		       created_at, updated_at
		FROM events
		WHERE status = 'pending'
		ORDER BY created_at
		LIMIT $1`

	rows, err := r.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []domain.Event
	for rows.Next() {
		var e domain.Event
		if err := rows.Scan(
			&e.EventID,
			&e.UserID,
			&e.OrderID,
			&e.EventType,
			&e.Payload,
			&e.Status,
			&e.RetryCount,
			&e.ErrorMessage,
			&e.CorrelationID,
			&e.CreatedAt,
			&e.UpdatedAt,
		); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// MarkSent помечает событие как успешно отправленное.
func (r *EventRepository) MarkSent(ctx context.Context, id string) error {
	const query = `UPDATE events SET status = 'sent', updated_at = now() WHERE event_id = $1`
	_, err := r.pool.Exec(ctx, query, id)
	return err
}

// MarkFailed помечает событие как проваленное и сохраняет причину ошибки.
func (r *EventRepository) MarkFailed(ctx context.Context, id, errMsg string) error {
	const query = `UPDATE events SET status = 'failed', error_message = $2, updated_at = now() WHERE event_id = $1`
	_, err := r.pool.Exec(ctx, query, id, errMsg)
	return err
}

// IncrementRetry увеличивает счётчик попыток на 1 и возвращает новое значение.
func (r *EventRepository) IncrementRetry(ctx context.Context, id string) (int, error) {
	const query = `
		UPDATE events
		SET retry_count = retry_count + 1, updated_at = now()
		WHERE event_id = $1
		RETURNING retry_count`

	var count int
	err := r.pool.QueryRow(ctx, query, id).Scan(&count)
	return count, err
}