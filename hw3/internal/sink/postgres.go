package sink

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Murzabek0312/highload_prog/hw3/internal/event"
)

func Save(ctx context.Context, db *pgx.Conn, e event.Event, consumerID, topic string, partition int32, offset int64) (bool, error) {
	// Если insert встретил event_id, тот же запрос атомарно увеличивает счётчик.
	result, err := db.Exec(ctx, `
		with inserted as (
			insert into processed_events (event_id, user_id, seq, consumer_id, topic, partition_id, kafka_offset)
			values ($1, $2, $3, $4, $5, $6, $7)
			on conflict (event_id) do nothing
			returning event_id
		)
		update processing_stats
		set dropped_duplicates = dropped_duplicates + 1
		where id and not exists (select 1 from inserted)
	`, e.EventID, e.UserID, e.Seq, consumerID, topic, partition, offset)
	if err != nil {
		return false, fmt.Errorf("записать событие в PostgreSQL: %w", err)
	}
	return result.RowsAffected() == 1, nil
}
