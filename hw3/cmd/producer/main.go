package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Murzabek0312/highload_prog/hw3/internal/event"
)

const usersPerProducer = 7

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	keyMode := os.Getenv("KEY_MODE")
	if keyMode != "user_id" && keyMode != "none" {
		return fmt.Errorf("KEY_MODE должен быть user_id или none")
	}
	eventsPerSecond, err := strconv.Atoi(os.Getenv("EVENTS_PER_SECOND"))
	if err != nil || eventsPerSecond < 1 || eventsPerSecond > int(time.Second) {
		return fmt.Errorf("EVENTS_PER_SECOND вне диапазона 1..%d", int(time.Second))
	}
	limit, err := strconv.Atoi(os.Getenv("EVENT_LIMIT"))
	if err != nil || limit < 0 {
		return fmt.Errorf("EVENT_LIMIT должен быть неотрицательным целым числом")
	}

	// franz-go включает идемпотентность по умолчанию.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(os.Getenv("KAFKA_BROKERS"), ",")...),
		kgo.DefaultProduceTopic("events"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)),
	)
	if err != nil {
		return fmt.Errorf("создать клиент Kafka: %w", err)
	}
	defer client.Close()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.Ping(connectCtx); err != nil {
		return fmt.Errorf("подключиться к Kafka: %w", err)
	}
	cancel()
	workerID := os.Getenv("WORKER_ID")
	log.Printf("продюсер %s, ключ %s, скорость %d событий/с, лимит %d",
		workerID, keyMode, eventsPerSecond, limit)

	ticker := time.NewTicker(time.Second / time.Duration(eventsPerSecond))
	defer ticker.Stop()
	var sent atomic.Int64
	var failed atomic.Int64
	pending := make(chan struct{}, 256)
	types := [...]string{"page_view", "add_to_cart", "purchase"}
	for generated := 0; limit == 0 || generated < limit; generated++ {
		select {
		case <-ctx.Done():
			return flush(client, &sent, &failed)
		case <-ticker.C:
		}
		select {
		case <-ctx.Done():
			return flush(client, &sent, &failed)
		case pending <- struct{}{}:
		}

		userID := fmt.Sprintf("user-%s-%d", workerID, generated%usersPerProducer+1)
		seq := generated/usersPerProducer + 1
		payload := json.RawMessage(`{}`)
		if (generated+1)%50 == 0 {
			payload = json.RawMessage(`{"poison":true}`)
		}
		e := event.Event{
			EventID:    eventID(),
			UserID:     userID,
			Type:       types[(seq-1)%len(types)],
			Seq:        int64(seq),
			ProducedAt: time.Now().UTC(),
			Payload:    payload,
		}
		value, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("кодировать событие %s: %w", e.EventID, err)
		}
		record := &kgo.Record{Value: value}
		if keyMode == "user_id" {
			record.Key = []byte(userID)
		}
		// Отмена генерации не отменяет сообщения, которые уже принял буфер.
		client.Produce(context.Background(), record, func(_ *kgo.Record, err error) {
			defer func() { <-pending }()
			if err != nil {
				failed.Add(1)
				log.Printf("отправка события %s (%s, seq=%d): %v", e.EventID, userID, seq, err)
				return
			}
			sent.Add(1)
		})
	}
	return flush(client, &sent, &failed)
}

func flush(client *kgo.Client, sent, failed *atomic.Int64) error {
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelFlush()
	if err := client.Flush(flushCtx); err != nil {
		return fmt.Errorf("дослать буфер Kafka: %w", err)
	}
	log.Printf("отправлено %d, ошибок отправки %d", sent.Load(), failed.Load())
	if failed.Load() > 0 {
		return fmt.Errorf("не все события отправлены")
	}
	return nil
}

func eventID() string {
	var id [16]byte
	rand.Read(id[:])
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}
