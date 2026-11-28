package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Murzabek0312/highload_prog/hw3/internal/event"
	"github.com/Murzabek0312/highload_prog/hw3/internal/sink"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	delayMS, err := strconv.Atoi(os.Getenv("PROCESSING_DELAY_MS"))
	if err != nil || delayMS < 0 || int64(delayMS) > (1<<63-1)/int64(time.Millisecond) {
		return fmt.Errorf("PROCESSING_DELAY_MS должен быть неотрицательным целым числом")
	}
	delay := time.Duration(delayMS) * time.Millisecond
	workerID := os.Getenv("WORKER_ID")
	var pending atomic.Pointer[kgo.Record]

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(os.Getenv("KAFKA_BROKERS"), ",")...),
		kgo.ConsumerGroup("events-processor"),
		kgo.ConsumeTopics("events"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			log.Printf("назначены партиции %v", assigned)
		}),
		kgo.AdjustFetchOffsetsFn(func(_ context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			log.Printf("начало чтения с оффсетов %v", offsets)
			return offsets, nil
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, client *kgo.Client, revoked map[string][]int32) {
			log.Printf("отдаём партиции %v", revoked)
			record := pending.Load()
			if record != nil && slices.Contains(revoked[record.Topic], record.Partition) {
				if err := commit(ctx, client, record); err != nil {
					log.Printf("коммит при ребалансе %s:%d:%d: %v", record.Topic, record.Partition, record.Offset+1, err)
				}
			}
		}),
	)
	if err != nil {
		return fmt.Errorf("создать клиент Kafka: %w", err)
	}
	defer client.CloseAllowingRebalance()

	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.Ping(connectCtx); err != nil {
		return fmt.Errorf("подключиться к Kafka: %w", err)
	}

	database, err := pgx.Connect(connectCtx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("подключиться к PostgreSQL: %w", err)
	}
	defer database.Close(context.Background())
	cancel()

	log.Printf("консьюмер %s подключился к Kafka и PostgreSQL, задержка обработки %d мс",
		workerID, delayMS)
	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 1)
		for _, err := range fetches.Errors() {
			if ctx.Err() == nil {
				log.Printf("чтение %s:%d: %v", err.Topic, err.Partition, err.Err)
			}
		}
		for _, record := range fetches.Records() {
			if err := process(ctx, client, database, record, workerID, delay); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("обработка %s:%d:%d: %w", record.Topic, record.Partition, record.Offset, err)
			}
			pending.Store(record)
			if err := commit(ctx, client, record); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("коммит %s:%d:%d: %w", record.Topic, record.Partition, record.Offset+1, err)
			}
			pending.Store(nil)
		}
		client.AllowRebalance()
	}
	return nil
}

func commit(ctx context.Context, client *kgo.Client, record *kgo.Record) error {
	commitCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return client.CommitRecords(commitCtx, record)
}

func process(ctx context.Context, client *kgo.Client, database *pgx.Conn, record *kgo.Record, workerID string, delay time.Duration) error {
	var e event.Event
	processingErr := json.Unmarshal(record.Value, &e)
	if processingErr == nil {
		var payload struct {
			Poison bool `json:"poison"`
		}
		if json.Unmarshal(e.Payload, &payload) == nil && payload.Poison {
			processingErr = errors.New("ядовитое событие")
		}
	}

	for attempt := 1; attempt <= 3; attempt++ {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if processingErr == nil {
			duplicate, err := sink.Save(ctx, database, e, workerID, record.Topic, record.Partition, record.Offset)
			if duplicate {
				log.Printf("дубль %s, %s:%d:%d", e.EventID, record.Topic, record.Partition, record.Offset)
			}
			return err
		}
		log.Printf("%s:%d:%d, попытка %d из 3: %v", record.Topic, record.Partition, record.Offset, attempt, processingErr)
	}

	dlt := &kgo.Record{
		Topic: "events.dlt",
		Key:   record.Key,
		Value: record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(processingErr.Error())},
			{Key: "original-topic", Value: []byte(record.Topic)},
			{Key: "original-partition", Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
			{Key: "original-offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		},
	}
	dltCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if err := client.ProduceSync(dltCtx, dlt).FirstErr(); err != nil {
		return fmt.Errorf("записать в DLT: %w", err)
	}
	log.Printf("%s:%d:%d записано в events.dlt", record.Topic, record.Partition, record.Offset)
	return nil
}
