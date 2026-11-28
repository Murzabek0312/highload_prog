package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type userEvents struct {
	eventIDs map[int64]string
	lastMax  int64
}

type report struct {
	users      map[string]*userEvents
	stored     int64
	dlt        int
	duplicates int64
	outOfOrder int64
}

func main() {
	expected := flag.Int64("expected", 0, "ожидаемое суммарное число событий")
	flag.Parse()
	login := os.Getenv("GITHUB_LOGIN")
	if login == "" {
		log.Fatal("задай GITHUB_LOGIN")
	}
	fmt.Printf("%s %s\n", login, time.Now().Format(time.RFC3339))
	if *expected < 0 {
		log.Fatal("-expected должен быть неотрицательным")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := verify(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if !result.print(*expected) {
		os.Exit(1)
	}
}

func verify(ctx context.Context) (*report, error) {
	result := &report{users: make(map[string]*userEvents)}
	database, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return nil, fmt.Errorf("подключиться к PostgreSQL: %w", err)
	}
	defer database.Close(context.Background())
	rows, err := database.Query(ctx, `
		select user_id, seq, event_id::text from processed_events order by store_order
	`)
	if err != nil {
		return nil, fmt.Errorf("прочитать события PostgreSQL: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var userID, eventID string
		var seq int64
		if err := rows.Scan(&userID, &seq, &eventID); err != nil {
			return nil, err
		}
		user, err := result.add(userID, seq, eventID)
		if err != nil {
			return nil, err
		}
		if seq < user.lastMax {
			result.outOfOrder++
		}
		user.lastMax = max(user.lastMax, seq)
		result.stored++
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := database.QueryRow(ctx, `select dropped_duplicates from processing_stats where id`).Scan(&result.duplicates); err != nil {
		return nil, fmt.Errorf("прочитать счётчик дублей PostgreSQL: %w", err)
	}
	dltEvents, err := readDLT(ctx, strings.Split(os.Getenv("KAFKA_BROKERS"), ","))
	if err != nil {
		return nil, fmt.Errorf("прочитать events.dlt: %w", err)
	}
	for _, e := range dltEvents {
		if _, err := result.add(e.UserID, e.Seq, e.EventID); err != nil {
			return nil, err
		}
	}
	result.dlt = len(dltEvents)
	return result, nil
}

func (r *report) add(userID string, seq int64, eventID string) (*userEvents, error) {
	if userID == "" || seq < 1 || eventID == "" {
		return nil, fmt.Errorf("некорректное событие %q для пользователя %q с seq=%d", eventID, userID, seq)
	}
	user := r.users[userID]
	if user == nil {
		user = &userEvents{eventIDs: make(map[int64]string)}
		r.users[userID] = user
	}
	if previousID, ok := user.eventIDs[seq]; ok && previousID != eventID {
		return nil, fmt.Errorf("у пользователя %s разные события с seq=%d", userID, seq)
	}
	user.eventIDs[seq] = eventID
	return user, nil
}

func (r *report) print(expected int64) bool {
	var gaps, total int64
	userIDs := make([]string, 0, len(r.users))
	for userID := range r.users {
		userIDs = append(userIDs, userID)
	}
	slices.Sort(userIDs)
	for _, userID := range userIDs {
		user := r.users[userID]
		sequences := make([]int64, 0, len(user.eventIDs))
		for seq := range user.eventIDs {
			sequences = append(sequences, seq)
		}
		slices.Sort(sequences)
		total += int64(len(sequences))
		var previous int64
		for _, seq := range sequences {
			if seq-previous > 1 {
				fmt.Printf("%s: отсутствуют seq %d–%d\n", userID, previous+1, seq-1)
				gaps += seq - previous - 1
			}
			previous = seq
		}
	}
	fmt.Printf("Пользователей: %d\n", len(r.users))
	fmt.Printf("В PostgreSQL: %d\n", r.stored)
	fmt.Printf("В DLT: %d\n", r.dlt)
	fmt.Printf("Всего уникальных событий: %d\n", total)
	fmt.Printf("Пропуски seq: %d\n", gaps)
	fmt.Printf("Дубли отброшены: %d\n", r.duplicates)
	fmt.Printf("Нарушения порядка: %d\n", r.outOfOrder)
	if expected > 0 {
		fmt.Printf("Ожидаемое число событий: %d\n", expected)
	}
	return gaps == 0 && (expected == 0 || total == expected)
}
