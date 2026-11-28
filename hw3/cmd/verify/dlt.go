package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/Murzabek0312/highload_prog/hw3/internal/event"
)

func readDLT(ctx context.Context, brokers []string) (map[string]event.Event, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	defer client.Close()
	topic := "events.dlt"
	metadata := kmsg.NewMetadataRequest()
	metadata.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	response, err := metadata.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	if len(response.Topics) != 1 {
		return nil, fmt.Errorf("нет метаданных топика %s", topic)
	}
	if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
		return nil, err
	}
	partitions := make([]int32, 0, len(response.Topics[0].Partitions))
	for _, partition := range response.Topics[0].Partitions {
		if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
			return nil, err
		}
		partitions = append(partitions, partition.Partition)
	}
	first, err := listOffsets(ctx, client, topic, partitions, -2)
	if err != nil {
		return nil, err
	}
	last, err := listOffsets(ctx, client, topic, partitions, -1)
	if err != nil {
		return nil, err
	}
	starts := make(map[int32]kgo.Offset)
	for _, partition := range partitions {
		if first[partition] < last[partition] {
			starts[partition] = kgo.NewOffset().At(first[partition])
		} else {
			delete(last, partition)
		}
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: starts})

	// Читаем до зафиксированного конца каждой партиции без consumer group.
	events := make(map[string]event.Event)
	for len(last) > 0 {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return nil, err
		}
		for _, record := range fetches.Records() {
			end, ok := last[record.Partition]
			if !ok {
				continue
			}
			if record.Offset < end {
				var e event.Event
				if err := json.Unmarshal(record.Value, &e); err != nil {
					return nil, fmt.Errorf("декодировать DLT %d:%d: %w", record.Partition, record.Offset, err)
				}
				events[e.EventID] = e
			}
			if record.Offset >= end-1 {
				delete(last, record.Partition)
			}
		}
	}
	return events, nil
}

func listOffsets(ctx context.Context, client *kgo.Client, topic string, partitions []int32, timestamp int64) (map[int32]int64, error) {
	request := kmsg.NewListOffsetsRequest()
	requestTopic := kmsg.NewListOffsetsRequestTopic()
	requestTopic.Topic = topic
	for _, partition := range partitions {
		entry := kmsg.NewListOffsetsRequestTopicPartition()
		entry.Partition = partition
		entry.Timestamp = timestamp
		requestTopic.Partitions = append(requestTopic.Partitions, entry)
	}
	request.Topics = []kmsg.ListOffsetsRequestTopic{requestTopic}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	offsets := make(map[int32]int64)
	for _, responseTopic := range response.Topics {
		for _, partition := range responseTopic.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return nil, err
			}
			offsets[partition.Partition] = partition.Offset
		}
	}
	if len(offsets) != len(partitions) {
		return nil, fmt.Errorf("Kafka вернула %d оффсетов для %d партиций", len(offsets), len(partitions))
	}
	return offsets, nil
}
