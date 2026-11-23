package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"highload/hw3/internal/event"
)

func offsets(ctx context.Context, client *kgo.Client, timestamp int64) (map[int32]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = "events.dlt"
	for p := int32(0); p < 3; p++ {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition = p
		part.Timestamp = timestamp
		topic.Partitions = append(topic.Partitions, part)
	}
	req.Topics = append(req.Topics, topic)
	result := map[int32]int64{}
	for _, shard := range client.RequestSharded(ctx, req) {
		if shard.Err != nil {
			return nil, shard.Err
		}
		for _, topic := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
			for _, p := range topic.Partitions {
				if p.ErrorCode != 0 || p.Offset < 0 {
					return nil, fmt.Errorf("DLT partition %d: Kafka error=%d offset=%d", p.Partition, p.ErrorCode, p.Offset)
				}
				result[p.Partition] = p.Offset
			}
		}
	}
	if len(result) != 3 {
		return nil, fmt.Errorf("expected offsets for three DLT partitions, got %d", len(result))
	}
	return result, nil
}

func decodeDLT(record *kgo.Record) (reference, error) {
	var e event.Event
	if err := json.Unmarshal(record.Value, &e); err != nil {
		return reference{}, err
	}
	if err := e.Validate(); err != nil {
		return reference{}, err
	}
	headers := map[string]string{}
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	p, partitionErr := strconv.ParseInt(headers["source-partition"], 10, 32)
	o, offsetErr := strconv.ParseInt(headers["source-offset"], 10, 64)
	if headers["error"] == "" || headers["source-topic"] != "events" || partitionErr != nil || p < 0 || p > 2 || offsetErr != nil || o < 0 {
		return reference{}, fmt.Errorf("event %s has invalid DLT error/source headers", e.EventID)
	}
	return reference{ID: e.EventID, UserID: e.UserID, Seq: e.Seq, Poison: e.Poison()}, nil
}

func readDLT(ctx context.Context, brokers []string, a *auditor) (bool, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ClientID("verify"), kgo.FetchMaxBytes(4<<20))
	if err != nil {
		return false, err
	}
	defer client.Close()
	starts, err := offsets(ctx, client, -2)
	if err != nil {
		return false, err
	}
	ends, err := offsets(ctx, client, -1)
	if err != nil {
		return false, err
	}
	pending := map[int32]int64{}
	assignment := map[int32]kgo.Offset{}
	for p, end := range ends {
		if starts[p] > end {
			return false, fmt.Errorf("invalid DLT bounds for partition %d", p)
		}
		if starts[p] < end {
			pending[p] = end
			assignment[p] = kgo.NewOffset().At(starts[p])
		}
	}
	if len(assignment) > 0 {
		client.AddConsumePartitions(map[string]map[int32]kgo.Offset{"events.dlt": assignment})
	}
	for len(pending) > 0 {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return false, fmt.Errorf("incomplete DLT snapshot: %w", ctx.Err())
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return false, fmt.Errorf("read DLT: %v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			end, active := pending[r.Partition]
			if !active {
				return
			}
			if r.Offset < end {
				e, err := decodeDLT(r)
				if err != nil {
					a.report.DLTRecords++
					a.report.Invalid++
					if a.report.Invalid <= 5 {
						fmt.Fprintf(os.Stderr, "invalid DLT partition=%d offset=%d: %v\n", r.Partition, r.Offset, err)
					}
				} else {
					a.addDLT(e)
				}
			}
			if r.Offset >= end-1 {
				delete(pending, r.Partition)
			}
		})
	}
	finalStarts, err := offsets(ctx, client, -2)
	if err != nil {
		return false, err
	}
	finalEnds, err := offsets(ctx, client, -1)
	if err != nil {
		return false, err
	}
	return maps.Equal(starts, finalStarts) && maps.Equal(ends, finalEnds), nil
}
