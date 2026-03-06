package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Producer wraps the Kafka producer
type Producer struct {
	kp *kafka.Producer
}

// NewProducer creates a new Kafka producer
func NewProducer(brokers string) (*Producer, error) {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": brokers,
		"client.id":         "tributary-proxy-producer",
		"acks":              "all",
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}

	// Log producer events in a background goroutine
	go func() {
		for e := range p.Events() {
			switch ev := e.(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					slog.Error("Delivery failed", "error", ev.TopicPartition.Error)
				} else {
					slog.Debug("Delivered message to topic", "topic", *ev.TopicPartition.Topic, "partition", ev.TopicPartition.Partition)
				}
			}
		}
	}()

	return &Producer{kp: p}, nil
}

// Close gracefully shuts down the producer
func (p *Producer) Close() {
	p.kp.Flush(15 * 1000)
	p.kp.Close()
}

// Produce sends a message to a topic
func (p *Producer) Produce(topic string, value []byte) error {
	deliveryChan := make(chan kafka.Event)
	err := p.kp.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          value,
	}, deliveryChan)

	if err != nil {
		return fmt.Errorf("failed to produce message: %w", err)
	}

	e := <-deliveryChan
	m := e.(*kafka.Message)

	if m.TopicPartition.Error != nil {
		return m.TopicPartition.Error
	}

	return nil
}

// CreateTopic creates a topic in Kafka with specified partitions
func (p *Producer) CreateTopic(ctx context.Context, topic string, partitions int) error {
	if partitions <= 0 {
		partitions = 3
	}

	admin, err := kafka.NewAdminClientFromProducer(p.kp)
	if err != nil {
		return fmt.Errorf("failed to create admin client: %w", err)
	}
	defer admin.Close()

	results, err := admin.CreateTopics(ctx, []kafka.TopicSpecification{
		{
			Topic:             topic,
			NumPartitions:     partitions,
			ReplicationFactor: 1,
			Config: map[string]string{
				"cleanup.policy": "delete",
			},
		},
	})
	if err != nil {
		return fmt.Errorf("admin.CreateTopics failed: %w", err)
	}

	for _, result := range results {
		if result.Error.Code() != kafka.ErrNoError && result.Error.Code() != kafka.ErrTopicAlreadyExists {
			return result.Error
		}
		if result.Error.Code() == kafka.ErrTopicAlreadyExists {
			slog.Info("Topic already exists in Kafka", "topic", topic)
		}
	}

	return nil
}

// ListTopics lists all topics in Kafka
func (p *Producer) ListTopics(ctx context.Context) (map[string]kafka.TopicMetadata, error) {
	admin, err := kafka.NewAdminClientFromProducer(p.kp)
	if err != nil {
		return nil, fmt.Errorf("failed to create admin client: %w", err)
	}
	defer admin.Close()

	// Get metadata for all topics
	metadata, err := admin.GetMetadata(nil, true, 5000)
	if err != nil {
		return nil, fmt.Errorf("failed to get metadata: %w", err)
	}

	return metadata.Topics, nil
}

// GetTopicMetadata gets metadata for a specific topic
func (p *Producer) GetTopicMetadata(topic string) (*kafka.TopicMetadata, error) {
	admin, err := kafka.NewAdminClientFromProducer(p.kp)
	if err != nil {
		return nil, fmt.Errorf("failed to create admin client: %w", err)
	}
	defer admin.Close()

	metadata, err := admin.GetMetadata(&topic, false, 5000)
	if err != nil {
		return nil, fmt.Errorf("failed to get metadata: %w", err)
	}

	if topicMeta, ok := metadata.Topics[topic]; ok {
		return &topicMeta, nil
	}

	return nil, fmt.Errorf("topic not found: %s", topic)
}
