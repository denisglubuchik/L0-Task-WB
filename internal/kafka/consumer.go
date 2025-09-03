package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"orders-service/internal/models"
	"orders-service/internal/services"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

type KafkaConsumer struct {
	group   sarama.ConsumerGroup
	topics  []string
	handler sarama.ConsumerGroupHandler
}

func NewKafkaConsumer(brokers []string, groupID string, topics []string, handler sarama.ConsumerGroupHandler) (*KafkaConsumer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_1_0_0
	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRange()
	config.Consumer.Offsets.Initial = sarama.OffsetNewest

	group, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания consumer group: %w", err)
	}
	return &KafkaConsumer{group: group, topics: topics, handler: handler}, nil
}

func (c *KafkaConsumer) Run(ctx context.Context) error {
	for {
		if err := c.group.Consume(ctx, c.topics, c.handler); err != nil {
			return err
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (c *KafkaConsumer) Close() error {
	return c.group.Close()
}

type OrderHandler struct {
	Logger       *zap.SugaredLogger
	OrderService *services.OrderService
}

func (h *OrderHandler) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *OrderHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *OrderHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		h.Logger.Infof("Received message: key=%s, value=%s, partition=%d, offset=%d\n", string(msg.Key), string(msg.Value), msg.Partition, msg.Offset)
		var order models.Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			h.Logger.Errorf("JSON parsing error: %v", err)
			continue
		}

		if err := h.OrderService.CreateOrder(&order); err != nil {
			h.Logger.Errorf("Error creating order: %v", err)
			continue
		}

		sess.MarkMessage(msg, "")
	}
	return nil
}
