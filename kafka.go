package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type TurnCreatedEvent struct {
	EventID        string  `json:"eventId"`
	Type           string  `json:"type"`
	OccurredAt     string  `json:"occurredAt"`
	OrganizationID string  `json:"organizationId"`
	TenantID       *string `json:"tenantId"`
	UserID         string  `json:"userId"`
	ConversationID string  `json:"conversationId"`
	TurnID         string  `json:"turnId"`
	Seq            int     `json:"seq"`
	Role           string  `json:"role"`
	Content        string  `json:"content"`
	Model          *string `json:"model"`
}

type KafkaPublisher struct {
	client  *kgo.Client
	topic   string
	enabled bool
}

func NewKafkaPublisher(brokers []string, enabled bool, topic string) (*KafkaPublisher, error) {
	if !enabled {
		return &KafkaPublisher{enabled: false}, nil
	}
	if topic == "" {
		topic = "byz.chat.turn"
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("byz-chat"),
		kgo.ProducerBatchMaxBytes(1_000_000),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(2*time.Second),
		kgo.RecordRetries(3),
	)
	if err != nil {
		return nil, err
	}
	return &KafkaPublisher{client: client, topic: topic, enabled: true}, nil
}

func (p *KafkaPublisher) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

// PublishTurn sync-produces with a 2s timeout; logs and continues on failure.
func (p *KafkaPublisher) PublishTurn(ev TurnCreatedEvent) {
	if p == nil || !p.enabled || p.client == nil {
		return
	}
	b, err := json.Marshal(ev)
	if err != nil {
		log.Printf("kafka marshal turn: %v", err)
		return
	}
	key := ev.ConversationID
	if key == "" {
		key = ev.EventID
	}
	rec := &kgo.Record{Topic: p.topic, Key: []byte(key), Value: b}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	results := p.client.ProduceSync(ctx, rec)
	if err := results.FirstErr(); err != nil {
		log.Printf("kafka produce %s: %v", p.topic, err)
	}
}

func turnEvent(conv Conversation, turn Turn) TurnCreatedEvent {
	return TurnCreatedEvent{
		EventID:        turn.EventID,
		Type:           "turn.created",
		OccurredAt:     turn.CreatedAt.UTC().Format(time.RFC3339Nano),
		OrganizationID: conv.OrganizationID,
		TenantID:       conv.TenantID,
		UserID:         conv.UserID,
		ConversationID: conv.ID,
		TurnID:         turn.ID,
		Seq:            turn.Seq,
		Role:           turn.Role,
		Content:        turn.Content,
		Model:          turn.Model,
	}
}
