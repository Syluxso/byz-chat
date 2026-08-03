package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"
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
	TokenEstimate  int     `json:"tokenEstimate"`
}

type ConversationCreatedEvent struct {
	EventID        string  `json:"eventId"`
	Type           string  `json:"type"`
	OccurredAt     string  `json:"occurredAt"`
	OrganizationID string  `json:"organizationId"`
	TenantID       *string `json:"tenantId"`
	UserID         string  `json:"userId"`
	ConversationID string  `json:"conversationId"`
	Title          string  `json:"title"`
	Status         string  `json:"status"`
}

type RunRequestedEvent struct {
	EventID        string  `json:"eventId"`
	Type           string  `json:"type"`
	OccurredAt     string  `json:"occurredAt"`
	OrganizationID string  `json:"organizationId"`
	TenantID       *string `json:"tenantId"`
	UserID         string  `json:"userId"`
	ConversationID string  `json:"conversationId"`
	RunID          string  `json:"runId"`
	UserTurnID     *string `json:"userTurnId,omitempty"`
	Source         string  `json:"source"`
	Profile        string  `json:"profile"`
	MaxSteps       int     `json:"maxSteps"`
}

type KafkaPublisher struct {
	client             *kgo.Client
	turnsTopic         string
	conversationsTopic string
	runsTopic          string
	enabled            bool
}

func NewKafkaPublisher(brokers []string, enabled bool, turnsTopic, conversationsTopic, runsTopic string) (*KafkaPublisher, error) {
	if !enabled {
		return &KafkaPublisher{enabled: false}, nil
	}
	if turnsTopic == "" {
		turnsTopic = "byz.chat.turn"
	}
	if conversationsTopic == "" {
		conversationsTopic = "byz.chat.conversation"
	}
	if runsTopic == "" {
		runsTopic = "byz.chat.run"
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
	return &KafkaPublisher{
		client:             client,
		turnsTopic:         turnsTopic,
		conversationsTopic: conversationsTopic,
		runsTopic:          runsTopic,
		enabled:            true,
	}, nil
}

func (p *KafkaPublisher) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

func (p *KafkaPublisher) produce(topic, key string, value any) {
	if p == nil || !p.enabled || p.client == nil {
		return
	}
	b, err := json.Marshal(value)
	if err != nil {
		log.Printf("kafka marshal %s: %v", topic, err)
		return
	}
	if key == "" {
		key = uuid.NewString()
	}
	rec := &kgo.Record{Topic: topic, Key: []byte(key), Value: b}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		log.Printf("kafka produce %s: %v", topic, err)
	}
}

// PublishTurn sync-produces with a 2s timeout; logs and continues on failure.
func (p *KafkaPublisher) PublishTurn(ev TurnCreatedEvent) {
	p.produce(p.turnsTopic, ev.ConversationID, ev)
}

// PublishConversationCreated emits conversation.created after DB insert.
func (p *KafkaPublisher) PublishConversationCreated(ev ConversationCreatedEvent) {
	p.produce(p.conversationsTopic, ev.ConversationID, ev)
}

func (p *KafkaPublisher) PublishRunRequested(ev RunRequestedEvent) {
	p.produce(p.runsTopic, ev.ConversationID, ev)
}

func runRequestedEvent(run Run) RunRequestedEvent {
	return RunRequestedEvent{
		EventID:        uuid.NewString(),
		Type:           "run.requested",
		OccurredAt:     run.CreatedAt.UTC().Format(time.RFC3339Nano),
		OrganizationID: run.OrganizationID,
		TenantID:       run.TenantID,
		UserID:         run.UserID,
		ConversationID: run.ConversationID,
		RunID:          run.ID,
		UserTurnID:     run.UserTurnID,
		Source:         run.Source,
		Profile:        run.Profile,
		MaxSteps:       run.MaxSteps,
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
		TokenEstimate:  turn.TokenEstimate,
	}
}

func conversationCreatedEvent(c Conversation) ConversationCreatedEvent {
	return ConversationCreatedEvent{
		EventID:        uuid.NewString(),
		Type:           "conversation.created",
		OccurredAt:     c.CreatedAt.UTC().Format(time.RFC3339Nano),
		OrganizationID: c.OrganizationID,
		TenantID:       c.TenantID,
		UserID:         c.UserID,
		ConversationID: c.ID,
		Title:          c.Title,
		Status:         c.Status,
	}
}
