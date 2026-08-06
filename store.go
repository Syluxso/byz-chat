package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var errNotFound = errors.New("not found")

const maxWindowTurns = 100

type ChatProviderRow struct {
	ID             string
	OrganizationID string
	Provider       string
	Encrypted      string
	Active         bool
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type ChatProviderView struct {
	ID             string    `json:"id"`
	OrganizationID string    `json:"organizationId"`
	Provider       string    `json:"provider"`
	KeyHint        string    `json:"keyHint"`
	BaseURLHint    string    `json:"baseUrlHint,omitempty"`
	ModelHint      string    `json:"modelHint,omitempty"`
	Active         bool      `json:"active"`
	CreatedAt      time.Time `json:"createdAt"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

type ChatProviderRequest struct {
	OrganizationID string            `json:"organizationId"`
	Provider       string            `json:"provider"`
	Credentials    map[string]string `json:"credentials"`
}

type ResolvedChatCreds struct {
	Provider string
	APIKey   string
	BaseURL  string
	Model    string
	Source   string // "settings" | "env"
}

type Conversation struct {
	ID              string    `json:"id"`
	OrganizationID  string    `json:"organizationId"`
	TenantID        *string   `json:"tenantId,omitempty"`
	UserID          string    `json:"userId"`
	Title           string    `json:"title"`
	Status          string    `json:"status"`
	ActiveContextID *string   `json:"activeContextId,omitempty"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

type Turn struct {
	ID               string    `json:"id"`
	ConversationID   string    `json:"conversationId"`
	Seq              int       `json:"seq"`
	Role             string    `json:"role"`
	Content          string    `json:"content"`
	Model            *string   `json:"model,omitempty"`
	TokenEstimate    int       `json:"tokenEstimate"`
	PromptTokens     int       `json:"promptTokens,omitempty"`
	CompletionTokens int       `json:"completionTokens,omitempty"`
	EventID          string    `json:"eventId"`
	CreatedAt        time.Time `json:"createdAt"`
}

type ContextSnapshot struct {
	ID               string    `json:"id"`
	ConversationID   string    `json:"conversationId"`
	Version          int       `json:"version"`
	SummaryText      string    `json:"summaryText"`
	CoversThroughSeq int       `json:"coversThroughSeq"`
	TokenEstimate    int       `json:"tokenEstimate"`
	Model            *string   `json:"model,omitempty"`
	EventID          string    `json:"eventId"`
	CreatedAt        time.Time `json:"createdAt"`
}

type ConversationDetail struct {
	Conversation
	ActiveContext *ContextSnapshot `json:"activeContext,omitempty"`
	Turns         []Turn           `json:"turns"`
}

type Store struct {
	db  *sql.DB
	enc *CredentialEncryption
}

func OpenStore(ctx context.Context, dbURL string, enc *CredentialEncryption) (*Store, error) {
	if strings.TrimSpace(dbURL) == "" {
		return nil, fmt.Errorf("DB_URL required")
	}
	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(time.Hour)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("db ping: %w", err)
	}
	s := &Store{db: db, enc: enc}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE SCHEMA IF NOT EXISTS chat;
CREATE TABLE IF NOT EXISTS chat.chat_provider_configs (
    id                    UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id       UUID         NOT NULL UNIQUE,
    provider              VARCHAR(50)  NOT NULL,
    credentials_encrypted TEXT         NOT NULL,
    active                BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at            TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_chat_cfg_org ON chat.chat_provider_configs(organization_id);

CREATE TABLE IF NOT EXISTS chat.conversations (
    id              UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id UUID         NOT NULL,
    tenant_id       UUID         NULL,
    user_id         UUID         NOT NULL,
    title           TEXT         NOT NULL DEFAULT '',
    status          VARCHAR(32)  NOT NULL DEFAULT 'active',
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_chat_conv_user ON chat.conversations(organization_id, user_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS chat.turns (
    id               UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id  UUID         NOT NULL REFERENCES chat.conversations(id) ON DELETE CASCADE,
    seq              INT          NOT NULL,
    role             VARCHAR(32)  NOT NULL,
    content          TEXT         NOT NULL,
    model            TEXT         NULL,
    event_id         UUID         NOT NULL UNIQUE,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (conversation_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_chat_turns_conv ON chat.turns(conversation_id, seq);

CREATE TABLE IF NOT EXISTS chat.contexts (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id     UUID         NOT NULL REFERENCES chat.conversations(id) ON DELETE CASCADE,
    version             INT          NOT NULL,
    summary_text        TEXT         NOT NULL,
    covers_through_seq  INT          NOT NULL,
    token_estimate      INT          NOT NULL DEFAULT 0,
    model               TEXT         NULL,
    event_id            UUID         NOT NULL UNIQUE,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (conversation_id, version)
);
CREATE INDEX IF NOT EXISTS idx_chat_contexts_conv ON chat.contexts(conversation_id, version DESC);

ALTER TABLE chat.conversations
    ADD COLUMN IF NOT EXISTS active_context_id UUID NULL REFERENCES chat.contexts(id) ON DELETE SET NULL;
ALTER TABLE chat.turns
    ADD COLUMN IF NOT EXISTS token_estimate INT NOT NULL DEFAULT 0;
ALTER TABLE chat.turns
    ADD COLUMN IF NOT EXISTS prompt_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE chat.turns
    ADD COLUMN IF NOT EXISTS completion_tokens INT NOT NULL DEFAULT 0;
`)
	if err != nil {
		return err
	}
	return s.migrateRuns(ctx)
}

// --- provider config (moved from byz-rag) ---

func (s *Store) List(ctx context.Context) ([]ChatProviderView, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id::text, organization_id::text, provider, credentials_encrypted, active, created_at, updated_at
FROM chat.chat_provider_configs
ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ChatProviderView, 0)
	for rows.Next() {
		var r ChatProviderRow
		if err := rows.Scan(&r.ID, &r.OrganizationID, &r.Provider, &r.Encrypted, &r.Active, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, s.toView(r))
	}
	return out, rows.Err()
}

func (s *Store) Upsert(ctx context.Context, req ChatProviderRequest) (ChatProviderView, error) {
	orgID := strings.TrimSpace(req.OrganizationID)
	provider := strings.ToLower(strings.TrimSpace(req.Provider))
	if orgID == "" {
		return ChatProviderView{}, fmt.Errorf("organizationId required")
	}
	if provider == "" {
		return ChatProviderView{}, fmt.Errorf("provider required")
	}
	if provider != "xai" {
		return ChatProviderView{}, fmt.Errorf("unsupported provider %q", provider)
	}
	creds := map[string]string{}
	for k, v := range req.Credentials {
		if strings.TrimSpace(v) != "" {
			creds[k] = strings.TrimSpace(v)
		}
	}

	existing, err := s.findByOrg(ctx, orgID)
	if err != nil && !errors.Is(err, errNotFound) {
		return ChatProviderView{}, err
	}
	if existing != nil {
		stored, derr := s.decryptMap(existing.Encrypted)
		if derr == nil {
			if creds["apiKey"] == "" {
				creds["apiKey"] = stored["apiKey"]
			}
			if creds["baseUrl"] == "" && stored["baseUrl"] != "" {
				creds["baseUrl"] = stored["baseUrl"]
			}
			if creds["model"] == "" && stored["model"] != "" {
				creds["model"] = stored["model"]
			}
		}
	}
	if creds["apiKey"] == "" {
		return ChatProviderView{}, fmt.Errorf("apiKey required")
	}
	if creds["baseUrl"] == "" {
		creds["baseUrl"] = "https://api.x.ai/v1"
	}
	if creds["model"] == "" {
		creds["model"] = "grok-4.5"
	}

	encJSON, err := json.Marshal(creds)
	if err != nil {
		return ChatProviderView{}, err
	}
	encrypted, err := s.enc.Encrypt(string(encJSON))
	if err != nil {
		return ChatProviderView{}, err
	}

	var row ChatProviderRow
	if existing != nil {
		err = s.db.QueryRowContext(ctx, `
UPDATE chat.chat_provider_configs
SET provider = $2, credentials_encrypted = $3, active = TRUE, updated_at = now()
WHERE organization_id = $1::uuid
RETURNING id::text, organization_id::text, provider, credentials_encrypted, active, created_at, updated_at`,
			orgID, provider, encrypted,
		).Scan(&row.ID, &row.OrganizationID, &row.Provider, &row.Encrypted, &row.Active, &row.CreatedAt, &row.UpdatedAt)
	} else {
		err = s.db.QueryRowContext(ctx, `
INSERT INTO chat.chat_provider_configs (organization_id, provider, credentials_encrypted)
VALUES ($1::uuid, $2, $3)
RETURNING id::text, organization_id::text, provider, credentials_encrypted, active, created_at, updated_at`,
			orgID, provider, encrypted,
		).Scan(&row.ID, &row.OrganizationID, &row.Provider, &row.Encrypted, &row.Active, &row.CreatedAt, &row.UpdatedAt)
	}
	if err != nil {
		return ChatProviderView{}, err
	}
	return s.toView(row), nil
}

func (s *Store) Delete(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM chat.chat_provider_configs WHERE id = $1::uuid`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errNotFound
	}
	return nil
}

func (s *Store) ResolveForOrg(ctx context.Context, orgID string) (ResolvedChatCreds, error) {
	row, err := s.findByOrg(ctx, orgID)
	if err != nil {
		return ResolvedChatCreds{}, err
	}
	if !row.Active {
		return ResolvedChatCreds{}, errNotFound
	}
	creds, err := s.decryptMap(row.Encrypted)
	if err != nil {
		return ResolvedChatCreds{}, err
	}
	apiKey := strings.TrimSpace(creds["apiKey"])
	if apiKey == "" {
		return ResolvedChatCreds{}, fmt.Errorf("stored apiKey empty")
	}
	base := strings.TrimSpace(creds["baseUrl"])
	if base == "" {
		base = "https://api.x.ai/v1"
	}
	model := strings.TrimSpace(creds["model"])
	if model == "" {
		model = "grok-4.5"
	}
	return ResolvedChatCreds{
		Provider: row.Provider,
		APIKey:   apiKey,
		BaseURL:  base,
		Model:    model,
		Source:   "settings",
	}, nil
}

func (s *Store) CountActive(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM chat.chat_provider_configs WHERE active = TRUE`).Scan(&n)
	return n, err
}

func (s *Store) findByOrg(ctx context.Context, orgID string) (*ChatProviderRow, error) {
	var r ChatProviderRow
	err := s.db.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, provider, credentials_encrypted, active, created_at, updated_at
FROM chat.chat_provider_configs
WHERE organization_id = $1::uuid`, orgID,
	).Scan(&r.ID, &r.OrganizationID, &r.Provider, &r.Encrypted, &r.Active, &r.CreatedAt, &r.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Store) decryptMap(encrypted string) (map[string]string, error) {
	plain, err := s.enc.Decrypt(encrypted)
	if err != nil {
		return nil, err
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(plain), &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]string{}
	}
	return m, nil
}

func (s *Store) toView(r ChatProviderRow) ChatProviderView {
	creds, _ := s.decryptMap(r.Encrypted)
	apiKey := creds["apiKey"]
	hint := "****"
	if len(apiKey) >= 4 {
		hint = "..." + apiKey[len(apiKey)-4:]
	}
	return ChatProviderView{
		ID:             r.ID,
		OrganizationID: r.OrganizationID,
		Provider:       r.Provider,
		KeyHint:        hint,
		BaseURLHint:    creds["baseUrl"],
		ModelHint:      creds["model"],
		Active:         r.Active,
		CreatedAt:      r.CreatedAt,
		UpdatedAt:      r.UpdatedAt,
	}
}

// --- conversations / turns ---

func (s *Store) CreateConversation(ctx context.Context, orgID, tenantID, userID, title string) (Conversation, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		title = "New conversation"
	}
	row := s.db.QueryRowContext(ctx, `
INSERT INTO chat.conversations (organization_id, tenant_id, user_id, title)
VALUES (
  $1::uuid,
  NULLIF($2, '')::uuid,
  $3::uuid,
  $4
)
RETURNING id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text, created_at, updated_at`,
		orgID, tenantID, userID, title,
	)
	return scanConversation(row)
}

func (s *Store) ListConversations(ctx context.Context, orgID, userID string) ([]Conversation, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text, created_at, updated_at
FROM chat.conversations
WHERE organization_id = $1::uuid AND user_id = $2::uuid
ORDER BY updated_at DESC
LIMIT 100`, orgID, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Conversation, 0)
	for rows.Next() {
		c, err := scanConversation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) GetConversation(ctx context.Context, id, orgID, userID string) (ConversationDetail, error) {
	c, err := s.getConversationOwned(ctx, id, orgID, userID)
	if err != nil {
		return ConversationDetail{}, err
	}
	turns, err := s.listTurns(ctx, id, 0)
	if err != nil {
		return ConversationDetail{}, err
	}
	detail := ConversationDetail{Conversation: c, Turns: turns}
	if c.ActiveContextID != nil {
		snap, err := s.getContext(ctx, *c.ActiveContextID)
		if err == nil {
			detail.ActiveContext = &snap
		}
	}
	return detail, nil
}

func (s *Store) getConversationOwned(ctx context.Context, id, orgID, userID string) (Conversation, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text, created_at, updated_at
FROM chat.conversations
WHERE id = $1::uuid AND organization_id = $2::uuid AND user_id = $3::uuid`,
		id, orgID, userID)
	c, err := scanConversation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Conversation{}, errNotFound
	}
	return c, err
}

type scannable interface {
	Scan(dest ...any) error
}

func scanConversation(row scannable) (Conversation, error) {
	var c Conversation
	var tenant sql.NullString
	var activeCtx sql.NullString
	err := row.Scan(&c.ID, &c.OrganizationID, &tenant, &c.UserID, &c.Title, &c.Status, &activeCtx, &c.CreatedAt, &c.UpdatedAt)
	if err != nil {
		return Conversation{}, err
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		c.TenantID = &t
	}
	if activeCtx.Valid && activeCtx.String != "" {
		a := activeCtx.String
		c.ActiveContextID = &a
	}
	return c, nil
}

func (s *Store) listTurns(ctx context.Context, conversationID string, limit int) ([]Turn, error) {
	q := `
SELECT id::text, conversation_id::text, seq, role, content, model, token_estimate,
  COALESCE(prompt_tokens, 0), COALESCE(completion_tokens, 0), event_id::text, created_at
FROM chat.turns
WHERE conversation_id = $1::uuid
ORDER BY seq ASC`
	args := []any{conversationID}
	if limit > 0 {
		q = `
SELECT id::text, conversation_id::text, seq, role, content, model, token_estimate,
  COALESCE(prompt_tokens, 0), COALESCE(completion_tokens, 0), event_id::text, created_at
FROM (
  SELECT id, conversation_id, seq, role, content, model, token_estimate, prompt_tokens, completion_tokens, event_id, created_at
  FROM chat.turns
  WHERE conversation_id = $1::uuid
  ORDER BY seq DESC
  LIMIT $2
) t
ORDER BY seq ASC`
		args = append(args, limit)
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Turn, 0)
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func scanTurn(row scannable) (Turn, error) {
	var t Turn
	var model sql.NullString
	err := row.Scan(&t.ID, &t.ConversationID, &t.Seq, &t.Role, &t.Content, &model, &t.TokenEstimate,
		&t.PromptTokens, &t.CompletionTokens, &t.EventID, &t.CreatedAt)
	if err != nil {
		return Turn{}, err
	}
	if model.Valid && model.String != "" {
		m := model.String
		t.Model = &m
	}
	return t, nil
}

func (s *Store) getContext(ctx context.Context, id string) (ContextSnapshot, error) {
	var snap ContextSnapshot
	var model sql.NullString
	err := s.db.QueryRowContext(ctx, `
SELECT id::text, conversation_id::text, version, summary_text, covers_through_seq, token_estimate, model, event_id::text, created_at
FROM chat.contexts WHERE id = $1::uuid`, id,
	).Scan(&snap.ID, &snap.ConversationID, &snap.Version, &snap.SummaryText, &snap.CoversThroughSeq,
		&snap.TokenEstimate, &model, &snap.EventID, &snap.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ContextSnapshot{}, errNotFound
	}
	if err != nil {
		return ContextSnapshot{}, err
	}
	if model.Valid && model.String != "" {
		m := model.String
		snap.Model = &m
	}
	return snap, nil
}

func (s *Store) AppendTurn(ctx context.Context, conversationID, orgID, userID, role, content string, model *string) (Turn, Conversation, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Turn{}, Conversation{}, err
	}
	defer func() { _ = tx.Rollback() }()

	row := tx.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text, created_at, updated_at
FROM chat.conversations
WHERE id = $1::uuid AND organization_id = $2::uuid AND user_id = $3::uuid
FOR UPDATE`,
		conversationID, orgID, userID,
	)
	c, err := scanConversation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Turn{}, Conversation{}, errNotFound
	}
	if err != nil {
		return Turn{}, Conversation{}, err
	}

	var nextSeq int
	err = tx.QueryRowContext(ctx, `
SELECT COALESCE(MAX(seq), 0) + 1 FROM chat.turns WHERE conversation_id = $1::uuid`,
		conversationID,
	).Scan(&nextSeq)
	if err != nil {
		return Turn{}, Conversation{}, err
	}

	eventID := uuid.NewString()
	tokenEst := EstimateTokens(content)
	var modelArg any
	if model != nil && strings.TrimSpace(*model) != "" {
		modelArg = strings.TrimSpace(*model)
	}

	var t Turn
	var modelOut sql.NullString
	err = tx.QueryRowContext(ctx, `
INSERT INTO chat.turns (conversation_id, seq, role, content, model, token_estimate, event_id)
VALUES ($1::uuid, $2, $3, $4, $5, $6, $7::uuid)
RETURNING id::text, conversation_id::text, seq, role, content, model, token_estimate, event_id::text, created_at`,
		conversationID, nextSeq, role, content, modelArg, tokenEst, eventID,
	).Scan(&t.ID, &t.ConversationID, &t.Seq, &t.Role, &t.Content, &modelOut, &t.TokenEstimate, &t.EventID, &t.CreatedAt)
	if err != nil {
		return Turn{}, Conversation{}, err
	}
	if modelOut.Valid && modelOut.String != "" {
		m := modelOut.String
		t.Model = &m
	}

	err = tx.QueryRowContext(ctx, `
UPDATE chat.conversations SET updated_at = now() WHERE id = $1::uuid
RETURNING updated_at`, conversationID,
	).Scan(&c.UpdatedAt)
	if err != nil {
		return Turn{}, Conversation{}, err
	}

	if err := tx.Commit(); err != nil {
		return Turn{}, Conversation{}, err
	}
	return t, c, nil
}

func (s *Store) LoadWindowMessages(ctx context.Context, conversationID string) ([]ChatMessage, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text, created_at, updated_at
FROM chat.conversations WHERE id = $1::uuid`, conversationID)
	c, err := scanConversation(row)
	if err != nil {
		return nil, err
	}

	msgs := make([]ChatMessage, 0, 16)
	msgs = append(msgs, ChatMessage{Role: "system", Content: defaultSystem})

	coversThrough := 0
	if c.ActiveContextID != nil {
		snap, err := s.getContext(ctx, *c.ActiveContextID)
		if err == nil && strings.TrimSpace(snap.SummaryText) != "" {
			coversThrough = snap.CoversThroughSeq
			msgs = append(msgs, ChatMessage{
				Role:    "system",
				Content: "Conversation context summary (compacted earlier turns):\n" + snap.SummaryText,
			})
		}
	}

	// Tail after compaction coverage, capped for safety.
	q := `
SELECT id::text, conversation_id::text, seq, role, content, model, token_estimate, event_id::text, created_at
FROM chat.turns
WHERE conversation_id = $1::uuid AND seq > $2
ORDER BY seq ASC
LIMIT $3`
	rows, err := s.db.QueryContext(ctx, q, conversationID, coversThrough, maxWindowTurns)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		t, err := scanTurn(rows)
		if err != nil {
			return nil, err
		}
		role := t.Role
		if role != "user" && role != "assistant" && role != "system" {
			role = "user"
		}
		msgs = append(msgs, ChatMessage{Role: role, Content: t.Content})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return msgs, nil
}
