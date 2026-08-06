package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

type Run struct {
	ID               string          `json:"id"`
	ConversationID   string          `json:"conversationId"`
	UserTurnID       *string         `json:"userTurnId,omitempty"`
	OrganizationID   string          `json:"organizationId"`
	TenantID         *string         `json:"tenantId,omitempty"`
	UserID           string          `json:"userId"`
	Source           string          `json:"source"`
	Profile          string          `json:"profile"`
	Status           string          `json:"status"`
	ErrorText        *string         `json:"errorText,omitempty"`
	MaxSteps         int             `json:"maxSteps"`
	Policy           json.RawMessage `json:"policy,omitempty"`
	PromptTokens     int             `json:"promptTokens,omitempty"`
	CompletionTokens int             `json:"completionTokens,omitempty"`
	TotalTokens      int             `json:"totalTokens,omitempty"`
	ClaimedAt        *time.Time      `json:"claimedAt,omitempty"`
	StartedAt        *time.Time      `json:"startedAt,omitempty"`
	CompletedAt      *time.Time      `json:"completedAt,omitempty"`
	CreatedAt        time.Time       `json:"createdAt"`
	UpdatedAt        time.Time       `json:"updatedAt"`
}

func (s *Store) migrateRuns(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS chat.runs (
    id               UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id  UUID         NOT NULL REFERENCES chat.conversations(id) ON DELETE CASCADE,
    user_turn_id     UUID         NULL REFERENCES chat.turns(id) ON DELETE SET NULL,
    organization_id  UUID         NOT NULL,
    tenant_id        UUID         NULL,
    user_id          UUID         NOT NULL,
    source           VARCHAR(32)  NOT NULL DEFAULT 'chat',
    profile          VARCHAR(64)  NOT NULL DEFAULT 'chat-assistant',
    status           VARCHAR(32)  NOT NULL DEFAULT 'queued',
    error_text       TEXT         NULL,
    max_steps        INT          NOT NULL DEFAULT 8,
    policy_json      JSONB        NOT NULL DEFAULT '{}'::jsonb,
    claimed_at       TIMESTAMPTZ  NULL,
    started_at       TIMESTAMPTZ  NULL,
    completed_at     TIMESTAMPTZ  NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_chat_runs_conv_status ON chat.runs(conversation_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_chat_runs_status ON chat.runs(status, created_at);

CREATE TABLE IF NOT EXISTS chat.run_steps (
    id           UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id       UUID         NOT NULL REFERENCES chat.runs(id) ON DELETE CASCADE,
    seq          INT          NOT NULL,
    kind         VARCHAR(64)  NOT NULL,
    payload_json JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_chat_run_steps_run ON chat.run_steps(run_id, seq);
ALTER TABLE chat.runs ADD COLUMN IF NOT EXISTS prompt_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE chat.runs ADD COLUMN IF NOT EXISTS completion_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE chat.runs ADD COLUMN IF NOT EXISTS total_tokens INT NOT NULL DEFAULT 0;
`)
	return err
}

func (s *Store) CreateRun(ctx context.Context, conversationID, orgID, tenantID, userID, userTurnID, source, profile string, maxSteps int) (Run, error) {
	if maxSteps <= 0 {
		maxSteps = 8
	}
	if strings.TrimSpace(source) == "" {
		source = "chat"
	}
	if strings.TrimSpace(profile) == "" {
		profile = "chat-assistant"
	}
	row := s.db.QueryRowContext(ctx, `
INSERT INTO chat.runs (
  conversation_id, user_turn_id, organization_id, tenant_id, user_id, source, profile, status, max_steps, policy_json
) VALUES (
  $1::uuid,
  NULLIF($2, '')::uuid,
  $3::uuid,
  NULLIF($4, '')::uuid,
  $5::uuid,
  $6, $7, 'queued', $8, '{}'::jsonb
)
RETURNING id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json,
  COALESCE(prompt_tokens,0), COALESCE(completion_tokens,0), COALESCE(total_tokens,0),
  claimed_at, started_at, completed_at, created_at, updated_at`,
		conversationID, userTurnID, orgID, tenantID, userID, source, profile, maxSteps,
	)
	return scanRun(row)
}

func (s *Store) GetRun(ctx context.Context, runID string) (Run, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json,
  COALESCE(prompt_tokens,0), COALESCE(completion_tokens,0), COALESCE(total_tokens,0),
  claimed_at, started_at, completed_at, created_at, updated_at
FROM chat.runs WHERE id = $1::uuid`, runID)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, errNotFound
	}
	return r, err
}

func (s *Store) CancelRun(ctx context.Context, runID, orgID, userID string) (Run, error) {
	row := s.db.QueryRowContext(ctx, `
UPDATE chat.runs
SET status = 'cancelled', completed_at = COALESCE(completed_at, now()), updated_at = now(),
    error_text = COALESCE(error_text, 'cancelled by user')
WHERE id = $1::uuid
  AND organization_id = $2::uuid
  AND user_id = $3::uuid
  AND status IN ('queued', 'running')
RETURNING id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json,
  COALESCE(prompt_tokens,0), COALESCE(completion_tokens,0), COALESCE(total_tokens,0),
  claimed_at, started_at, completed_at, created_at, updated_at`,
		runID, orgID, userID,
	)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		// Already terminal or missing — return current row if owned.
		cur, gerr := s.GetRun(ctx, runID)
		if gerr != nil {
			return Run{}, gerr
		}
		if cur.OrganizationID != orgID || cur.UserID != userID {
			return Run{}, errNotFound
		}
		return cur, nil
	}
	return r, err
}

func (s *Store) LatestRunForConversation(ctx context.Context, conversationID string) (Run, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json,
  COALESCE(prompt_tokens,0), COALESCE(completion_tokens,0), COALESCE(total_tokens,0),
  claimed_at, started_at, completed_at, created_at, updated_at
FROM chat.runs
WHERE conversation_id = $1::uuid
ORDER BY created_at DESC
LIMIT 1`, conversationID)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, errNotFound
	}
	return r, err
}

func (s *Store) ListTurnsAfterSeq(ctx context.Context, conversationID string, afterSeq int) ([]Turn, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id::text, conversation_id::text, seq, role, content, model, token_estimate,
  COALESCE(prompt_tokens, 0), COALESCE(completion_tokens, 0), event_id::text, created_at
FROM chat.turns
WHERE conversation_id = $1::uuid AND seq > $2
ORDER BY seq ASC`, conversationID, afterSeq)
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

func scanRun(row scannable) (Run, error) {
	var r Run
	var userTurn, tenant, errText sql.NullString
	var claimed, started, completed sql.NullTime
	var policy []byte
	err := row.Scan(
		&r.ID, &r.ConversationID, &userTurn, &r.OrganizationID, &tenant, &r.UserID,
		&r.Source, &r.Profile, &r.Status, &errText, &r.MaxSteps, &policy,
		&r.PromptTokens, &r.CompletionTokens, &r.TotalTokens,
		&claimed, &started, &completed, &r.CreatedAt, &r.UpdatedAt,
	)
	if err != nil {
		return Run{}, err
	}
	if userTurn.Valid && userTurn.String != "" {
		u := userTurn.String
		r.UserTurnID = &u
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		r.TenantID = &t
	}
	if errText.Valid && errText.String != "" {
		e := errText.String
		r.ErrorText = &e
	}
	if len(policy) > 0 {
		r.Policy = json.RawMessage(policy)
	}
	if claimed.Valid {
		t := claimed.Time
		r.ClaimedAt = &t
	}
	if started.Valid {
		t := started.Time
		r.StartedAt = &t
	}
	if completed.Valid {
		t := completed.Time
		r.CompletedAt = &t
	}
	return r, nil
}
