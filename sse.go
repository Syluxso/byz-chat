package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"
)

// GET /api/v1/conversations/{id}/events?afterSeq=N
// SSE stream of turn.created / run.updated for this conversation (DB poll).
func (a *app) handleConversationEvents(w http.ResponseWriter, r *http.Request, conversationID string, claims TokenClaims, userID string) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if _, err := a.store.getConversationOwned(r.Context(), conversationID, claims.OrganizationID, userID); err != nil {
		if errors.Is(err, errNotFound) {
			writeProblem(w, http.StatusNotFound, "Not Found", "conversation not found")
			return
		}
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to load conversation")
		return
	}

	afterSeq := 0
	if v := r.URL.Query().Get("afterSeq"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			afterSeq = n
		}
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	writeSSE := func(event string, payload any) {
		b, err := json.Marshal(payload)
		if err != nil {
			return
		}
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		flusher.Flush()
	}

	writeSSE("ready", map[string]any{
		"conversationId": conversationID,
		"afterSeq":       afterSeq,
	})

	ticker := time.NewTicker(750 * time.Millisecond)
	defer ticker.Stop()
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()

	lastRunStatus := ""
	lastRunID := ""

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			_, _ = fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		case <-ticker.C:
			turns, err := a.store.ListTurnsAfterSeq(r.Context(), conversationID, afterSeq)
			if err != nil {
				log.Printf("sse turns conversation=%s: %v", conversationID, err)
				continue
			}
			for _, t := range turns {
				writeSSE("turn.created", t)
				if t.Seq > afterSeq {
					afterSeq = t.Seq
				}
			}
			run, err := a.store.LatestRunForConversation(r.Context(), conversationID)
			if err != nil {
				if !errors.Is(err, errNotFound) {
					log.Printf("sse run conversation=%s: %v", conversationID, err)
				}
				continue
			}
			if run.ID != lastRunID || run.Status != lastRunStatus {
				lastRunID = run.ID
				lastRunStatus = run.Status
				writeSSE("run.updated", run)
			}
		}
	}
}
