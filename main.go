package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MicahParks/keyfunc/v3"
)

const defaultSystem = "You are Grok helping operators of the Byzantine platform. Answer clearly and concisely. Conversation history is managed by byz-chat."

type app struct {
	store      *Store
	kafka      *KafkaPublisher
	envAPIKey  string
	envBaseURL string
	envModel   string
}

func main() {
	port := env("PORT", "8102")
	bind := env("BIND", "0.0.0.0")
	jwksURL := env("IAM_JWKS_URL", "https://iam.byzantineapp.dev/.well-known/jwks.json")
	dbURL := env("DB_URL", "postgres://db:db@127.0.0.1:5439/chat?sslmode=disable")
	encKey := env("ENCRYPTION_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	kafkaEnabled := envBool("KAFKA_ENABLED", true)
	kafkaBootstrap := env("KAFKA_BOOTSTRAP", "localhost:9092")
	kafkaTurnsTopic := env("KAFKA_TOPIC_TURNS", "byz.chat.turn")
	kafkaConversationsTopic := env("KAFKA_TOPIC_CONVERSATIONS", "byz.chat.conversation")

	enc, err := NewCredentialEncryption(encKey)
	if err != nil {
		log.Fatalf("encryption: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := OpenStore(ctx, dbURL, enc)
	if err != nil {
		log.Fatalf("db: %v", err)
	}
	defer store.Close()

	kafka, err := NewKafkaPublisher(splitCSV(kafkaBootstrap), kafkaEnabled, kafkaTurnsTopic, kafkaConversationsTopic)
	if err != nil {
		log.Fatalf("kafka: %v", err)
	}
	defer kafka.Close()

	a := &app{
		store:      store,
		kafka:      kafka,
		envAPIKey:  env("XAI_API_KEY", ""),
		envBaseURL: env("GROK_API_BASE", "https://api.x.ai/v1"),
		envModel:   env("GROK_MODEL", "grok-4.5"),
	}

	jwks, err := keyfunc.NewDefaultCtx(ctx, []string{jwksURL})
	if err != nil {
		log.Fatalf("jwks: %v", err)
	}

	logs := NewLogBuffer()
	teeStdLog(logs, "byz-chat")

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", withCORS(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	}))
	mux.HandleFunc("/actuator/health", withCORS(func(w http.ResponseWriter, r *http.Request) {
		status := http.StatusOK
		body := map[string]any{
			"status":      "UP",
			"envFallback": strings.TrimSpace(a.envAPIKey) != "",
			"kafka":       kafkaEnabled,
		}
		if err := a.store.Ping(r.Context()); err != nil {
			status = http.StatusServiceUnavailable
			body["status"] = "DOWN"
			body["detail"] = "database unreachable"
		} else if n, err := a.store.CountActive(r.Context()); err == nil {
			body["providerConfigs"] = n
		}
		writeJSON(w, status, body)
	}))

	mux.HandleFunc("/api/v1/conversations", withCORS(withJWT(jwks, a.handleConversations)))
	mux.HandleFunc("/api/v1/conversations/", withCORS(withJWT(jwks, a.handleConversationItem)))
	mux.HandleFunc("/api/v1/chat/ping", withCORS(withJWT(jwks, a.handlePing)))
	mux.HandleFunc("/api/v1/admin/chat-config", withCORS(withJWT(jwks, a.handleChatConfigCollection)))
	mux.HandleFunc("/api/v1/admin/chat-config/", withCORS(withJWT(jwks, a.handleChatConfigItem)))
	mux.HandleFunc("/api/v1/admin/db", withCORS(withJWT(jwks, a.handleAdminDB)))
	mux.HandleFunc("/api/v1/admin/db/", withCORS(withJWT(jwks, a.handleAdminDB)))

	mux.HandleFunc("/api/v1/admin/logs", withCORS(withJWT(jwks, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		lines := 200
		if v := r.URL.Query().Get("lines"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				lines = n
			}
		}
		writeJSON(w, http.StatusOK, logs.Tail(lines, r.URL.Query().Get("level")))
	})))

	addr := bind + ":" + port
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		log.Printf("byz-chat listening on http://%s kafka=%v turns=%s conversations=%s envFallback=%v",
			addr, kafkaEnabled, kafkaTurnsTopic, kafkaConversationsTopic, strings.TrimSpace(a.envAPIKey) != "")
		logs.Add("INFO", "byz-chat", "listening on "+addr, nil)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	log.Printf("shutdown")
}

func (a *app) handleConversations(w http.ResponseWriter, r *http.Request) {
	claims, ok := claimsFrom(r.Context())
	if !ok {
		writeProblem(w, http.StatusUnauthorized, "Unauthorized", "missing claims")
		return
	}
	userID := claims.OwnerUserID()
	if userID == "" {
		writeProblem(w, http.StatusForbidden, "Forbidden", "token missing user identity")
		return
	}

	switch r.Method {
	case http.MethodGet:
		list, err := a.store.ListConversations(r.Context(), claims.OrganizationID, userID)
		if err != nil {
			log.Printf("list conversations: %v", err)
			writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to list conversations")
			return
		}
		writeJSON(w, http.StatusOK, list)
	case http.MethodPost:
		var req struct {
			Title string `json:"title"`
		}
		if r.Body != nil {
			_ = json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req)
		}
		c, err := a.store.CreateConversation(r.Context(), claims.OrganizationID, claims.TenantID, userID, req.Title)
		if err != nil {
			log.Printf("create conversation: %v", err)
			writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to create conversation")
			return
		}
		a.kafka.PublishConversationCreated(conversationCreatedEvent(c))
		writeJSON(w, http.StatusCreated, c)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (a *app) handleConversationItem(w http.ResponseWriter, r *http.Request) {
	claims, ok := claimsFrom(r.Context())
	if !ok {
		writeProblem(w, http.StatusUnauthorized, "Unauthorized", "missing claims")
		return
	}
	userID := claims.OwnerUserID()
	if userID == "" {
		writeProblem(w, http.StatusForbidden, "Forbidden", "token missing user identity")
		return
	}

	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/conversations/")
	rest = strings.Trim(rest, "/")
	if rest == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "conversation id required")
		return
	}
	parts := strings.Split(rest, "/")
	id := parts[0]
	if len(parts) == 1 {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		detail, err := a.store.GetConversation(r.Context(), id, claims.OrganizationID, userID)
		if err != nil {
			if errors.Is(err, errNotFound) {
				writeProblem(w, http.StatusNotFound, "Not Found", "conversation not found")
				return
			}
			log.Printf("get conversation: %v", err)
			writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to load conversation")
			return
		}
		writeJSON(w, http.StatusOK, detail)
		return
	}
	if len(parts) == 2 && parts[1] == "turns" {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		a.handleAppendTurn(w, r, id, claims, userID)
		return
	}
	writeProblem(w, http.StatusNotFound, "Not Found", "unknown path")
}

func (a *app) handleAppendTurn(w http.ResponseWriter, r *http.Request, conversationID string, claims TokenClaims, userID string) {
	var req struct {
		Content string `json:"content"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "invalid JSON body")
		return
	}
	content := strings.TrimSpace(req.Content)
	if content == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "content required")
		return
	}

	grok, err := a.resolveClient(r)
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "Service Unavailable", err.Error())
		return
	}

	userTurn, conv, err := a.store.AppendTurn(r.Context(), conversationID, claims.OrganizationID, userID, "user", content, nil)
	if err != nil {
		if errors.Is(err, errNotFound) {
			writeProblem(w, http.StatusNotFound, "Not Found", "conversation not found")
			return
		}
		log.Printf("append user turn: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to store user turn")
		return
	}
	a.store.MaybeSetTitleFromFirstMessage(r.Context(), conversationID, content)
	a.kafka.PublishTurn(turnEvent(conv, userTurn))

	msgs, err := a.store.LoadWindowMessages(r.Context(), conversationID)
	if err != nil {
		log.Printf("load window: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to load conversation window")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 100*time.Second)
	defer cancel()
	out, err := grok.Chat(ctx, msgs)
	if err != nil {
		// Client abort / disconnect: persist a cancelled assistant stub so history stays consistent.
		if errors.Is(err, context.Canceled) || (errors.Is(err, context.DeadlineExceeded) && r.Context().Err() != nil) {
			writeCtx, writeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer writeCancel()
			cancelled := "[Response cancelled]"
			assistantTurn, conv, aerr := a.store.AppendTurn(writeCtx, conversationID, claims.OrganizationID, userID, "assistant", cancelled, nil)
			if aerr != nil {
				log.Printf("append cancelled assistant turn: %v", aerr)
				writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to store cancelled turn")
				return
			}
			a.kafka.PublishTurn(turnEvent(conv, assistantTurn))
			writeJSON(w, http.StatusOK, map[string]any{
				"userTurn":      userTurn,
				"assistantTurn": assistantTurn,
				"model":         "",
				"cancelled":     true,
			})
			return
		}
		log.Printf("grok chat: %v", err)
		writeProblem(w, http.StatusBadGateway, "Bad Gateway", err.Error())
		return
	}

	assistantContent := strings.TrimSpace(out.Message.Content)
	if assistantContent == "" {
		assistantContent = "(empty response)"
	}
	model := out.Model
	assistantTurn, conv, err := a.store.AppendTurn(r.Context(), conversationID, claims.OrganizationID, userID, "assistant", assistantContent, &model)
	if err != nil {
		log.Printf("append assistant turn: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to store assistant turn")
		return
	}
	a.kafka.PublishTurn(turnEvent(conv, assistantTurn))

	writeJSON(w, http.StatusOK, map[string]any{
		"userTurn":      userTurn,
		"assistantTurn": assistantTurn,
		"model":         model,
		"cancelled":     false,
	})
}

func (a *app) handlePing(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	grok, err := a.resolveClient(r)
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "Service Unavailable", err.Error())
		return
	}
	msgs := []ChatMessage{
		{Role: "system", Content: defaultSystem},
		{Role: "user", Content: "Reply with exactly: pong"},
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	out, err := grok.Chat(ctx, msgs)
	if err != nil {
		log.Printf("grok ping: %v", err)
		writeProblem(w, http.StatusBadGateway, "Bad Gateway", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"model":   out.Model,
		"message": out.Message,
	})
}

func (a *app) handleChatConfigCollection(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		list, err := a.store.List(r.Context())
		if err != nil {
			log.Printf("chat-config list: %v", err)
			writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to list configs")
			return
		}
		writeJSON(w, http.StatusOK, list)
	case http.MethodPost:
		var req ChatProviderRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeProblem(w, http.StatusBadRequest, "Bad Request", "invalid JSON body")
			return
		}
		view, err := a.store.Upsert(r.Context(), req)
		if err != nil {
			writeProblem(w, http.StatusBadRequest, "Bad Request", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, view)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (a *app) handleChatConfigItem(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/api/v1/admin/chat-config/")
	id = strings.Trim(id, "/")
	if id == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "id required")
		return
	}
	if err := a.store.Delete(r.Context(), id); err != nil {
		if errors.Is(err, errNotFound) {
			writeProblem(w, http.StatusNotFound, "Not Found", "config not found")
			return
		}
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "delete failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *app) resolveClient(r *http.Request) (*GrokClient, error) {
	claims, ok := claimsFrom(r.Context())
	if !ok {
		return nil, errors.New("missing claims")
	}
	creds, err := a.store.ResolveForOrg(r.Context(), claims.OrganizationID)
	if err == nil {
		return NewGrokClient(creds.APIKey, creds.BaseURL, creds.Model), nil
	}
	if !errors.Is(err, errNotFound) {
		log.Printf("resolve settings: %v", err)
	}
	if strings.TrimSpace(a.envAPIKey) != "" {
		return NewGrokClient(a.envAPIKey, a.envBaseURL, a.envModel), nil
	}
	return nil, errors.New("no chat provider configured for this organization — add one under Config → Chat Providers (or set XAI_API_KEY env fallback)")
}
