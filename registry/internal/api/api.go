package api

import (
	"agentbus/registry/internal/config"
	"agentbus/registry/internal/natsx"
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/s3x"
	"agentbus/registry/internal/store"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type M = map[string]any
type Problem struct {
	Status       int
	Code, Detail string
}

func (e *Problem) Error() string                    { return e.Code + ": " + e.Detail }
func problem(status int, code, detail string) error { return &Problem{status, code, detail} }
func text(m M, k string) string                     { v, _ := m[k].(string); return v }
func num(m M, k string, d int) int {
	v, ok := m[k].(float64)
	if !ok {
		return d
	}
	return int(v)
}
func jsonBytes(v any) []byte { b, _ := json.Marshal(v); return b }
func list(m M, k string) []any {
	v, _ := m[k].([]any)
	if v == nil {
		return []any{}
	}
	return v
}
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

type Server struct {
	DB     *pgxpool.Pool
	S3     *s3x.Store
	Bus    *natsx.Bus
	Config config.Config
}
type Request struct {
	Ctx                  context.Context
	Tx                   pgx.Tx
	HTTP                 *http.Request
	Body                 M
	Agent, Role, Project string
	Admin                bool
	Member               M
}
type Handler func(*Request) (any, int, error)

func (s *Server) Router() http.Handler {
	r := chi.NewRouter()
	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, M{"status": "ok"}) })
	r.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, c := context.WithTimeout(r.Context(), 3*time.Second)
		defer c()
		if s.DB.Ping(ctx) != nil || !s.Bus.Conn.IsConnected() || s.S3.Ready(ctx) != nil {
			respond(w, 503, M{"status": "unavailable"})
			return
		}
		respond(w, 200, M{"status": "ready"})
	})
	r.Get("/metrics", s.metrics)
	add := func(method, path, permission string, h Handler) {
		r.MethodFunc(method, "/v1"+path, s.wrap(permission, h))
	}
	add("POST", "/projects", "admin", s.createProject)
	add("GET", "/projects/{pid}", "doc.read", s.project)
	add("PATCH", "/projects/{pid}", "project.admin", s.patchProject)
	add("GET", "/projects/{pid}/directory", "doc.read", s.directory)
	add("POST", "/agents", "admin", s.createAgent)
	add("GET", "/agents/{aid}", "", s.agent)
	add("POST", "/agents/{aid}/heartbeat", "", s.heartbeat)
	add("PUT", "/roles/{role}", "admin", s.putRole)
	add("GET", "/roles/{role}", "", s.role)
	add("PUT", "/projects/{pid}/members/{aid}", "project.admin", s.putMember)
	add("GET", "/projects/{pid}/members/me", "doc.read", s.me)
	add("GET", "/projects/{pid}/members", "doc.read", s.members)
	add("POST", "/projects/{pid}/requirements", "task.create", s.requirement)
	add("POST", "/projects/{pid}/tasks", "task.create", s.createTask)
	add("GET", "/projects/{pid}/tasks/{tid}", "doc.read", s.task)
	add("POST", "/projects/{pid}/tasks/{tid}/attempts", "task.execute", s.attempt)
	for _, action := range []string{"progress", "complete", "fail", "recheck", "session"} {
		add("POST", "/projects/{pid}/tasks/{tid}/attempts/{attempt}/"+action, "task.execute", s.attemptAction)
	}
	add("POST", "/projects/{pid}/runner", "task.execute", s.runner)
	add("POST", "/projects/{pid}/runner/release", "task.execute", s.releaseRunner)
	add("GET", "/projects/{pid}/roles/{role}/status", "doc.read", s.roleStatus)
	add("GET", "/projects/{pid}/modules/{module}/roles/{role}/status", "doc.read", s.roleStatus)
	add("GET", "/projects/{pid}/rechecks", "", s.recheckInbox)
	add("POST", "/projects/{pid}/tasks/{tid}/rechecks/{mid}/reply", "", s.replyRecheck)
	add("GET", "/projects/{pid}/tasks/{tid}/history", "doc.read", s.taskHistory)
	add("POST", "/projects/{pid}/tasks/{tid}/cancel", "task.cancel", s.cancel)
	add("POST", "/projects/{pid}/documents/reserve", "doc.publish", s.reserve)
	add("POST", "/projects/{pid}/documents/{did}/revisions/{rev}/uploads", "doc.publish", s.uploads)
	add("POST", "/projects/{pid}/documents/{did}/revisions/{rev}/publish", "doc.publish", s.publish)
	add("GET", "/projects/{pid}/documents/{did}/revisions/{rev}", "doc.read", s.document)
	add("GET", "/projects/{pid}/documents/{did}/current", "doc.read", s.current)
	add("GET", "/projects/{pid}/documents/{did}/revisions", "doc.read", s.revisions)
	add("GET", "/projects/{pid}/documents/{did}/revisions/{rev}/lineage", "doc.read", s.lineage)
	add("GET", "/projects/{pid}/staleness", "doc.read", s.stale)
	add("POST", "/projects/{pid}/staleness/dismiss", "doc.publish", s.dismiss)
	return r
}
func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, e error) {
	p := &Problem{500, "InternalError", "request failed"}
	var known *Problem
	var pg *pgconn.PgError
	if errors.As(e, &known) {
		p = known
	} else if errors.Is(e, pgx.ErrNoRows) {
		p = &Problem{404, "NotFound", "resource not found"}
	} else if errors.As(e, &pg) {
		switch pg.Code {
		case "23503", "23514", "23505", "22P02":
			p = &Problem{422, "InvalidRequest", "constraint violation"}
		case "40001", "40P01":
			p = &Problem{503, "Retryable", "transaction conflict"}
		}
	}
	if p.Status == 500 {
		slog.Error("request failed", "error", e)
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	_ = json.NewEncoder(w).Encode(M{"type": "about:blank", "title": p.Code, "status": p.Status, "code": p.Code, "detail": p.Detail})
}
func (s *Server) wrap(permission string, h Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, httpReq *http.Request) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(httpReq.Context(), 60*time.Second)
		defer cancel()
		tx, e := s.DB.Begin(ctx)
		if e != nil {
			fail(w, problem(503, "DatabaseUnavailable", "database unavailable"))
			return
		}
		defer tx.Rollback(ctx)
		q := &Request{Ctx: ctx, Tx: tx, HTTP: httpReq, Project: chi.URLParam(httpReq, "pid"), Body: M{}}
		bearer := strings.TrimPrefix(httpReq.Header.Get("Authorization"), "Bearer ")
		if bearer == "" || bearer == httpReq.Header.Get("Authorization") {
			fail(w, problem(401, "Unauthorized", "bearer token required"))
			return
		}
		if subtle.ConstantTimeCompare([]byte(bearer), []byte(s.Config.AdminToken)) == 1 {
			q.Admin = true
			q.Agent = "admin"
		} else {
			key, _, ok := strings.Cut(bearer, ".")
			sum := sha256.Sum256([]byte(bearer))
			var stored []byte
			e = tx.QueryRow(ctx, `SELECT c.agent_id,c.secret_hash FROM credentials c JOIN agents a USING(agent_id) WHERE c.key_id=$1 AND c.revoked_at IS NULL AND c.expires_at>now() AND a.status<>'disabled'`, key).Scan(&q.Agent, &stored)
			if !ok || e != nil || subtle.ConstantTimeCompare(stored, sum[:]) != 1 {
				fail(w, problem(401, "Unauthorized", "invalid credential"))
				return
			}
		}
		if q.Project != "" {
			if !protocol.Project.MatchString(q.Project) {
				fail(w, problem(404, "NotFound", "project not found"))
				return
			}
			if !q.Admin {
				q.Member, e = store.One(ctx, tx, `SELECT to_jsonb(m)||jsonb_build_object('role',m.role_id,'max_concurrency',a.max_concurrency,'role_instructions',r.instructions,'project_instructions',d.instructions,'configuration',d.configuration,'effective_permissions',r.permissions||m.permissions) FROM project_members m JOIN roles r USING(role_id) JOIN agents a USING(agent_id) JOIN project_details d USING(project_id) WHERE m.project_id=$1 AND m.agent_id=$2`, q.Project, q.Agent)
				if e != nil {
					fail(w, problem(404, "NotFound", "project not found"))
					return
				}
				q.Role = text(q.Member, "role")
			}
		}
		if permission == "admin" && !q.Admin {
			fail(w, problem(403, "Forbidden", "admin required"))
			return
		}
		if permission != "" && permission != "admin" && !q.Admin {
			allowed := false
			for _, p := range list(q.Member, "effective_permissions") {
				if p == permission {
					allowed = true
				}
			}
			if !allowed {
				fail(w, problem(403, "Forbidden", "permission required: "+permission))
				return
			}
		}
		mutating := httpReq.Method != "GET"
		var hash [32]byte
		key := httpReq.Header.Get("Idempotency-Key")
		if mutating {
			if key == "" || len(key) > 200 {
				fail(w, problem(400, "IdempotencyKeyRequired", "Idempotency-Key (1..200 characters) required"))
				return
			}
			raw, e := io.ReadAll(http.MaxBytesReader(w, httpReq.Body, 2<<20))
			if e != nil {
				fail(w, problem(413, "BodyTooLarge", "body exceeds 2 MiB"))
				return
			}
			if len(raw) > 0 {
				if e = json.Unmarshal(raw, &q.Body); e != nil || q.Body == nil || jsonDepth(q.Body) > 24 {
					fail(w, problem(400, "InvalidJSON", "expected bounded JSON object"))
					return
				}
			}
			prefix := httpReq.Method + " " + httpReq.URL.RequestURI() + "\n"
			if generation := httpReq.Header.Get(runnerHeader); generation != "" {
				prefix += generation + "\n"
			}
			hash = sha256.Sum256(append([]byte(prefix), raw...))
			if _, e = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, q.Agent+":"+key); e != nil {
				fail(w, e)
				return
			}
			var previousHash, b []byte
			var status int
			e = tx.QueryRow(ctx, `SELECT request_hash,response,status_code FROM idempotency_keys WHERE agent_id=$1 AND key=$2`, q.Agent, key).Scan(&previousHash, &b, &status)
			if e == nil {
				if !bytes.Equal(previousHash, hash[:]) {
					fail(w, problem(422, "IdempotencyConflict", "key reused with different request"))
					return
				}
				w.Header().Set("Idempotent-Replay", "true")
				respond(w, status, json.RawMessage(b))
				return
			} else if !errors.Is(e, pgx.ErrNoRows) {
				fail(w, e)
				return
			}
			// Serialize each project's mutations, including publish/readiness and task claims.
			if _, e = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,1))`, q.Project); e != nil {
				fail(w, e)
				return
			}
		}
		v, status, e := h(q)
		if e != nil {
			fail(w, e)
			return
		}
		if mutating {
			if _, e = tx.Exec(ctx, `INSERT INTO idempotency_keys(agent_id,key,request_hash,response,status_code) VALUES($1,$2,$3,$4,$5)`, q.Agent, key, hash[:], jsonBytes(v), status); e != nil {
				fail(w, e)
				return
			}
			if _, e = tx.Exec(ctx, `INSERT INTO audit_log(agent_id,action,project_id,target,detail) VALUES($1,$2,$3,$4,$5)`, q.Agent, httpReq.Method, nullable(q.Project), httpReq.URL.Path, jsonBytes(M{"idempotency_key": key})); e != nil {
				fail(w, e)
				return
			}
		}
		if e = tx.Commit(ctx); e != nil {
			fail(w, e)
			return
		}
		respond(w, status, v)
		slog.Info("request", "agent_id", q.Agent, "project_id", q.Project, "route", chi.RouteContext(httpReq.Context()).RoutePattern(), "status", status, "duration_ms", time.Since(start).Milliseconds())
	}
}
func jsonDepth(v any) int {
	d := 0
	switch x := v.(type) {
	case map[string]any:
		for _, v := range x {
			d = max(d, jsonDepth(v))
		}
	case []any:
		for _, v := range x {
			d = max(d, jsonDepth(v))
		}
	}
	return d + 1
}
func param(q *Request, k string) string { return chi.URLParam(q.HTTP, k) }
func limit(q *Request) int {
	n, _ := strconv.Atoi(q.HTTP.URL.Query().Get("limit"))
	if n < 1 {
		return 100
	}
	return min(n, 100)
}
func validSubject(q *Request) error {
	n := len([]rune(text(q.Body, "subject")))
	if n < 1 || n > 200 {
		return problem(422, "InvalidRequest", "subject must contain 1..200 characters")
	}
	return nil
}
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	var pending, dead, stale, online int64
	ctx, c := context.WithTimeout(r.Context(), 2*time.Second)
	defer c()
	e := s.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM outbox WHERE status='pending'),(SELECT count(*) FROM outbox WHERE status='dead'),(SELECT count(*) FROM document_staleness WHERE state='open'),(SELECT count(*) FROM agents WHERE status='online')`).Scan(&pending, &dead, &stale, &online)
	if e != nil {
		http.Error(w, "unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "agentbus_outbox_pending %d\nagentbus_outbox_dead %d\nagentbus_staleness_open %d\nagentbus_agents_online %d\n", pending, dead, stale, online)
}
