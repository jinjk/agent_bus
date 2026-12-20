package api

import (
	"agentbus/registry/internal/store"
	"context"
	"log/slog"
	"time"
)

func (s *Server) Background(ctx context.Context) {
	go periodic(ctx, s.relay)
	go periodic(ctx, s.sweep)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	provisioned := map[string]bool{}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.Bus.Conn.IsConnected() {
				continue
			}
			rows, e := s.DB.Query(ctx, `SELECT project_id,module_id,role_id,agent_id FROM project_members`)
			if e != nil {
				continue
			}
			type member struct{ p, m, r, a string }
			members := []member{}
			for rows.Next() {
				var m member
				if rows.Scan(&m.p, &m.m, &m.r, &m.a) == nil {
					members = append(members, m)
				}
			}
			rows.Close()
			for _, m := range members {
				k := m.p + ":" + m.m + ":" + m.r + ":" + m.a
				if !provisioned[k] {
					if e = s.Bus.Provision(m.p, m.m, m.r, m.a); e == nil {
						provisioned[k] = true
					} else {
						slog.Warn("consumer provisioning failed", "error", e)
					}
				}
			}
		}
	}
}

func periodic(ctx context.Context, job func(context.Context)) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			job(ctx)
		}
	}
}

func (s *Server) relay(ctx context.Context) {
	if !s.Bus.Conn.IsConnected() {
		return
	}
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return
	}
	defer tx.Rollback(ctx)
	rows, e := tx.Query(ctx, `SELECT o.event_id::text,o.subject,o.payload,
   CASE WHEN o.payload->>'action'='close' THEN o.payload->>'task_id' ELSE '' END FROM outbox o
 WHERE o.status='pending' AND o.next_attempt_at<=now() AND NOT EXISTS (
 SELECT 1 FROM outbox prior WHERE prior.status='pending' AND prior.subject=o.subject AND (prior.created_at,prior.event_id)<(o.created_at,o.event_id))
 ORDER BY o.created_at,o.event_id LIMIT 100 FOR UPDATE OF o SKIP LOCKED`)
	if e != nil {
		return
	}
	type event struct {
		id, subject, closeTask string
		payload                []byte
	}
	events := []event{}
	for rows.Next() {
		var v event
		if rows.Scan(&v.id, &v.subject, &v.payload, &v.closeTask) == nil {
			events = append(events, v)
		}
	}
	rows.Close()
	for _, v := range events {
		publishCtx, c := context.WithTimeout(ctx, 2*time.Second)
		err := s.Bus.Publish(publishCtx, v.subject, v.id, v.payload)
		c()
		if err == nil && v.closeTask != "" {
			err = s.Bus.CloseTaskQueue(v.closeTask)
		}
		if err == nil {
			_, e = tx.Exec(ctx, `UPDATE outbox SET status='published',published_at=now() WHERE event_id=$1`, v.id)
		} else {
			_, e = tx.Exec(ctx, `UPDATE outbox SET attempts=attempts+1,next_attempt_at=now()+make_interval(secs=>LEAST(power(2,LEAST(attempts,8))::int,300)),status=CASE WHEN attempts>=99 THEN 'dead' ELSE 'pending' END WHERE event_id=$1`, v.id)
			slog.Warn("outbox publish failed", "message_id", v.id, "error", err)
		}
		if e != nil {
			return
		}
		if err != nil && !s.Bus.Conn.IsConnected() {
			break
		}
	}
	_ = tx.Commit(ctx)
}
func (s *Server) sweep(ctx context.Context) {
	rows, e := s.DB.Query(ctx, `SELECT project_id FROM projects WHERE status='active'`)
	if e != nil {
		return
	}
	projects := []string{}
	for rows.Next() {
		var p string
		if rows.Scan(&p) == nil {
			projects = append(projects, p)
		}
	}
	rows.Close()
	for _, p := range projects {
		s.sweepProject(ctx, p)
	}
	_, _ = s.DB.Exec(ctx, `UPDATE agents SET status='offline' WHERE status='online' AND last_heartbeat<now()-interval '30 seconds'`)
	_, _ = s.DB.Exec(ctx, `DELETE FROM idempotency_keys WHERE created_at<now()-interval '24 hours'`)
}
func (s *Server) sweepProject(ctx context.Context, p string) {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return
	}
	defer tx.Rollback(ctx)
	var locked bool
	if tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,1))`, p).Scan(&locked) != nil || !locked {
		return
	}
	q := &Request{Ctx: ctx, Tx: tx, Project: p, Agent: "admin", Role: "manager", Admin: true}
	expired, e := store.Many(ctx, tx, `SELECT to_jsonb(t) FROM tasks t WHERE project_id=$1 AND status='running' AND EXISTS(SELECT 1 FROM task_attempts a WHERE a.project_id=t.project_id AND a.task_id=t.task_id AND a.outcome='running' AND a.lease_expires_at<=now())`, p)
	if e != nil {
		return
	}
	for _, t := range expired {
		t, e = s.loadTask(q, text(t, "task_id"))
		if e != nil {
			return
		}
		retry := true
		if ds := text(t, "deadline"); ds != "" {
			d, _ := time.Parse(time.RFC3339Nano, ds)
			retry = d.After(time.Now())
		}
		if e = s.failAttempt(q, t, num(t, "attempt_count", 0), "attempt lease expired", retry, "timed_out"); e != nil {
			slog.Error("sweeper", "error", e)
			return
		}
	}
	overdue, e := store.Many(ctx, tx, `SELECT to_jsonb(t) FROM tasks t WHERE project_id=$1 AND ((status IN ('created','pending') AND deadline<=now()) OR (status='waiting' AND EXISTS(SELECT 1 FROM message_waits w WHERE w.project_id=t.project_id AND w.task_id=t.task_id AND w.status='waiting' AND w.expires_at<=now())) OR (status='waiting_for_recheck' AND recheck_deadline<=now()))`, p)
	if e != nil {
		return
	}
	for _, t := range overdue {
		_, e = tx.Exec(ctx, `UPDATE tasks SET status='failed' WHERE project_id=$1 AND task_id=$2`, p, t["task_id"])
		if e != nil {
			return
		}
		if e = s.event(q, "task.failed", t, M{"agent_id": t["created_by_agent_id"]}, nil, M{"attempt": num(t, "attempt_count", 0), "error": "deadline exceeded", "retryable": false, "final": true}, t["request_id"]); e != nil {
			return
		}
	}
	_, e = tx.Exec(ctx, `UPDATE document_revisions SET status='abandoned' WHERE project_id=$1 AND status='reserved' AND reserved_until<now()`, p)
	if e != nil {
		return
	}
	_ = tx.Commit(ctx)
}
