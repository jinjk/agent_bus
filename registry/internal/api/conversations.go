package api

import (
	"agentbus/registry/internal/natsx"
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/store"
	"time"
)

// A role-only dispatch can be answered by a member of that role. Once a
// worker is named, a different instance of the role cannot answer for it.
func addresses(expected, actual M) bool {
	return text(expected, "role_id") != "" && expected["role_id"] == actual["role_id"] &&
		(text(expected, "worker_id") == "" || expected["worker_id"] == actual["worker_id"])
}

func participant(q *Request, t M) bool {
	return q.Agent == t["created_by_agent_id"] || q.Agent == t["bound_worker_agent_id"]
}

func replyDestination(q *Request, t M, subject string) bool {
	if subject == "" {
		return false
	}
	return subject == natsx.TaskQueueSubject(text(t, "task_id")) ||
		subject == natsx.RoleQueueSubject(q.Project, text(q.Member, "module_id"), q.Role)
}

// All writes run under the registry's project transaction lock. Authorize
// the next hop separately from the subject used to deliver this message.
func (s *Server) sendMessage(q *Request, t, msg M) error {
	tid := text(t, "task_id")
	if q.Admin {
		return problem(403, "Forbidden", "worker identity required")
	}
	from := M{"role_id": q.Role, "worker_id": q.Agent}
	if supplied, ok := msg["from"]; ok {
		ep, _ := supplied.(M)
		if !addresses(ep, from) || len(ep) > 2 || (len(ep) == 2 && ep["worker_id"] != q.Agent) {
			return problem(403, "Forbidden", "sender mismatch")
		}
	}
	msg["from"] = from
	if _, ok := msg["id"]; !ok {
		var id string
		if err := q.Tx.QueryRow(q.Ctx, "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
			return err
		}
		msg["id"] = id
	}
	subject := natsx.TaskQueueSubject(tid)
	for key, expected := range map[string]string{"task_id": tid, "trace_id": text(t, "trace_id")} {
		if supplied, ok := msg[key]; ok && supplied != expected {
			return problem(422, "IdentityMismatch", key)
		}
		msg[key] = expected
	}
	if _, ok := msg["reply_to"]; !ok {
		msg["reply_to"] = subject
	}
	if !replyDestination(q, t, text(msg, "reply_to")) {
		return problem(403, "Forbidden", "reply_to must be this task or the sender's role queue")
	}
	if err := protocol.ValidateAgentMsg(msg); err != nil {
		return problem(422, "InvalidMessage", err.Error())
	}
	to := msg["to"].(M)
	parentID := text(msg, "in_reply_to")
	if parentID != "" {
		parent, err := store.One(q.Ctx, q.Tx, `SELECT envelope FROM messages WHERE project_id=$1 AND task_id=$2 AND message_id=$3`, q.Project, tid, parentID)
		if err != nil {
			return err
		}
		sender, _ := parent["from"].(M)
		recipient, _ := parent["to"].(M)
		if !addresses(recipient, from) || !addresses(to, sender) || parent["trace_id"] != t["trace_id"] {
			return problem(403, "Forbidden", "reply endpoints or trace do not match parent")
		}
		if text(recipient, "worker_id") == "" && !participant(q, t) {
			return problem(403, "Forbidden", "claim the task first")
		}
		msg["to"] = sender
		to = sender
		subject = text(parent, "reply_to")
		// Recheck previous writers' return addresses, including old messages.
		if subject != natsx.TaskQueueSubject(tid) {
			var module string
			if err = q.Tx.QueryRow(q.Ctx, `SELECT module_id FROM project_members WHERE project_id=$1 AND agent_id=$2 AND role_id=$3`, q.Project, sender["worker_id"], sender["role_id"]).Scan(&module); err != nil {
				return err
			}
			if subject != natsx.RoleQueueSubject(q.Project, module, text(sender, "role_id")) {
				return problem(403, "Forbidden", "untrusted reply destination")
			}
		}
	} else if !participant(q, t) {
		return problem(403, "Forbidden", "only task participants can initiate messages")
	} else if msg["message_type"] == "response" {
		return problem(422, "InvalidMessage", "response requires in_reply_to")
	}
	if msg["action"] == "close" && !participant(q, t) {
		return problem(403, "Forbidden", "only task participants can close")
	}
	switch t["status"] {
	case "completed", "failed", "cancelled":
		return problem(409, "TerminalTask", "task is closed")
	}
	// Resolve an omitted worker only when the task participant is unambiguous.
	var targets []string
	err := q.Tx.QueryRow(q.Ctx, `SELECT array_agg(agent_id) FROM project_members
        WHERE project_id=$1 AND role_id=$2 AND (( $3<>'' AND agent_id=$3) OR
        ($3='' AND agent_id IN ($4,$5)))`, q.Project, to["role_id"], text(to, "worker_id"), t["created_by_agent_id"], t["bound_worker_agent_id"]).Scan(&targets)
	if err != nil {
		return err
	}
	if len(targets) != 1 {
		return problem(422, "InvalidRecipient", "specify a unique project worker and role")
	}
	to["worker_id"] = targets[0]
	for _, file := range list(msg, "files") {
		var published bool
		if err = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM task_md_files WHERE project_id=$1 AND task_id=$2 AND file_name=$3 AND status='published')`, q.Project, tid, file).Scan(&published); err != nil {
			return err
		}
		if !published {
			return problem(422, "InvalidFile", "file is not published for this task")
		}
	}
	msg["created_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	if err = s.publishAgentMsg(q, subject, msg, t); err != nil {
		return err
	}
	if parentID != "" && (msg["message_type"] == "response" || msg["message_type"] == "error") {
		matched, err := s.matchWait(q, t, msg)
		if err != nil || matched {
			return err
		}
	}
	_, err = q.Tx.Exec(q.Ctx, `UPDATE messages SET inbox_worker_id=$2 WHERE message_id=$1`, msg["id"], to["worker_id"])
	return err
}

// Park an attempt on a batch of independent requests. A failed insert
// rolls back the entire batch, including all messages and outbox writes.
func (s *Server) park(q *Request, t M, n int) (any, int, error) {
	requests := list(q.Body, "requests")
	timeout := num(q.Body, "timeout", 3600)
	if raw, ok := q.Body["timeout"]; ok && raw != float64(timeout) {
		return nil, 0, problem(422, "InvalidWait", "timeout must be an integer")
	}
	if len(requests) == 0 || len(requests) > 32 || timeout < 1 || timeout > 604800 {
		return nil, 0, problem(422, "InvalidWait", "1..32 requests and timeout of 1..604800 seconds required")
	}
	tid := t["task_id"]
	waits := []M{}
	for ordinal, raw := range requests {
		msg, ok := raw.(M)
		if !ok || msg["action"] != nil {
			return nil, 0, problem(422, "InvalidWait", "request object required")
		}
		msg["message_type"] = "request"
		if err := s.sendMessage(q, t, msg); err != nil {
			return nil, 0, err
		}
		if msg["to"].(M)["worker_id"] == q.Agent {
			return nil, 0, problem(422, "InvalidWait", "cannot wait on self")
		}
		w, err := store.One(q.Ctx, q.Tx, `INSERT INTO message_waits(project_id,task_id,attempt,worker_id,agent_session_id,request_message_id,expected_from,expires_at,ordinal)
        VALUES($1,$2,$3,$4,$5,$6,$7,least(clock_timestamp()+make_interval(secs=>$8),(SELECT deadline FROM tasks WHERE project_id=$1 AND task_id=$2)),$9)
        RETURNING jsonb_strip_nulls(to_jsonb(message_waits)-'project_id'-'attempt'-'ordinal')`, q.Project, tid, n, q.Agent, t["agent_session_id"], msg["id"], jsonBytes(msg["to"]), timeout, ordinal)
		if err != nil {
			return nil, 0, err
		}
		waits = append(waits, w)
	}
	if _, err := q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome='parked',ended_at=now() WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, tid, n); err != nil {
		return nil, 0, err
	}
	_, err := q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='waiting' WHERE project_id=$1 AND task_id=$2`, q.Project, tid)
	return M{"status": "waiting", "waits": waits}, 201, err
}

func (s *Server) matchWait(q *Request, t, msg M) (bool, error) {
	tag, err := q.Tx.Exec(q.Ctx, `UPDATE message_waits SET status='matched', response_message_id=$4
      WHERE project_id=$1 AND task_id=$2 AND request_message_id=$3 AND status='waiting'
      AND expires_at>clock_timestamp() AND expected_from=$5::jsonb AND worker_id=$6`, q.Project, t["task_id"], msg["in_reply_to"], msg["id"], jsonBytes(msg["from"]), msg["to"].(M)["worker_id"])
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		var known bool
		if err = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM message_waits WHERE request_message_id=$1)`, msg["in_reply_to"]).Scan(&known); err != nil {
			return false, err
		}
		if known {
			return false, problem(409, "WaitClosed", "wait already resolved or expired")
		}
		return false, nil
	}
	if _, err = q.Tx.Exec(q.Ctx, `UPDATE messages SET received_at=now() WHERE message_id=$1`, msg["in_reply_to"]); err != nil {
		return false, err
	}
	if msg["message_type"] == "error" {
		_, err = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='failed' WHERE project_id=$1 AND task_id=$2 AND status='waiting'`, q.Project, t["task_id"])
		if err == nil {
			err = s.event(q, "task.failed", t, M{"worker_id": t["created_by_agent_id"]}, nil, M{"error": "request returned an error"}, nil)
		}
		return true, err
	}
	tag, err = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='pending' WHERE project_id=$1 AND task_id=$2 AND status='waiting'
        AND NOT EXISTS(SELECT 1 FROM message_waits WHERE project_id=$1 AND task_id=$2 AND status='waiting')`, q.Project, t["task_id"])
	if err != nil || tag.RowsAffected() == 0 {
		return true, err
	}
	return true, s.requestEvent(q, t)
}

// The role consumer load balances new work. Bound tasks and direct messages
// use a durable per-worker read model so another worker cannot consume them.
func (s *Server) inbox(q *Request) (any, int, error) {
	types := q.HTTP.URL.Query()["type"]
	items, err := store.Many(q.Ctx, q.Tx, `SELECT envelope FROM messages m
        WHERE project_id=$1 AND inbox_worker_id=$2 AND received_at IS NULL AND to_endpoint->>'role_id'=$3
        AND ($4::text[] IS NULL OR coalesce(envelope->>'message_type','notification')=ANY($4::text[]))
        AND NOT EXISTS(SELECT 1 FROM message_waits w WHERE w.request_message_id=m.message_id AND (w.status<>'waiting' OR w.expires_at<=now()))
        ORDER BY created_at,message_id LIMIT 100`, q.Project, q.Agent, q.Role, types)
	if err != nil {
		return nil, 0, err
	}
	pending, err := store.Many(q.Ctx, q.Tx, `SELECT m.envelope FROM tasks t JOIN messages m ON m.message_id=t.dispatch_message_id
       WHERE t.project_id=$1 AND t.bound_worker_agent_id=$2 AND t.status='pending' AND t.assigned_role=$3 AND t.module_id=$4
       ORDER BY t.updated_at LIMIT 10`, q.Project, q.Agent, q.Role, q.Member["module_id"])
	return M{"messages": items, "pending": pending}, 200, err
}

func (s *Server) ackInbox(q *Request) (any, int, error) {
	tag, err := q.Tx.Exec(q.Ctx, `UPDATE messages SET received_at=coalesce(received_at,now()) WHERE project_id=$1 AND inbox_worker_id=$2 AND message_id=$3`, q.Project, q.Agent, param(q, "mid"))
	if err == nil && tag.RowsAffected() == 0 {
		return nil, 0, problem(404, "NotFound", "unknown delivery")
	}
	return M{"status": "received"}, 200, err
}
