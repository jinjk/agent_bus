package api

import (
	"agentbus/registry/internal/store"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"strings"
	"time"
	"unicode"
)

const runnerHeader = "X-AgentBus-Runner"

func (s *Server) runner(q *Request) (any, int, error) {
	if q.Admin {
		return nil, 0, problem(403, "Forbidden", "worker credential required")
	}
	gen := q.HTTP.Header.Get(runnerHeader)
	if gen == "" {
		row, err := store.One(q.Ctx, q.Tx, `INSERT INTO worker_runners(project_id,agent_id,generation,expires_at)
 VALUES($1,$2,gen_random_uuid(),clock_timestamp()+interval '30 seconds')
 ON CONFLICT(project_id,agent_id) DO UPDATE SET generation=excluded.generation,expires_at=excluded.expires_at
 WHERE worker_runners.expires_at<=clock_timestamp()
 RETURNING jsonb_build_object('generation',generation,'expires_at',expires_at)`, q.Project, q.Agent)
		if err != nil {
			return nil, 0, runnerConflict(err)
		}
		return row, 201, nil
	}
	row, err := store.One(q.Ctx, q.Tx, `UPDATE worker_runners SET expires_at=clock_timestamp()+interval '30 seconds'
 WHERE project_id=$1 AND agent_id=$2 AND generation::text=$3 AND expires_at>clock_timestamp()
 RETURNING jsonb_build_object('generation',generation,'expires_at',expires_at)`, q.Project, q.Agent, gen)
	return row, 200, runnerConflict(err)
}

func runnerConflict(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, pgx.ErrNoRows) {
		return problem(409, "RunnerConflict", "another runner is active or this runner lease expired")
	}
	return err
}

func (s *Server) releaseRunner(q *Request) (any, int, error) {
	_, err := q.Tx.Exec(q.Ctx, `UPDATE worker_runners SET expires_at=clock_timestamp()
 WHERE project_id=$1 AND agent_id=$2 AND generation::text=$3`, q.Project, q.Agent, q.HTTP.Header.Get(runnerHeader))
	return M{"released": true}, 200, err
}

func (s *Server) claimRunner(q *Request) (string, error) {
	gen := q.HTTP.Header.Get(runnerHeader)
	var valid bool
	err := q.Tx.QueryRow(q.Ctx, `SELECT CASE WHEN $3='' THEN NOT EXISTS(SELECT 1 FROM worker_runners WHERE project_id=$1 AND agent_id=$2 AND expires_at>clock_timestamp())
 ELSE EXISTS(SELECT 1 FROM worker_runners WHERE project_id=$1 AND agent_id=$2 AND generation::text=$3 AND expires_at>clock_timestamp()) END`, q.Project, q.Agent, gen).Scan(&valid)
	if err == nil && !valid {
		err = problem(409, "RunnerConflict", "current runner lease required")
	}
	return gen, err
}

func communicationMarkdown(env M) string {
	payload, _ := env["payload"].(map[string]any)
	title := text(env, "type")
	if subject := text(payload, "subject"); subject != "" {
		title += ": " + subject
	}
	body := fmt.Sprintf("# %s\n\nTask: `%s`\n", title, env["task_id"])
	if ref, ok := env["document"].(map[string]any); ok {
		body += fmt.Sprintf("\nDocument: `%s:%s`\n", ref["id"], ref["revision"])
	}
	for _, key := range []string{"description", "category", "question", "answer", "reason", "note", "error"} {
		if value := text(payload, key); value != "" {
			body += fmt.Sprintf("\n**%s:**\n\n%s\n", key, value)
		}
	}
	return body
}

func (s *Server) setSession(q *Request, t M, n int) (any, int, error) {
	ref := text(q.Body, "session_ref")
	if len(ref) > 256 || strings.TrimSpace(ref) == "" || strings.IndexFunc(ref, unicode.IsControl) >= 0 {
		return nil, 0, problem(422, "InvalidSession", "bounded opaque agent session reference required")
	}
	_, err := q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET session_ref=$4 WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, t["task_id"], n, ref)
	if err == nil {
		_, err = q.Tx.Exec(q.Ctx, `UPDATE messages SET recipient_session_ref=$4
 WHERE project_id=$1 AND task_id=$2 AND message_id::text=$3 AND recipient_session_ref IS NULL`,
			q.Project, t["task_id"], t["dispatch_message_id"], ref)
	}
	if err == nil {
		_, err = q.Tx.Exec(q.Ctx, `UPDATE tasks SET agent_session_id=$3 WHERE project_id=$1 AND task_id=$2`, q.Project, t["task_id"], ref)
	}
	return M{"session_ref": ref}, 200, err
}

func (s *Server) reportActivity(q *Request, id string, n int) error {
	if _, exists := q.Body["activity"]; !exists {
		return nil
	}
	activity := text(q.Body, "activity")
	switch activity {
	case "analyzing", "implementing", "debating", "unknown":
	default:
		return problem(422, "InvalidActivity", "unsupported task activity")
	}
	_, err := q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET activity=$4,activity_at=now() WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n, activity)
	return err
}

func (s *Server) requestRecheck(q *Request, t M, n int) (any, int, error) {
	category, question := text(q.Body, "category"), strings.TrimSpace(text(q.Body, "question"))
	if (category != "unclear" && category != "risk") || question == "" || len(question) > 8000 {
		return nil, 0, problem(422, "InvalidRecheck", "category and question (1..8000 bytes) required")
	}
	if t["result_file_name"] != nil {
		return nil, 0, problem(422, "ResultAlreadyPublished", "cannot park a task with a published result")
	}
	t["_sender_session"] = t["agent_session_id"]
	t["_recipient_session"] = t["sender_session_ref"]
	if err := s.event(q, "task.recheck.requested", t, M{"agent_id": t["created_by_agent_id"]}, nil,
		M{"category": category, "question": question}, t["dispatch_message_id"]); err != nil {
		return nil, 0, err
	}
	mid := t["_event_id"]
	if _, err := q.Tx.Exec(q.Ctx, `INSERT INTO task_rechecks(project_id,task_id,question_id) VALUES($1,$2,$3)`, q.Project, t["task_id"], mid); err != nil {
		return nil, 0, err
	}
	if _, err := q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome='parked',ended_at=now() WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, t["task_id"], n); err != nil {
		return nil, 0, err
	}
	_, err := q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='waiting_for_recheck',updated_at=now(),recheck_deadline=LEAST(deadline,now()+interval '7 days') WHERE project_id=$1 AND task_id=$2`, q.Project, t["task_id"])
	return M{"status": "waiting_for_recheck", "message_id": mid}, 201, err
}

func (s *Server) replyRecheck(q *Request) (any, int, error) {
	t, err := s.loadTask(q, param(q, "tid"))
	if err != nil {
		return nil, 0, err
	}
	if q.Agent != text(t, "created_by_agent_id") {
		return nil, 0, problem(403, "Forbidden", "only the original sender can reply")
	}
	mid, answer := param(q, "mid"), strings.TrimSpace(text(q.Body, "answer"))
	if answer == "" || len(answer) > 8000 {
		return nil, 0, problem(422, "InvalidRecheck", "answer (1..8000 bytes) required")
	}
	var pending bool
	err = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM task_rechecks r JOIN tasks t USING(project_id,task_id)
 WHERE r.project_id=$1 AND r.task_id=$2 AND question_id::text=$3 AND reply_id IS NULL
 AND t.status='waiting_for_recheck' AND t.recheck_deadline>clock_timestamp())`, q.Project, t["task_id"], mid).Scan(&pending)
	if err != nil {
		return nil, 0, err
	}
	if !pending {
		return nil, 0, problem(409, "RecheckClosed", "recheck is no longer pending")
	}
	ref, _ := q.Body["input"].(map[string]any)
	if q.Body["input"] != nil {
		var valid bool
		err = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND revision=$3 AND trace_id=$4 AND status='published')`, q.Project, text(ref, "id"), text(ref, "revision"), t["trace_id"]).Scan(&valid)
		if err != nil {
			return nil, 0, err
		}
		if !valid || len(list(t, "inputs")) >= 100 {
			return nil, 0, problem(422, "InvalidInput", "published revision in task trace required, with at most 100 inputs")
		}
		ref = M{"id": text(ref, "id"), "revision": text(ref, "revision")}
		if _, err = q.Tx.Exec(q.Ctx, `INSERT INTO task_inputs VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, q.Project, t["task_id"], ref["id"], ref["revision"]); err != nil {
			return nil, 0, err
		}
	}
	var document any
	if ref != nil {
		document = ref
	}
	t["_recipient_session"] = t["agent_session_id"]
	t["_sender_session"] = t["sender_session_ref"]
	if err = s.event(q, "task.recheck.replied", t, M{"agent_id": t["bound_worker_agent_id"]}, document, M{"answer": answer}, mid); err != nil {
		return nil, 0, err
	}
	if _, err = q.Tx.Exec(q.Ctx, `UPDATE task_rechecks SET reply_id=$2 WHERE question_id::text=$1`, mid, t["_event_id"]); err != nil {
		return nil, 0, err
	}
	if _, err = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='pending',recheck_deadline=NULL,updated_at=now() WHERE project_id=$1 AND task_id=$2`, q.Project, t["task_id"]); err != nil {
		return nil, 0, err
	}
	t, err = s.loadTask(q, text(t, "task_id"))
	if err == nil {
		err = s.requestEvent(q, t)
	}
	return M{"task_id": t["task_id"], "status": "pending"}, 200, err
}

func (s *Server) recheckInbox(q *Request) (any, int, error) {
	session := q.HTTP.URL.Query().Get("session_ref")
	parent := q.HTTP.URL.Query().Get("parent_task_id")
	items, err := store.Many(q.Ctx, q.Tx, `SELECT jsonb_build_object('envelope',m.envelope,'markdown',m.markdown,'session_ref',m.recipient_session_ref)
 FROM task_rechecks r JOIN tasks t USING(project_id,task_id) JOIN messages m ON m.message_id=r.question_id
 WHERE r.project_id=$1 AND t.created_by_agent_id=$2 AND t.status='waiting_for_recheck'
 AND r.reply_id IS NULL AND t.recheck_deadline>clock_timestamp()
 AND ($3='' OR m.recipient_session_ref=$3) AND ($4='' OR t.parent_task_id=$4)
 ORDER BY m.created_at,m.message_id LIMIT $5`, q.Project, q.Agent, session, parent, limit(q))
	return M{"items": items}, 200, err
}

func (s *Server) taskHistory(q *Request) (any, int, error) {
	id := param(q, "tid")
	t, err := s.loadTask(q, id)
	if err != nil {
		return nil, 0, err
	}
	if !q.Admin && q.Agent != text(t, "created_by_agent_id") && q.Agent != text(t, "bound_worker_agent_id") && q.Agent != text(t, "assigned_agent_id") {
		return nil, 0, problem(403, "Forbidden", "task history is restricted to its participants")
	}
	after := q.HTTP.URL.Query().Get("after")
	session := q.HTTP.URL.Query().Get("session_ref")
	items, err := store.Many(q.Ctx, q.Tx, `SELECT jsonb_build_object('message_id',message_id,'envelope',envelope,
 'markdown',markdown,'sender_session_ref',sender_session_ref,'recipient_session_ref',recipient_session_ref)
 FROM messages
 WHERE project_id=$1 AND task_id=$2 AND ($3='' OR (created_at,message_id) >
 (SELECT created_at,message_id FROM messages WHERE project_id=$1 AND task_id=$2 AND message_id::text=$3))
 AND ($4='' OR sender_session_ref=$4 OR recipient_session_ref=$4)
 ORDER BY created_at,message_id LIMIT $5`, q.Project, id, after, session, limit(q))
	return M{"items": items}, 200, err
}

func (s *Server) roleStatus(q *Request) (any, int, error) {
	module := param(q, "module")
	if module == "" {
		module = "default"
	}
	items, err := store.Many(q.Ctx, q.Tx, `SELECT jsonb_build_object('worker_id',m.agent_id,'module_id',m.module_id,'role',m.role_id,
 'liveness',CASE WHEN a.status='disabled' THEN 'disabled' WHEN w.expires_at>clock_timestamp() THEN 'online' ELSE 'offline' END,
 'tasks',COALESCE((SELECT jsonb_agg(jsonb_build_object('task_id',t.task_id,'status',t.status,
 'session_ref',x.session_ref,'activity',CASE WHEN t.status='running' AND x.lease_expires_at>clock_timestamp()
 AND (x.runner_generation IS NULL OR (w.generation=x.runner_generation AND w.expires_at>clock_timestamp()))
 THEN COALESCE(x.activity,'unknown') ELSE 'unknown' END,
 'activity_at',x.activity_at,'updated_at',t.updated_at) ORDER BY t.task_id)
 FROM tasks t LEFT JOIN task_attempts x ON (x.project_id,x.task_id,x.attempt)=(t.project_id,t.task_id,t.attempt_count)
 WHERE t.project_id=m.project_id AND t.bound_worker_agent_id=m.agent_id AND t.status IN ('pending','running','waiting','waiting_for_recheck')),'[]'))
 FROM project_members m JOIN agents a USING(agent_id) LEFT JOIN worker_runners w USING(project_id,agent_id)
 WHERE m.project_id=$1 AND m.module_id=$2 AND m.role_id=$3 ORDER BY m.agent_id`, q.Project, module, param(q, "role"))
	return M{"workers": items, "as_of": time.Now().UTC()}, 200, err
}
