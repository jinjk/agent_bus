package api

import (
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/store"
	"fmt"
	"strconv"
	"time"
)

func (s *Server) event(q *Request, typ string, task M, target M, document any, payload M, reply any) error {
	var id string
	if e := q.Tx.QueryRow(q.Ctx, `SELECT gen_random_uuid()::text`).Scan(&id); e != nil {
		return e
	}
	role := q.Role
	if role == "" {
		role = "manager"
	}
	env := M{"protocol_version": "1.0", "message_id": id, "type": typ, "project_id": q.Project, "module_id": task["module_id"], "trace_id": task["trace_id"], "task_id": task["task_id"], "from": M{"agent_id": q.Agent, "role": role}, "to": target, "created_at": time.Now().UTC().Format(time.RFC3339Nano), "payload": payload, "attempt": num(task, "attempt_count", 0), "delegation_depth": num(task, "delegation_depth", 0), "max_attempts": num(task, "max_attempts", 3), "deadline": task["deadline"]}
	var session string
	if n := num(task, "attempt_count", 0); n > 0 {
		if e := q.Tx.QueryRow(q.Ctx, `SELECT COALESCE((SELECT session_ref FROM task_attempts WHERE project_id=$1 AND task_id=$2 AND attempt=$3),'')`, q.Project, task["task_id"], n).Scan(&session); e != nil {
			return e
		}
	}
	sender, recipient := text(task, "_sender_session"), text(task, "_recipient_session")
	if q.Agent == text(task, "bound_worker_agent_id") {
		sender = session
	}
	if text(target, "agent_id") != "" && text(target, "agent_id") == text(task, "bound_worker_agent_id") {
		recipient = session
	} else if text(target, "agent_id") != "" && text(target, "agent_id") == text(task, "created_by_agent_id") {
		recipient = text(task, "sender_session_ref")
	}
	if document != nil {
		env["document"] = document
	}
	if reply != nil {
		env["in_reply_to"] = reply
	}
	encoded := jsonBytes(env)
	if len(encoded) > 65536 {
		return problem(422, "EnvelopeTooLarge", "event exceeds 64 KiB")
	}
	if err := protocol.Validate("envelope.v1.json", env); err != nil {
		return fmt.Errorf("invalid %s event: %w", typ, err)
	}
	subject := "project." + q.Project + ".event." + typ
	if text(target, "agent_id") != "" {
		subject = "project." + q.Project + ".agent." + text(target, "agent_id") + ".message"
	} else if typ == "inference.request" {
		subject = q.Project + "." + text(task, "module_id") + "." + text(target, "role")
	}
	markdown := communicationMarkdown(env)
	if description := text(task, "description"); typ == "inference.request" && description != "" {
		markdown += "\n" + description + "\n"
	}
	if _, e := q.Tx.Exec(q.Ctx, `INSERT INTO messages(message_id,project_id,trace_id,task_id,envelope,markdown,sender_session_ref,recipient_session_ref,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,clock_timestamp())`, id, q.Project, task["trace_id"], task["task_id"], encoded, markdown, nullable(sender), nullable(recipient)); e != nil {
		return e
	}
	task["_event_id"] = id
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO outbox(event_id,project_id,subject,payload) VALUES($1,$2,$3,$4)`, id, q.Project, subject, encoded)
	return e
}
func (s *Server) loadTask(q *Request, id string) (M, error) {
	return store.One(q.Ctx, q.Tx, `SELECT to_jsonb(t)||jsonb_build_object('inputs',COALESCE((SELECT jsonb_agg(jsonb_build_object('id',i.document_id,'revision',i.revision)) FROM task_inputs i WHERE i.project_id=t.project_id AND i.task_id=t.task_id),'[]'::jsonb),'attempts',COALESCE((SELECT jsonb_agg((to_jsonb(a)-'runner_generation') ORDER BY a.attempt) FROM task_attempts a WHERE a.project_id=t.project_id AND a.task_id=t.task_id),'[]'::jsonb),'result',CASE WHEN result_document_id IS NOT NULL THEN jsonb_build_object('id',result_document_id,'revision',result_revision) ELSE NULL END) FROM tasks t WHERE project_id=$1 AND task_id=$2`, q.Project, id)
}
func (s *Server) task(q *Request) (any, int, error) {
	v, e := s.loadTask(q, param(q, "tid"))
	return v, 200, e
}
func (s *Server) requestEvent(q *Request, t M) error {
	target := M{"role": t["assigned_role"]}
	if text(t, "assigned_agent_id") != "" {
		target = M{"agent_id": t["assigned_agent_id"]}
	}
	if worker := text(t, "bound_worker_id"); worker != "" {
		target = M{"agent_id": t["bound_worker_agent_id"]}
	}
	inputs := list(t, "inputs")
	var ref any
	if len(inputs) > 0 {
		ref = inputs[0]
	} else {
		return problem(422, "InvalidRequest", "inference task requires at least one input")
	}
	creator, err := store.One(q.Ctx, q.Tx, `SELECT jsonb_build_object('role',role_id) FROM project_members WHERE project_id=$1 AND agent_id=$2`, q.Project, t["created_by_agent_id"])
	if err != nil {
		return err
	}
	copyQ := *q
	copyQ.Agent = text(t, "created_by_agent_id")
	copyQ.Role = text(creator, "role")
	t["_sender_session"] = t["sender_session_ref"]
	return s.event(&copyQ, "inference.request", t, target, ref, M{"subject": t["subject"], "input_refs": inputs}, nil)
}
func (s *Server) createTask(q *Request) (any, int, error) {
	if e := validSubject(q); e != nil {
		return nil, 0, e
	}
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "use an agent credential for tasks")
	}
	if value, present := q.Body["deadline"]; present && value != nil {
		deadline, err := time.Parse(time.RFC3339Nano, text(q.Body, "deadline"))
		if err != nil || !deadline.After(time.Now()) {
			return nil, 0, problem(422, "InvalidDeadline", "deadline must be a future RFC 3339 timestamp")
		}
	}
	role, agent := text(q.Body, "assigned_role"), text(q.Body, "assigned_agent")
	module := text(q.Body, "module_id")
	parent := text(q.Body, "parent_task_id")
	trace := text(q.Body, "trace_id")
	depth := 1
	if parent != "" {
		p, err := s.loadTask(q, parent)
		if err != nil {
			return nil, 0, err
		}
		if text(p, "trace_id") != trace {
			return nil, 0, problem(422, "CrossTrace", "parent trace mismatch")
		}
		depth = num(p, "delegation_depth", 0) + 1
		if module == "" {
			module = text(p, "module_id")
		}
	}
	if module == "" {
		module = "default"
	}
	if role == "" && agent == "" {
		return nil, 0, problem(422, "InvalidRequest", "assignment required")
	}
	var actual, actualModule string
	e := q.Tx.QueryRow(q.Ctx, `SELECT role_id,module_id FROM project_members WHERE project_id=$1 AND ($2='' OR agent_id=$2) AND ($3='' OR role_id=$3) AND ($4='' OR module_id=$4) LIMIT 1`, q.Project, agent, role, module).Scan(&actual, &actualModule)
	if e != nil {
		return nil, 0, problem(422, "InvalidAssignment", "target must be a project member with the requested role")
	}
	module = actualModule
	if role == "" {
		role = actual
	}
	var depthLimit int
	e = q.Tx.QueryRow(q.Ctx, `SELECT COALESCE((configuration->>'max_delegation_depth')::int,5) FROM project_details WHERE project_id=$1`, q.Project).Scan(&depthLimit)
	if e != nil {
		return nil, 0, e
	}
	if depth > depthLimit {
		return nil, 0, problem(422, "DelegationLimit", "delegation depth exceeded")
	}
	inputs := list(q.Body, "inputs")
	if len(inputs) == 0 || len(inputs) > 100 {
		return nil, 0, problem(422, "InvalidRequest", "1..100 exact inputs required")
	}
	tid, e := store.ID(q.Ctx, q.Tx, q.Project, "TASK-")
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO tasks(project_id,task_id,trace_id,parent_task_id,kind,subject,description,created_by_agent_id,module_id,assigned_role,assigned_agent_id,status,max_attempts,delegation_depth,deadline) VALUES($1,$2,$3,$4,'inference',$5,$6,$7,$8,$9,$10,'created',$11,$12,$13)`, q.Project, tid, trace, nullable(parent), text(q.Body, "subject"), text(q.Body, "description"), q.Agent, module, role, nullable(agent), num(q.Body, "max_attempts", 3), depth, nullable(text(q.Body, "deadline")))
	if e != nil {
		return nil, 0, e
	}
	if parent != "" && !q.Admin {
		_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET sender_session_ref=(SELECT session_ref FROM task_attempts WHERE project_id=$1 AND task_id=$3 AND agent_id=$4 AND outcome='running' AND lease_expires_at>clock_timestamp() AND runner_generation::text=$5) WHERE project_id=$1 AND task_id=$2`, q.Project, tid, parent, q.Agent, q.HTTP.Header.Get(runnerHeader))
		if e != nil {
			return nil, 0, e
		}
	}
	for _, input := range inputs {
		ref, ok := input.(map[string]any)
		if !ok {
			return nil, 0, problem(422, "InvalidRequest", "exact reference required")
		}
		var inputTrace string
		if e = q.Tx.QueryRow(q.Ctx, `SELECT trace_id FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, text(ref, "id"), text(ref, "revision")).Scan(&inputTrace); e != nil || inputTrace != trace {
			return nil, 0, problem(422, "InvalidInput", "input must be a reserved or published revision in the task trace")
		}
		if _, e = q.Tx.Exec(q.Ctx, `INSERT INTO task_inputs VALUES($1,$2,$3,$4)`, q.Project, tid, text(ref, "id"), text(ref, "revision")); e != nil {
			return nil, 0, e
		}
	}
	if e = s.release(q); e != nil {
		return nil, 0, e
	}
	t, e := s.loadTask(q, tid)
	return t, 201, e
}
func (s *Server) release(q *Request) error {
	rows, e := q.Tx.Query(q.Ctx, `UPDATE tasks t SET status='pending' WHERE project_id=$1 AND status='created' AND NOT EXISTS(SELECT 1 FROM task_inputs i LEFT JOIN document_revisions r ON r.project_id=i.project_id AND r.document_id=i.document_id AND r.revision=i.revision WHERE i.project_id=t.project_id AND i.task_id=t.task_id AND (r.status IS DISTINCT FROM 'published')) RETURNING task_id`, q.Project)
	if e != nil {
		return e
	}
	ids := []string{}
	for rows.Next() {
		var id string
		if e = rows.Scan(&id); e != nil {
			rows.Close()
			return e
		}
		ids = append(ids, id)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	for _, id := range ids {
		t, e := s.loadTask(q, id)
		if e != nil {
			return e
		}
		if e = s.requestEvent(q, t); e != nil {
			return e
		}
	}
	return nil
}
func (s *Server) executable(q *Request, t M) error {
	if q.Admin {
		return problem(403, "Forbidden", "agent execution credential required")
	}
	if text(t, "assigned_agent_id") != "" {
		if text(t, "assigned_agent_id") != q.Agent {
			return problem(403, "Forbidden", "different assigned agent")
		}
	} else if text(t, "assigned_role") != q.Role {
		return problem(403, "Forbidden", "different assigned role")
	}
	return nil
}
func (s *Server) attempt(q *Request) (any, int, error) {
	id := param(q, "tid")
	t, e := s.loadTask(q, id)
	if e != nil {
		return nil, 0, e
	}
	if e = s.executable(q, t); e != nil {
		return nil, 0, e
	}
	if text(t, "status") == "running" {
		return nil, 0, problem(409, "LeaseConflict", "task has a live or expiring attempt")
	}
	if worker := text(t, "bound_worker_agent_id"); worker != "" && worker != q.Agent {
		return nil, 0, problem(409, "SupersededDelivery", "task is bound to another worker")
	}
	if text(t, "status") != "pending" {
		return nil, 0, problem(409, "LeaseConflict", "task is not pending")
	}
	var maxConcurrency, running int
	if e = q.Tx.QueryRow(q.Ctx, `SELECT max_concurrency FROM agents WHERE agent_id=$1 FOR UPDATE`, q.Agent).Scan(&maxConcurrency); e != nil {
		return nil, 0, e
	}
	if e = q.Tx.QueryRow(q.Ctx, `SELECT count(*) FROM task_attempts WHERE agent_id=$1 AND outcome='running'`, q.Agent).Scan(&running); e != nil {
		return nil, 0, e
	}
	if running >= maxConcurrency {
		return nil, 0, problem(409, "WorkerBusy", "agent is at configured concurrency")
	}
	generation, e := s.claimRunner(q)
	if e != nil {
		return nil, 0, e
	}
	workerID := text(q.Body, "worker_id")
	if workerID == "" {
		workerID = q.Agent
	}
	if !protocol.Token.MatchString(workerID) {
		return nil, 0, problem(422, "InvalidRequest", "invalid worker_id")
	}
	if text(t, "bound_worker_id") == q.Agent && text(t, "bound_worker_agent_id") == q.Agent {
		workerID = q.Agent
	}
	if bound := text(t, "bound_worker_id"); bound != "" && bound != workerID {
		return nil, 0, problem(409, "SupersededDelivery", "task is bound to another worker context")
	}
	var busy bool
	if e = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM task_attempts WHERE project_id=$1 AND agent_id=$2 AND worker_id=$3 AND outcome='running')`, q.Project, q.Agent, workerID).Scan(&busy); e != nil {
		return nil, 0, e
	}
	if busy {
		return nil, 0, problem(409, "WorkerBusy", "worker already has an executing task")
	}
	if messageID := text(q.Body, "message_id"); messageID != "" {
		var currentDelivery bool
		err := q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM messages WHERE project_id=$1 AND task_id=$2 AND message_id=$3 AND envelope->>'type'='inference.request' AND (envelope->>'attempt')::int=$4)`, q.Project, id, messageID, num(t, "attempt_count", 0)).Scan(&currentDelivery)
		if err != nil {
			return nil, 0, err
		}
		if !currentDelivery {
			return nil, 0, problem(409, "SupersededDelivery", "task delivery is no longer current")
		}
	}
	if deadline, ok := t["deadline"].(string); ok {
		d, _ := time.Parse(time.RFC3339Nano, deadline)
		if !d.After(time.Now()) {
			return nil, 0, problem(409, "DeadlineExceeded", "task deadline passed")
		}
	}
	n := num(t, "attempt_count", 0) + 1
	var failures int
	if e = q.Tx.QueryRow(q.Ctx, `SELECT count(*) FROM task_attempts WHERE project_id=$1 AND task_id=$2 AND outcome IN ('failed','timed_out')`, q.Project, id).Scan(&failures); e != nil {
		return nil, 0, e
	}
	if failures >= num(t, "max_attempts", 3) {
		return nil, 0, problem(409, "AttemptsExhausted", "attempt limit reached")
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='running',attempt_count=$3,bound_worker_id=$4,bound_worker_agent_id=$5,updated_at=now() WHERE project_id=$1 AND task_id=$2`, q.Project, id, n, workerID, q.Agent)
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO task_attempts(project_id,task_id,attempt,agent_id,worker_id,lease_expires_at,runner_generation,session_ref) VALUES($1,$2,$3,$4,$5,LEAST(now()+make_interval(secs=>$6),COALESCE((SELECT deadline FROM tasks WHERE project_id=$1 AND task_id=$2),'infinity'::timestamptz)),$7,(SELECT session_ref FROM task_attempts WHERE project_id=$1 AND task_id=$2 ORDER BY attempt DESC LIMIT 1))`, q.Project, id, n, q.Agent, workerID, s.Config.LeaseSeconds, nullable(generation))
	if e != nil {
		return nil, 0, e
	}
	a, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(a)-'runner_generation' FROM task_attempts a WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n)
	if e == nil {
		t["attempt_count"] = float64(n)
		t["bound_worker_id"] = workerID
		t["bound_worker_agent_id"] = q.Agent
		e = s.event(q, "task.accepted", t, M{"role": q.Role}, nil, M{"attempt": n, "agent_id": q.Agent}, nil)
	}
	return a, 201, e
}
func (s *Server) active(q *Request, t M, n int) error {
	if text(t, "status") != "running" {
		return problem(409, "LeaseConflict", "task is not running")
	}
	var ok bool
	e := q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM task_attempts a JOIN tasks t USING(project_id,task_id) WHERE project_id=$1 AND task_id=$2 AND attempt=$3 AND agent_id=$4 AND worker_id=t.bound_worker_id AND outcome='running' AND lease_expires_at>clock_timestamp() AND (t.deadline IS NULL OR t.deadline>clock_timestamp()) AND (a.runner_generation IS NULL OR EXISTS(SELECT 1 FROM worker_runners w WHERE w.project_id=a.project_id AND w.agent_id=a.agent_id AND w.generation=a.runner_generation AND w.generation::text=$5 AND w.expires_at>clock_timestamp())))`, q.Project, t["task_id"], n, q.Agent, q.HTTP.Header.Get(runnerHeader)).Scan(&ok)
	if e != nil {
		return e
	}
	if !ok {
		return problem(409, "LeaseConflict", "attempt is not owned by caller or lease expired")
	}
	return nil
}
func (s *Server) attemptAction(q *Request) (any, int, error) {
	id := param(q, "tid")
	n, e := strconv.Atoi(param(q, "attempt"))
	if e != nil {
		return nil, 0, problem(422, "InvalidRequest", "invalid attempt")
	}
	t, e := s.loadTask(q, id)
	if e != nil {
		return nil, 0, e
	}
	if e = s.executable(q, t); e != nil {
		return nil, 0, e
	}
	if e = s.active(q, t, n); e != nil {
		return nil, 0, e
	}
	action := q.HTTP.URL.Path[stringsLastSlash(q.HTTP.URL.Path)+1:]
	switch action {
	case "recheck":
		return s.requestRecheck(q, t, n)
	case "session":
		return s.setSession(q, t, n)
	case "progress":
		if e = s.reportActivity(q, id, n); e != nil {
			return nil, 0, e
		}
		_, e = q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET lease_expires_at=LEAST(clock_timestamp()+make_interval(secs=>$4),COALESCE((SELECT deadline FROM tasks WHERE project_id=$1 AND task_id=$2),'infinity'::timestamptz)) WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n, s.Config.LeaseSeconds)
		if e == nil && (q.Body["note"] != nil || q.Body["percent"] != nil) {
			payload := M{"attempt": n}
			if note := []rune(text(q.Body, "note")); len(note) != 0 {
				payload["note"] = string(note[:min(len(note), 500)])
			}
			if percent, ok := q.Body["percent"].(float64); ok && percent >= 0 && percent <= 100 {
				payload["percent"] = percent
			}
			e = s.event(q, "task.progress", t, M{"role": q.Role}, nil, payload, nil)
		}
	case "complete":
		ref, ok := q.Body["result"].(map[string]any)
		if !ok {
			return nil, 0, problem(422, "NotPublished", "result required")
		}
		var valid bool
		e = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND revision=$3 AND task_id=$4 AND status='published')`, q.Project, text(ref, "id"), text(ref, "revision"), id).Scan(&valid)
		if e != nil {
			return nil, 0, e
		}
		if !valid {
			return nil, 0, problem(422, "NotPublished", "result must be published for this task")
		}
		_, e = q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome='succeeded',ended_at=now() WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n)
		if e != nil {
			return nil, 0, e
		}
		_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='completed',result_document_id=$3,result_revision=$4 WHERE project_id=$1 AND task_id=$2`, q.Project, id, text(ref, "id"), text(ref, "revision"))
		if e == nil {
			e = s.event(q, "inference.completed", t, M{"agent_id": t["created_by_agent_id"]}, ref, M{"result": ref}, requestMessage(q, t, n-1))
		}
	case "fail":
		retry, _ := q.Body["retryable"].(bool)
		e = s.failAttempt(q, t, n, text(q.Body, "error"), retry, "failed")
	}
	if e != nil {
		return nil, 0, e
	}
	v, e := s.loadTask(q, id)
	return v, 200, e
}
func stringsLastSlash(s string) int {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == '/' {
			return i
		}
	}
	return -1
}
func (s *Server) failAttempt(q *Request, t M, n int, reason string, retry bool, outcome string) error {
	_, e := q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome=$4,ended_at=now(),error=$5 WHERE project_id=$1 AND task_id=$2 AND attempt=$3 AND outcome='running'`, q.Project, t["task_id"], n, outcome, reason)
	if e != nil {
		return e
	}
	var failures int
	if e = q.Tx.QueryRow(q.Ctx, `SELECT count(*) FROM task_attempts WHERE project_id=$1 AND task_id=$2 AND outcome IN ('failed','timed_out')`, q.Project, t["task_id"]).Scan(&failures); e != nil {
		return e
	}
	final := !retry || failures >= num(t, "max_attempts", 3)
	status := "pending"
	if final {
		status = "failed"
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status=$3 WHERE project_id=$1 AND task_id=$2`, q.Project, t["task_id"], status)
	if e != nil {
		return e
	}
	if !final {
		if e = s.requestEvent(q, t); e != nil {
			return e
		}
		_, e = q.Tx.Exec(q.Ctx, `UPDATE outbox SET next_attempt_at=now()+make_interval(secs=>$3) WHERE project_id=$1 AND payload->>'task_id'=$2 AND payload->>'type'='inference.request' AND status='pending' AND (payload->>'attempt')::int=$4`, q.Project, t["task_id"], min(1<<min(n, 8), 300), n)
		if e != nil {
			return e
		}
	}
	return s.event(q, "task.failed", t, M{"agent_id": t["created_by_agent_id"]}, nil, M{"attempt": n, "error": reason, "retryable": retry, "final": final}, requestMessage(q, t, n-1))
}

func requestMessage(q *Request, task M, delivery int) any {
	var id string
	if q.Tx.QueryRow(q.Ctx, `SELECT message_id::text FROM messages WHERE project_id=$1 AND task_id=$2 AND envelope->>'type'='inference.request' AND (envelope->>'attempt')::int=$3 ORDER BY created_at DESC LIMIT 1`, q.Project, task["task_id"], max(0, delivery)).Scan(&id) == nil {
		return id
	}
	return task["request_id"]
}
func (s *Server) cancel(q *Request) (any, int, error) {
	t, e := s.loadTask(q, param(q, "tid"))
	if e != nil {
		return nil, 0, e
	}
	if !q.Admin && q.Agent != text(t, "created_by_agent_id") {
		return nil, 0, problem(403, "Forbidden", "only creator may cancel")
	}
	if text(t, "status") == "completed" || text(t, "status") == "failed" || text(t, "status") == "cancelled" {
		return nil, 0, problem(409, "TerminalTask", "task terminal")
	}
	agents, e := store.Many(q.Ctx, q.Tx, `SELECT jsonb_build_object('agent_id',agent_id) FROM task_attempts WHERE project_id=$1 AND task_id=$2 AND outcome='running'`, q.Project, t["task_id"])
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='cancelled' WHERE project_id=$1 AND task_id=$2`, q.Project, t["task_id"])
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome='cancelled',ended_at=now() WHERE project_id=$1 AND task_id=$2 AND outcome='running'`, q.Project, t["task_id"])
	if e != nil {
		return nil, 0, e
	}
	for _, a := range agents {
		if e = s.event(q, "task.cancel", t, a, nil, M{"reason": text(q.Body, "reason")}, nil); e != nil {
			return nil, 0, e
		}
	}
	return M{"status": "cancelled"}, 200, nil
}
