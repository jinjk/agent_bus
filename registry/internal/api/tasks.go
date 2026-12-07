package api

import (
	"agentbus/registry/internal/natsx"
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/store"
	"fmt"
	"strconv"
)

// publishAgentMsg validates a canonical agent_msg, persists it in messages, and enqueues it to outbox.
func (s *Server) publishAgentMsg(q *Request, subject string, msg M, task M) error {
	encoded := jsonBytes(msg)
	if len(encoded) > protocol.MaxMessage {
		return problem(422, "EnvelopeTooLarge", "message exceeds 64 KiB")
	}
	if err := protocol.ValidateAgentMsg(msg); err != nil {
		return problem(422, "InvalidMessage", err.Error())
	}
	id := text(msg, "id")
	taskID := text(msg, "task_id")
	traceID := text(msg, "trace_id")
	replyTo := text(msg, "reply_to")
	content := text(msg, "content")
	action := text(msg, "action")
	var filesJSON any
	if rawFiles, ok := msg["files"]; ok && rawFiles != nil {
		filesJSON = jsonBytes(rawFiles)
	}
	markdown := fmt.Sprintf("## %s\n\n%s\n", subject, content)
	if _, e := q.Tx.Exec(q.Ctx, `
		INSERT INTO messages(message_id,project_id,trace_id,task_id,envelope,markdown,reply_to,from_endpoint,to_endpoint,content,action,files,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,clock_timestamp())`,
		id, q.Project, traceID, taskID, encoded, markdown, replyTo, jsonBytes(msg["from"]), jsonBytes(msg["to"]), content, nullable(action), filesJSON,
	); e != nil {
		return e
	}
	if task != nil {
		task["_event_id"] = id
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO outbox(event_id,project_id,subject,payload) VALUES($1,$2,$3,$4)`, id, q.Project, subject, encoded)
	return e
}

// event adapts internal lifecycle notifications to canonical agent_msg delivery on c- or t- subjects.
func (s *Server) event(q *Request, typ string, task M, target M, _ any, payload M, _ any) error {
	var id string
	if e := q.Tx.QueryRow(q.Ctx, `SELECT gen_random_uuid()::text`).Scan(&id); e != nil {
		return e
	}
	taskID := text(task, "task_id")
	traceID := text(task, "trace_id")
	if traceID == "" {
		traceID = "trace-default"
	}
	taskSubject := natsx.TaskQueueSubject(taskID)
	fromEP := M{"role_id": q.Role}
	if protocol.WorkerID.MatchString(q.Agent) {
		fromEP["worker_id"] = q.Agent
	}
	toRole := text(target, "role_id")
	if toRole == "" {
		toRole = text(target, "role")
	}
	if toRole == "" {
		toRole = text(task, "assigned_role")
	}
	toEP := M{"role_id": toRole}
	if w := text(target, "worker_id"); protocol.WorkerID.MatchString(w) {
		toEP["worker_id"] = w
	} else if a := text(target, "agent_id"); protocol.WorkerID.MatchString(a) {
		toEP["worker_id"] = a
	}
	content := typ
	if payload != nil {
		if s := text(payload, "content"); s != "" {
			content = s
		} else if s := text(payload, "subject"); s != "" {
			content = s
		} else if s := text(payload, "reason"); s != "" {
			content = s
		} else if s := text(payload, "error"); s != "" {
			content = s
		} else if s := text(payload, "question"); s != "" {
			content = s
		} else if s := text(payload, "answer"); s != "" {
			content = s
		}
	}
	msg := M{
		"id":       id,
		"task_id":  taskID,
		"trace_id": traceID,
		"reply_to": taskSubject,
		"from":     fromEP,
		"to":       toEP,
		"content":  content,
	}
	if typ == "task.cancel" || typ == "task.close" {
		msg["action"] = "close"
	}
	subject := taskSubject
	if typ == "inference.request" && text(task, "bound_worker_id") == "" {
		if roleSub := natsx.RoleQueueSubject(q.Project, text(task, "module_id"), toRole); roleSub != "" {
			subject = roleSub
		}
	}
	return s.publishAgentMsg(q, subject, msg, task)
}

func (s *Server) loadTask(q *Request, id string) (M, error) {
	return store.One(q.Ctx, q.Tx, `
		SELECT to_jsonb(t)||jsonb_build_object(
			'id', t.task_id,
			'role_id', t.assigned_role,
			'worker_id', COALESCE(t.bound_worker_id, t.assigned_agent_id, ''),
			'files', COALESCE((SELECT jsonb_agg(f.file_name ORDER BY f.seq_number) FROM task_md_files f WHERE f.project_id=t.project_id AND f.task_id=t.task_id AND f.status='published'),'[]'::jsonb),
			'attempts', COALESCE((SELECT jsonb_agg((to_jsonb(a)-'runner_generation') ORDER BY a.attempt) FROM task_attempts a WHERE a.project_id=t.project_id AND a.task_id=t.task_id),'[]'::jsonb)
		) FROM tasks t WHERE project_id=$1 AND task_id=$2`, q.Project, id)
}

func (s *Server) task(q *Request) (any, int, error) {
	v, e := s.loadTask(q, param(q, "tid"))
	return v, 200, e
}

func (s *Server) requestEvent(q *Request, t M) error {
	target := M{"role_id": t["assigned_role"]}
	if worker := text(t, "bound_worker_id"); worker != "" {
		target["worker_id"] = worker
	}
	return s.event(q, "inference.request", t, target, nil, M{"content": text(t, "subject")}, nil)
}

func (s *Server) createTask(q *Request) (any, int, error) {
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "use a worker credential for tasks")
	}
	name := text(q.Body, "name")
	if name == "" {
		name = text(q.Body, "subject")
	}
	if name == "" {
		return nil, 0, problem(422, "InvalidRequest", "task name required")
	}
	roleID := text(q.Body, "role_id")
	if roleID == "" {
		roleID = text(q.Body, "assigned_role")
	}
	moduleID := text(q.Body, "module_id")
	if !protocol.RoleID.MatchString(roleID) || !protocol.ModuleID.MatchString(moduleID) {
		return nil, 0, problem(422, "InvalidRequest", "valid module_id and role_id required")
	}
	var projectName, moduleName, roleName string
	if e := q.Tx.QueryRow(q.Ctx, `SELECT p.name, m.name, r.name FROM projects p JOIN modules m ON m.project_id=p.project_id AND m.module_id=$2 JOIN roles r ON r.role_id=$3 WHERE p.project_id=$1`, q.Project, moduleID, roleID).Scan(&projectName, &moduleName, &roleName); e != nil {
		return nil, 0, problem(422, "InvalidAssignment", "module or role not found in project")
	}
	var rawUUID string
	if e := q.Tx.QueryRow(q.Ctx, `SELECT gen_random_uuid()::text`).Scan(&rawUUID); e != nil {
		return nil, 0, e
	}
	tid := "task-" + rawUUID
	traceID := text(q.Body, "trace_id")
	if traceID == "" {
		traceID = "trace-" + rawUUID[:8]
	}
	if _, e := q.Tx.Exec(q.Ctx, `INSERT INTO traces(project_id,trace_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, q.Project, traceID); e != nil {
		return nil, 0, e
	}
	workspacePath := projectName + "/" + moduleName + "/" + roleName + "/" + tid
	labels := q.Body["labels"]
	if labels == nil {
		labels = M{}
	}
	_, e := q.Tx.Exec(q.Ctx, `
		INSERT INTO tasks(project_id,task_id,trace_id,kind,name,subject,description,labels,created_by_agent_id,module_id,assigned_role,workspace_path,agent_session_id,status,max_attempts,delegation_depth,next_file_seq)
		VALUES($1,$2,$3,'inference',$4,$4,$5,$6,$7,$8,$9,$10,$11,'pending',$12,1,$13)`,
		q.Project, tid, traceID, name, text(q.Body, "description"), jsonBytes(labels), q.Agent, moduleID, roleID, workspacePath, nullable(text(q.Body, "agent_session_id")), num(q.Body, "max_attempts", 3), protocol.MinFileSeq,
	)
	if e != nil {
		return nil, 0, e
	}
	t, e := s.loadTask(q, tid)
	if e != nil {
		return nil, 0, e
	}
	if e = s.requestEvent(q, t); e != nil {
		return nil, 0, e
	}
	return t, 201, nil
}

// postTaskMessage handles POST /v1/projects/{pid}/tasks/{tid}/messages.
// Validates agent_msg, persists it, publishes to t-<task_id>, and releases runtime queue on action=="close".
func (s *Server) postTaskMessage(q *Request) (any, int, error) {
	tid := param(q, "tid")
	t, e := s.loadTask(q, tid)
	if e != nil {
		return nil, 0, e
	}
	msg := M{}
	for k, v := range q.Body {
		msg[k] = v
	}
	if text(msg, "id") == "" {
		var id string
		if e := q.Tx.QueryRow(q.Ctx, `SELECT gen_random_uuid()::text`).Scan(&id); e != nil {
			return nil, 0, e
		}
		msg["id"] = id
	}
	msg["task_id"] = tid
	if text(msg, "trace_id") == "" {
		msg["trace_id"] = text(t, "trace_id")
	}
	taskSubject := natsx.TaskQueueSubject(tid)
	if text(msg, "reply_to") == "" {
		msg["reply_to"] = taskSubject
	}
	if e = s.publishAgentMsg(q, taskSubject, msg, t); e != nil {
		return nil, 0, e
	}
	if text(msg, "action") == "close" {
		if _, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='completed', updated_at=now() WHERE project_id=$1 AND task_id=$2 AND status NOT IN ('completed','failed','cancelled')`, q.Project, tid); e != nil {
			return nil, 0, e
		}
		if s.Bus != nil {
			_ = s.Bus.CloseTaskQueue(tid)
		}
	}
	return msg, 201, nil
}

func (s *Server) executable(q *Request, t M) error {
	if q.Admin {
		return problem(403, "Forbidden", "worker execution credential required")
	}
	if text(t, "assigned_role") != q.Role {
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
	if text(t, "status") != "pending" {
		return nil, 0, problem(409, "LeaseConflict", "task is not pending")
	}
	workerID := text(q.Body, "worker_id")
	if workerID == "" {
		workerID = q.Agent
	}
	if !protocol.WorkerID.MatchString(workerID) {
		return nil, 0, problem(422, "InvalidRequest", "invalid worker_id")
	}
	generation, e := s.claimRunner(q)
	if e != nil {
		return nil, 0, e
	}
	n := num(t, "attempt_count", 0) + 1
	_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='running',attempt_count=$3,bound_worker_id=$4,bound_worker_agent_id=$5,updated_at=now() WHERE project_id=$1 AND task_id=$2`, q.Project, id, n, workerID, q.Agent)
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO task_attempts(project_id,task_id,attempt,agent_id,worker_id,lease_expires_at,runner_generation) VALUES($1,$2,$3,$4,$5,now()+make_interval(secs=>$6),$7)`, q.Project, id, n, q.Agent, workerID, s.Config.LeaseSeconds, nullable(generation))
	if e != nil {
		return nil, 0, e
	}
	if s.Bus != nil {
		_ = s.Bus.ProvisionTaskQueue(id)
	}
	a, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(a)-'runner_generation' FROM task_attempts a WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n)
	return a, 201, e
}

func requestMessage(q *Request, task M, _ int) any {
	var id string
	if q.Tx.QueryRow(q.Ctx, `SELECT message_id::text FROM messages WHERE project_id=$1 AND task_id=$2 ORDER BY created_at DESC LIMIT 1`, q.Project, task["task_id"]).Scan(&id) == nil {
		return id
	}
	return task["request_id"]
}

func (s *Server) active(q *Request, t M, n int) error {
	if text(t, "status") != "running" {
		return problem(409, "LeaseConflict", "task is not running")
	}
	var ok bool
	e := q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM task_attempts a JOIN tasks t USING(project_id,task_id) WHERE project_id=$1 AND task_id=$2 AND attempt=$3 AND agent_id=$4 AND outcome='running' AND lease_expires_at>clock_timestamp())`, q.Project, t["task_id"], n, q.Agent).Scan(&ok)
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
		_, e = q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET lease_expires_at=clock_timestamp()+make_interval(secs=>$4) WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n, s.Config.LeaseSeconds)
	case "complete":
		_, e = q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome='succeeded',ended_at=now() WHERE project_id=$1 AND task_id=$2 AND attempt=$3`, q.Project, id, n)
		if e != nil {
			return nil, 0, e
		}
		_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='completed', updated_at=now() WHERE project_id=$1 AND task_id=$2`, q.Project, id)
		if e == nil {
			e = s.event(q, "task.close", t, M{"role_id": q.Role, "worker_id": t["created_by_agent_id"]}, nil, M{"content": "task completed"}, nil)
		}
		if e == nil && s.Bus != nil {
			_ = s.Bus.CloseTaskQueue(id)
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
		return s.requestEvent(q, t)
	}
	if s.Bus != nil {
		_ = s.Bus.CloseTaskQueue(text(t, "task_id"))
	}
	return s.event(q, "task.failed", t, M{"role_id": t["assigned_role"], "worker_id": t["created_by_agent_id"]}, nil, M{"error": reason}, nil)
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
	_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET status='cancelled', updated_at=now() WHERE project_id=$1 AND task_id=$2`, q.Project, t["task_id"])
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE task_attempts SET outcome='cancelled',ended_at=now() WHERE project_id=$1 AND task_id=$2 AND outcome='running'`, q.Project, t["task_id"])
	if e != nil {
		return nil, 0, e
	}
	if e = s.event(q, "task.cancel", t, M{"role_id": t["assigned_role"], "worker_id": t["bound_worker_id"]}, nil, M{"reason": text(q.Body, "reason")}, nil); e != nil {
		return nil, 0, e
	}
	if s.Bus != nil {
		_ = s.Bus.CloseTaskQueue(text(t, "task_id"))
	}
	return M{"status": "cancelled"}, 200, nil
}
