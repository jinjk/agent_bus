package api

import (
	"agentbus/registry/internal/natsx"
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/store"
)

func (s *Server) createProject(q *Request) (any, int, error) {
	p := text(q.Body, "project_id")
	name := text(q.Body, "name")
	if !protocol.Project.MatchString(p) || name == "" {
		return nil, 0, problem(422, "InvalidRequest", "valid project_id and name required")
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO projects(project_id,name,description) VALUES($1,$2,$3)`, p, name, text(q.Body, "description"))
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO project_details(project_id,storage_prefix,instructions,configuration) VALUES($1,$2,$3,$4)`, p, "s3://"+s.Config.S3Bucket+"/"+p+"/", text(q.Body, "instructions"), jsonBytes(configBody(q.Body)))
	return M{"project_id": p}, 201, e
}
func configBody(m M) M {
	c, _ := m["configuration"].(map[string]any)
	if c == nil {
		return M{}
	}
	return c
}
func (s *Server) project(q *Request) (any, int, error) {
	v, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(p)||to_jsonb(d) FROM projects p JOIN project_details d USING(project_id) WHERE project_id=$1`, q.Project)
	return v, 200, e
}
func (s *Server) patchProject(q *Request) (any, int, error) {
	_, e := q.Tx.Exec(q.Ctx, `UPDATE project_details SET instructions=COALESCE($2,instructions),repository_url=COALESCE($3,repository_url),configuration=configuration||$4 WHERE project_id=$1`, q.Project, nullable(text(q.Body, "instructions")), nullable(text(q.Body, "repository_url")), jsonBytes(configBody(q.Body)))
	if e != nil {
		return nil, 0, e
	}
	return s.project(q)
}
func (s *Server) directory(q *Request) (any, int, error) {
	v, e := store.One(q.Ctx, q.Tx, `SELECT jsonb_build_object('shared',jsonb_build_object('directory',d.storage_prefix),'local',jsonb_build_object('directory',COALESCE(m.local_directory,''))) FROM project_details d LEFT JOIN project_members m ON m.project_id=d.project_id AND m.agent_id=$2 WHERE d.project_id=$1`, q.Project, q.Agent)
	return v, 200, e
}
func (s *Server) createAgent(q *Request) (any, int, error) {
	a := text(q.Body, "agent_id")
	if !protocol.Token.MatchString(a) || text(q.Body, "name") == "" {
		return nil, 0, problem(422, "InvalidRequest", "valid agent_id and name required")
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO agents(agent_id,name,description,capabilities,max_concurrency) VALUES($1,$2,$3,$4,$5)`, a, text(q.Body, "name"), text(q.Body, "description"), jsonBytes(list(q.Body, "capabilities")), num(q.Body, "max_concurrency", 1))
	return M{"agent_id": a}, 201, e
}
func (s *Server) agent(q *Request) (any, int, error) {
	a := param(q, "aid")
	if !q.Admin && a != q.Agent {
		return nil, 0, problem(404, "NotFound", "use project member discovery")
	}
	v, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(a) FROM agents a WHERE agent_id=$1`, a)
	return v, 200, e
}
func (s *Server) heartbeat(q *Request) (any, int, error) {
	a := param(q, "aid")
	if !q.Admin && a != q.Agent {
		return nil, 0, problem(403, "Forbidden", "identity mismatch")
	}
	_, e := q.Tx.Exec(q.Ctx, `UPDATE agents SET status='online',last_heartbeat=now(),updated_at=now() WHERE agent_id=$1 AND status<>'disabled'`, a)
	return M{"status": "online"}, 200, e
}
func (s *Server) putRole(q *Request) (any, int, error) {
	r := param(q, "role")
	if !protocol.Token.MatchString(r) {
		return nil, 0, problem(422, "InvalidRequest", "invalid role")
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO roles(role_id,name,instructions,permissions) VALUES($1,$2,$3,$4) ON CONFLICT(role_id) DO UPDATE SET name=EXCLUDED.name,instructions=EXCLUDED.instructions,permissions=EXCLUDED.permissions`, r, r, text(q.Body, "instructions"), jsonBytes(list(q.Body, "permissions")))
	return M{"role": r}, 200, e
}
func (s *Server) role(q *Request) (any, int, error) {
	v, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(r) FROM roles r WHERE role_id=$1`, param(q, "role"))
	return v, 200, e
}
func (s *Server) putMember(q *Request) (any, int, error) {
	a, r := param(q, "aid"), text(q.Body, "role")
	module := text(q.Body, "module_id")
	if module == "" {
		module = "default"
	}
	if !protocol.Token.MatchString(a) || !protocol.Token.MatchString(r) || !protocol.Token.MatchString(module) {
		return nil, 0, problem(422, "InvalidRequest", "invalid agent or role")
	}
	if _, e := q.Tx.Exec(q.Ctx, `INSERT INTO modules(project_id,module_id,name) VALUES($1,$2,$2) ON CONFLICT DO NOTHING`, q.Project, module); e != nil {
		return nil, 0, e
	}
	if _, e := q.Tx.Exec(q.Ctx, `INSERT INTO module_roles(project_id,module_id,role_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, q.Project, module, r); e != nil {
		return nil, 0, e
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO project_members(project_id,agent_id,role_id,module_id,local_directory,permissions) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(project_id,agent_id) DO UPDATE SET role_id=EXCLUDED.role_id,module_id=EXCLUDED.module_id,local_directory=EXCLUDED.local_directory,permissions=EXCLUDED.permissions`, q.Project, a, r, module, text(q.Body, "local_directory"), jsonBytes(list(q.Body, "permissions")))
	if e != nil {
		return nil, 0, e
	}
	// Background provisioning is retried independently; durable DB membership remains authoritative.
	roleConsumer, directConsumer := natsx.ConsumerNames(q.Project, module, r, a)
	result := M{"agent_id": a, "module_id": module, "role": r, "role_consumer": roleConsumer, "direct_consumer": directConsumer}
	if module == "default" {
		result["legacy_role_consumer"] = natsx.LegacyRoleConsumerName(q.Project, r)
	}
	return result, 200, nil
}
func (s *Server) me(q *Request) (any, int, error) {
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "admin has no membership")
	}
	q.Member["role_consumer"], q.Member["direct_consumer"] = natsx.ConsumerNames(q.Project, text(q.Member, "module_id"), q.Role, q.Agent)
	if text(q.Member, "module_id") == "default" {
		q.Member["legacy_role_consumer"] = natsx.LegacyRoleConsumerName(q.Project, q.Role)
	}
	return q.Member, 200, nil
}
func (s *Server) members(q *Request) (any, int, error) {
	v, e := store.Many(q.Ctx, q.Tx, `SELECT to_jsonb(m)||jsonb_build_object('name',a.name,'capabilities',a.capabilities,'status',a.status) FROM project_members m JOIN agents a USING(agent_id) WHERE project_id=$1 AND ($2='' OR module_id=$2) AND ($3='' OR role_id=$3) AND m.agent_id>$4 ORDER BY m.agent_id LIMIT $5`, q.Project, q.HTTP.URL.Query().Get("module"), q.HTTP.URL.Query().Get("role"), q.HTTP.URL.Query().Get("cursor"), limit(q))
	return M{"items": v}, 200, e
}
