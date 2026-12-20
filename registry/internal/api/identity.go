package api

import (
	"agentbus/registry/internal/natsx"
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/store"
)

func (s *Server) createProject(q *Request) (any, int, error) {
	p := text(q.Body, "id")
	if p == "" {
		p = text(q.Body, "project_id")
	}
	name := text(q.Body, "name")
	if !protocol.ProjectID.MatchString(p) || protocol.ValidatePathSegment(name) != nil {
		return nil, 0, problem(422, "InvalidRequest", "valid project-<uuid> id and path-safe name required")
	}
	creator := text(q.Body, "creator")
	if creator == "" {
		creator = q.Agent
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO projects(project_id,name,creator,description) VALUES($1,$2,$3,$4)`, p, name, creator, text(q.Body, "description"))
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO project_details(project_id,storage_prefix,instructions,configuration) VALUES($1,$2,$3,$4)`, p, "s3://"+s.Config.S3Bucket+"/"+name+"/", text(q.Body, "instructions"), jsonBytes(configBody(q.Body)))
	return M{"id": p, "project_id": p, "name": name, "creator": creator}, 201, e
}

func (s *Server) createModule(q *Request) (any, int, error) {
	id := text(q.Body, "id")
	if id == "" {
		id = text(q.Body, "module_id")
	}
	name := text(q.Body, "name")
	if !protocol.ModuleID.MatchString(id) || protocol.ValidatePathSegment(name) != nil {
		return nil, 0, problem(422, "InvalidRequest", "valid module-<uuid> id and path-safe name required")
	}
	creator := text(q.Body, "creator")
	if creator == "" {
		creator = q.Agent
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO modules(project_id,module_id,name,creator,description) VALUES($1,$2,$3,$4,$5)`, q.Project, id, name, creator, text(q.Body, "description"))
	if e != nil {
		return nil, 0, e
	}
	return M{"id": id, "module_id": id, "project_id": q.Project, "name": name, "creator": creator}, 201, nil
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
	v, e := store.One(q.Ctx, q.Tx, `SELECT jsonb_build_object('shared',jsonb_build_object('directory',d.storage_prefix),'local',jsonb_build_object('directory',COALESCE(NULLIF(m.workspace_path,''),m.local_directory,''))) FROM project_details d LEFT JOIN project_members m ON m.project_id=d.project_id AND m.agent_id=$2 WHERE d.project_id=$1`, q.Project, q.Agent)
	return v, 200, e
}
func (s *Server) createAgent(q *Request) (any, int, error) {
	a := text(q.Body, "id")
	if a == "" {
		a = text(q.Body, "agent_id")
	}
	if !protocol.WorkerID.MatchString(a) || text(q.Body, "name") == "" {
		return nil, 0, problem(422, "InvalidRequest", "valid worker-<uuid> id and name required")
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO agents(agent_id,name,description,capabilities,max_concurrency) VALUES($1,$2,$3,$4,$5)`, a, text(q.Body, "name"), text(q.Body, "description"), jsonBytes(list(q.Body, "capabilities")), num(q.Body, "max_concurrency", 1))
	return M{"id": a, "worker_id": a, "agent_id": a}, 201, e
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
	name := text(q.Body, "name")
	if name == "" {
		name = r
	}
	if !protocol.RoleID.MatchString(r) || protocol.ValidatePathSegment(name) != nil {
		return nil, 0, problem(422, "InvalidRequest", "valid role-<uuid> and path-safe name required")
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO roles(role_id,name,description,instructions,permissions) VALUES($1,$2,$3,$4,$5) ON CONFLICT(role_id) DO UPDATE SET name=EXCLUDED.name,description=EXCLUDED.description,instructions=EXCLUDED.instructions,permissions=EXCLUDED.permissions`, r, name, text(q.Body, "description"), text(q.Body, "instructions"), jsonBytes(list(q.Body, "permissions")))
	return M{"id": r, "role_id": r, "name": name}, 200, e
}
func (s *Server) role(q *Request) (any, int, error) {
	v, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(r) FROM roles r WHERE role_id=$1`, param(q, "role"))
	return v, 200, e
}
func (s *Server) putMember(q *Request) (any, int, error) {
	a := param(q, "aid")
	r := text(q.Body, "role_id")
	if r == "" {
		r = text(q.Body, "role")
	}
	module := text(q.Body, "module_id")
	if !protocol.WorkerID.MatchString(a) || !protocol.RoleID.MatchString(r) || !protocol.ModuleID.MatchString(module) {
		return nil, 0, problem(422, "InvalidRequest", "valid worker_id, role_id, and module_id required")
	}
	var projectName, moduleName, roleName string
	if e := q.Tx.QueryRow(q.Ctx, `SELECT p.name, m.name, r.name FROM projects p JOIN modules m ON m.project_id=p.project_id AND m.module_id=$2 JOIN roles r ON r.role_id=$3 WHERE p.project_id=$1`, q.Project, module, r).Scan(&projectName, &moduleName, &roleName); e != nil {
		return nil, 0, problem(422, "InvalidRequest", "project, module, and role must exist")
	}
	for _, seg := range []string{projectName, moduleName, roleName} {
		if protocol.ValidatePathSegment(seg) != nil {
			return nil, 0, problem(422, "InvalidPathSegment", "invalid workspace")
		}
	}
	workspacePath := projectName + "/" + moduleName + "/" + roleName
	if _, e := q.Tx.Exec(q.Ctx, `INSERT INTO module_roles(project_id,module_id,role_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, q.Project, module, r); e != nil {
		return nil, 0, e
	}
	_, e := q.Tx.Exec(q.Ctx, `INSERT INTO project_members(project_id,agent_id,role_id,module_id,local_directory,workspace_path,permissions) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(project_id,agent_id) DO UPDATE SET role_id=EXCLUDED.role_id,module_id=EXCLUDED.module_id,local_directory=EXCLUDED.local_directory,workspace_path=EXCLUDED.workspace_path,permissions=EXCLUDED.permissions`, q.Project, a, r, module, text(q.Body, "local_directory"), workspacePath, jsonBytes(list(q.Body, "permissions")))
	if e != nil {
		return nil, 0, e
	}
	return M{
		"worker_id":      a,
		"agent_id":       a,
		"project_id":     q.Project,
		"module_id":      module,
		"role_id":        r,
		"workspace_path": workspacePath,
		"role_subject":   natsx.RoleQueueSubject(q.Project, module, r),
		"role_consumer":  natsx.RoleConsumerName(q.Project, module, r),
	}, 200, nil
}
func (s *Server) me(q *Request) (any, int, error) {
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "admin has no membership")
	}
	moduleID := text(q.Member, "module_id")
	q.Member["worker_id"] = q.Agent
	q.Member["role_id"] = q.Role
	q.Member["role_subject"] = natsx.RoleQueueSubject(q.Project, moduleID, q.Role)
	q.Member["role_consumer"] = natsx.RoleConsumerName(q.Project, moduleID, q.Role)
	return q.Member, 200, nil
}
func (s *Server) members(q *Request) (any, int, error) {
	v, e := store.Many(q.Ctx, q.Tx, `SELECT to_jsonb(m)||jsonb_build_object('worker_id',m.agent_id,'name',a.name,'capabilities',a.capabilities,'status',a.status) FROM project_members m JOIN agents a USING(agent_id) WHERE project_id=$1 AND ($2='' OR module_id=$2) AND ($3='' OR role_id=$3) AND m.agent_id>$4 ORDER BY m.agent_id LIMIT $5`, q.Project, q.HTTP.URL.Query().Get("module"), q.HTTP.URL.Query().Get("role"), q.HTTP.URL.Query().Get("cursor"), limit(q))
	return M{"items": v}, 200, e
}
