package api

import (
	"agentbus/registry/internal/store"
	"strconv"
)

func (s *Server) propagate(q *Request, r M) error {
	affected, e := store.Many(q.Ctx, q.Tx, `WITH RECURSIVE down(document_id,revision,depth) AS (
 SELECT dep.dependent_id,dep.dependent_rev,1 FROM document_dependencies dep JOIN document_revisions src ON src.project_id=dep.project_id AND src.document_id=dep.source_id AND src.revision=dep.source_rev WHERE dep.project_id=$1 AND dep.source_id=$2 AND src.revision_seq<$3
 UNION SELECT dep.dependent_id,dep.dependent_rev,down.depth+1 FROM document_dependencies dep JOIN down ON dep.source_id=down.document_id AND dep.source_rev=down.revision WHERE dep.project_id=$1),
 shortest AS (SELECT document_id,revision,min(depth) AS depth FROM down GROUP BY document_id,revision)
 SELECT jsonb_build_object('id',d.document_id,'revision',d.revision,'owner',r.author_agent_id,'task_id',r.task_id,'depth',d.depth) FROM shortest d JOIN document_revisions r ON r.project_id=$1 AND r.document_id=d.document_id AND r.revision=d.revision WHERE NOT EXISTS(SELECT 1 FROM document_dependencies fresh WHERE fresh.project_id=$1 AND fresh.dependent_id=d.document_id AND fresh.dependent_rev=d.revision AND fresh.source_id=$2 AND fresh.source_rev=$4)`, q.Project, r["document_id"], num(r, "revision_seq", 1), r["revision"])
	if e != nil {
		return e
	}
	for _, a := range affected {
		_, e = q.Tx.Exec(q.Ctx, `INSERT INTO document_staleness(project_id,document_id,revision,caused_by_id,caused_by_rev) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, q.Project, a["id"], a["revision"], r["document_id"], r["revision"])
		if e != nil {
			return e
		}
		t, e := s.loadTask(q, text(a, "task_id"))
		if e != nil {
			return e
		}
		payload := M{"stale": M{"id": a["id"], "revision": a["revision"]}, "caused_by": M{"id": r["document_id"], "revision": r["revision"]}, "path_length": a["depth"]}
		if e = s.event(q, "inference.dependency.changed", t, M{"agent_id": a["owner"]}, payload["stale"], payload, nil); e != nil {
			return e
		}
		if e = s.event(q, "inference.dependency.changed", t, M{"role": q.Role}, payload["stale"], payload, nil); e != nil {
			return e
		}
	}
	return nil
}
func (s *Server) lineage(q *Request) (any, int, error) {
	r, e := s.loadRevision(q)
	if e != nil {
		return nil, 0, e
	}
	if text(r, "status") != "published" {
		return nil, 0, problem(404, "NotPublished", "revision not published")
	}
	dir := q.HTTP.URL.Query().Get("direction")
	if dir == "" {
		dir = "up"
	}
	if dir != "up" && dir != "down" {
		return nil, 0, problem(422, "InvalidRequest", "direction must be up or down")
	}
	depth, _ := strconv.Atoi(q.HTTP.URL.Query().Get("depth"))
	if depth < 1 {
		depth = 10
	}
	depth = min(depth, 20)
	source, target := "source", "dependent"
	if dir == "down" {
		source, target = target, source
	}
	sql := `WITH RECURSIVE walk(document_id,revision,depth) AS (SELECT ` + source + `_id,` + source + `_rev,1 FROM document_dependencies WHERE project_id=$1 AND ` + target + `_id=$2 AND ` + target + `_rev=$3 UNION SELECT dep.` + source + `_id,dep.` + source + `_rev,w.depth+1 FROM document_dependencies dep JOIN walk w ON dep.` + target + `_id=w.document_id AND dep.` + target + `_rev=w.revision WHERE dep.project_id=$1 AND w.depth<$4) SELECT jsonb_build_object('id',document_id,'revision',revision,'depth',min(depth)) FROM walk GROUP BY document_id,revision ORDER BY min(depth),document_id LIMIT 1000`
	v, e := store.Many(q.Ctx, q.Tx, sql, q.Project, r["document_id"], r["revision"], depth)
	return M{"items": v}, 200, e
}
func (s *Server) stale(q *Request) (any, int, error) {
	owner := q.HTTP.URL.Query().Get("agent")
	if owner == "" {
		owner = q.Agent
	}
	state := q.HTTP.URL.Query().Get("state")
	if state == "" {
		state = "open"
	}
	v, e := store.Many(q.Ctx, q.Tx, `SELECT to_jsonb(st) FROM document_staleness st JOIN documents d USING(project_id,document_id) WHERE st.project_id=$1 AND d.owner_agent_id=$2 AND st.state=$3 ORDER BY st.document_id,st.revision LIMIT $4`, q.Project, owner, state, limit(q))
	return M{"items": v}, 200, e
}
func (s *Server) dismiss(q *Request) (any, int, error) {
	if text(q.Body, "note") == "" {
		return nil, 0, problem(422, "InvalidRequest", "dismissal note required")
	}
	tag, e := q.Tx.Exec(q.Ctx, `UPDATE document_staleness st SET state='dismissed',note=$4 WHERE project_id=$1 AND document_id=$2 AND revision=$3 AND state='open' AND EXISTS(SELECT 1 FROM documents d WHERE d.project_id=st.project_id AND d.document_id=st.document_id AND (d.owner_agent_id=$5 OR $6))`, q.Project, text(q.Body, "id"), text(q.Body, "revision"), text(q.Body, "note"), q.Agent, q.Admin)
	if e != nil {
		return nil, 0, e
	}
	if tag.RowsAffected() == 0 {
		return nil, 0, problem(404, "NotFound", "owned open staleness item not found")
	}
	return M{"status": "dismissed"}, 200, nil
}
