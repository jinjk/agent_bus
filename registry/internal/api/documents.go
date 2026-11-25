package api

import (
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/s3x"
	"agentbus/registry/internal/store"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/jackc/pgx/v5"
	"strings"
	"time"
)

func (s *Server) requirement(q *Request) (any, int, error) {
	if e := validSubject(q); e != nil {
		return nil, 0, e
	}
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "use a manager agent credential")
	}
	trace, e := store.ID(q.Ctx, q.Tx, q.Project, "T")
	if e != nil {
		return nil, 0, e
	}
	tid, e := store.ID(q.Ctx, q.Tx, q.Project, "TASK-")
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO traces(project_id,trace_id) VALUES($1,$2)`, q.Project, trace)
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO tasks(project_id,task_id,trace_id,kind,subject,created_by_agent_id,module_id,status,max_attempts) VALUES($1,$2,$3,'root',$4,$5,$6,'completed',1)`, q.Project, tid, trace, text(q.Body, "subject"), q.Agent, text(q.Member, "module_id"))
	if e != nil {
		return nil, 0, e
	}
	q.Body["trace_id"] = trace
	q.Body["task_id"] = tid
	q.Body["doc_type"] = "M"
	v, status, e := s.reserve(q)
	if e != nil {
		return nil, 0, e
	}
	m := v.(M)
	_, e = q.Tx.Exec(q.Ctx, `UPDATE traces SET root_document_id=$3,root_revision=$4 WHERE project_id=$1 AND trace_id=$2`, q.Project, trace, m["id"], m["revision"])
	return v, status, e
}
func (s *Server) reserve(q *Request) (any, int, error) {
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "agent author required")
	}
	typ := text(q.Body, "doc_type")
	id := text(q.Body, "document_id")
	trace, tid := text(q.Body, "trace_id"), text(q.Body, "task_id")
	if !protocol.Trace.MatchString(trace) {
		return nil, 0, problem(422, "InvalidRequest", "trace required")
	}
	t, e := s.loadTask(q, tid)
	if e != nil {
		return nil, 0, e
	}
	if text(t, "trace_id") != trace {
		return nil, 0, problem(422, "CrossTrace", "task trace mismatch")
	}
	var attempt any
	if text(t, "kind") == "root" {
		if text(t, "created_by_agent_id") != q.Agent {
			return nil, 0, problem(403, "Forbidden", "root author mismatch")
		}
	} else {
		if e = s.executable(q, t); e != nil {
			return nil, 0, e
		}
		n := num(q.Body, "attempt", 0)
		if e = s.active(q, t, n); e != nil {
			return nil, 0, e
		}
		attempt = n
	}
	output := text(q.Body, "output_key")
	if output == "" {
		output = "result"
	}
	if !protocol.Token.MatchString(output) {
		return nil, 0, problem(422, "InvalidRequest", "invalid output_key")
	}
	if attempt != nil {
		existing, e := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(r) FROM task_outputs o JOIN document_revisions r USING(project_id,document_id,revision) WHERE o.project_id=$1 AND o.task_id=$2 AND o.output_key=$3`, q.Project, tid, output)
		if e == nil {
			if text(existing, "status") == "published" || (num(existing, "attempt", 0) == attempt && text(existing, "status") == "reserved") {
				return s.reservation(q, text(existing, "document_id"), text(existing, "revision"))
			}
			if _, e = q.Tx.Exec(q.Ctx, `UPDATE document_revisions SET status='abandoned' WHERE project_id=$1 AND document_id=$2 AND revision=$3 AND status='reserved'`, q.Project, existing["document_id"], existing["revision"]); e != nil {
				return nil, 0, e
			}
		} else if e != pgx.ErrNoRows {
			return nil, 0, e
		}
	}
	previous := text(q.Body, "previous_revision")
	var seq int
	if id == "" {
		if !protocol.DocType.MatchString(typ) || previous != "" {
			return nil, 0, problem(422, "InvalidRequest", "doc_type required for new document")
		}
		id, e = store.ID(q.Ctx, q.Tx, q.Project, typ)
		if e != nil {
			return nil, 0, e
		}
		_, e = q.Tx.Exec(q.Ctx, `INSERT INTO documents(project_id,document_id,doc_type,owner_agent_id,next_revision_seq) VALUES($1,$2,$3,$4,2)`, q.Project, id, typ, q.Agent)
		if e != nil {
			return nil, 0, e
		}
		seq = 1
	} else {
		var owner string
		var current *string
		e = q.Tx.QueryRow(q.Ctx, `SELECT owner_agent_id,current_revision,next_revision_seq FROM documents WHERE project_id=$1 AND document_id=$2 FOR UPDATE`, q.Project, id).Scan(&owner, &current, &seq)
		if e != nil {
			return nil, 0, e
		}
		if owner != q.Agent {
			return nil, 0, problem(403, "Forbidden", "only owner may revise")
		}
		base := ""
		if current != nil {
			base = *current
		}
		if base != previous {
			return nil, 0, problem(409, "StaleBase", "previous_revision differs from current")
		}
		var active bool
		e = q.Tx.QueryRow(q.Ctx, `SELECT EXISTS(SELECT 1 FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND status='reserved' AND reserved_until>now())`, q.Project, id).Scan(&active)
		if e != nil {
			return nil, 0, e
		}
		if active {
			return nil, 0, problem(409, "ReservationConflict", "another revision is reserved")
		}
		var priorTrace string
		if current != nil {
			e = q.Tx.QueryRow(q.Ctx, `SELECT trace_id FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, id, base).Scan(&priorTrace)
			if e != nil {
				return nil, 0, e
			}
			if priorTrace != trace {
				return nil, 0, problem(422, "CrossTrace", "revision must retain trace")
			}
		}
		_, e = q.Tx.Exec(q.Ctx, `UPDATE documents SET next_revision_seq=next_revision_seq+1 WHERE project_id=$1 AND document_id=$2`, q.Project, id)
		if e != nil {
			return nil, 0, e
		}
	}
	rev := fmt.Sprintf("R%d", seq)
	storageID, e := newStorageID()
	if e != nil {
		return nil, 0, e
	}
	workerID := text(t, "bound_worker_id")
	if workerID == "" {
		workerID = q.Agent
	}
	storageObject, e := taskScopedKey(q.Project, text(t, "module_id"), q.Role, workerID, tid, storageID, "result.md")
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `INSERT INTO document_revisions(project_id,document_id,revision,revision_seq,trace_id,task_id,author_agent_id,author_role,storage_uri,previous_revision,attempt,storage_id,storage_layout) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,'task-scoped')`, q.Project, id, rev, seq, trace, tid, q.Agent, q.Role, "s3://"+s.Config.S3Bucket+"/"+storageObject, nullable(previous), attempt, storageID)
	if e != nil {
		return nil, 0, e
	}
	if text(t, "kind") != "root" {
		_, e = q.Tx.Exec(q.Ctx, `INSERT INTO task_outputs VALUES($1,$2,$3,$4,$5) ON CONFLICT(project_id,task_id,output_key) DO UPDATE SET document_id=EXCLUDED.document_id,revision=EXCLUDED.revision`, q.Project, tid, output, id, rev)
		if e != nil {
			return nil, 0, e
		}
	}
	return s.reservation(q, id, rev)
}
func key(p, id, rev, path string) string { return p + "/documents/" + id + "/" + rev + "/" + path }
func newStorageID() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}
func taskScopedKey(project, module, role, worker, task, storageID, path string) (string, error) {
	if !protocol.Project.MatchString(project) || !protocol.Token.MatchString(module) || !protocol.Token.MatchString(role) || !protocol.Token.MatchString(worker) || !protocol.Token.MatchString(task) {
		return "", fmt.Errorf("invalid task-scoped storage component")
	}
	if decoded, err := hex.DecodeString(storageID); err != nil || len(storageID) != 32 || len(decoded) != 16 {
		return "", fmt.Errorf("invalid storage ID")
	}
	if path == "result.md" {
		return fmt.Sprintf("%s/%s/%s/%s/%s/documents/%s.md", project, module, role, worker, task, storageID), nil
	}
	if err := protocol.Path(path); err != nil {
		return "", err
	}
	rel := strings.TrimPrefix(path, "files/")
	return fmt.Sprintf("%s/%s/%s/%s/%s/documents/%s.files/%s", project, module, role, worker, task, storageID, rel), nil
}

func revisionKey(bucket string, r M, path string) (string, error) {
	if text(r, "storage_layout") == "legacy" {
		return key(text(r, "project_id"), text(r, "document_id"), text(r, "revision"), path), nil
	}
	uri := text(r, "storage_uri")
	prefix := "s3://" + bucket + "/"
	if !strings.HasPrefix(uri, prefix) || !strings.HasSuffix(uri, ".md") {
		return "", fmt.Errorf("invalid task-scoped storage URI")
	}
	base := strings.TrimSuffix(strings.TrimPrefix(uri, prefix), ".md")
	if path == "result.md" {
		return base + ".md", nil
	}
	if err := protocol.Path(path); err != nil {
		return "", err
	}
	return base + ".files/" + strings.TrimPrefix(path, "files/"), nil
}

func (s *Server) reservation(q *Request, id, rev string) (any, int, error) {
	v, e := store.One(q.Ctx, q.Tx, `SELECT jsonb_build_object('id',document_id,'revision',revision,'trace_id',trace_id,'task_id',task_id,'project_id',project_id,'from',author_role,'previous_revision',previous_revision,'reserved_until',reserved_until,'status',status) FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, id, rev)
	return v, 201, e
}
func (s *Server) loadRevision(q *Request) (M, error) {
	return store.One(q.Ctx, q.Tx, `SELECT to_jsonb(r) FROM document_revisions r WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, param(q, "did"), param(q, "rev"))
}
func (s *Server) reserved(q *Request, r M) error {
	if text(r, "author_agent_id") != q.Agent || text(r, "author_role") != q.Role {
		return problem(403, "Forbidden", "reservation author mismatch")
	}
	if text(r, "status") != "reserved" {
		return problem(409, "NotReserved", "revision is not reserved")
	}
	until, _ := time.Parse(time.RFC3339Nano, text(r, "reserved_until"))
	if !until.After(time.Now()) {
		return problem(409, "ReservationExpired", "reservation expired")
	}
	if r["attempt"] != nil {
		task, err := s.loadTask(q, text(r, "task_id"))
		if err != nil {
			return err
		}
		if err = s.executable(q, task); err != nil {
			return err
		}
		return s.active(q, task, num(r, "attempt", 0))
	}
	return nil
}
func decodeObjects(v any) ([]s3x.Object, error) {
	var objects []s3x.Object
	if e := json.Unmarshal(jsonBytes(v), &objects); e != nil {
		return nil, problem(422, "InvalidManifest", "objects required")
	}
	if len(objects) < 1 || len(objects) > 101 {
		return nil, problem(422, "InvalidManifest", "1..101 objects required")
	}
	seen := map[string]bool{}
	var total int64
	for _, o := range objects {
		if seen[o.Path] || o.Size < 0 || !protocol.SHA.MatchString(o.SHA256) || o.ContentType == "" || len(o.ContentType) > 128 {
			return nil, problem(422, "InvalidManifest", "invalid object metadata")
		}
		seen[o.Path] = true
		if o.Path == "result.md" {
			if o.Size > protocol.MaxEntry {
				return nil, problem(422, "InvalidManifest", "entry exceeds 1 MiB")
			}
		} else if e := protocol.Path(o.Path); e != nil {
			return nil, problem(422, "InvalidManifest", e.Error())
		}
		if o.Size > 64<<20 {
			return nil, problem(422, "InvalidManifest", "MVP file limit is 64 MiB")
		}
		total += o.Size
	}
	if !seen["result.md"] || total > 128<<20 {
		return nil, problem(422, "InvalidManifest", "entry required; revision limit 128 MiB")
	}
	return objects, nil
}
func (s *Server) uploads(q *Request) (any, int, error) {
	r, e := s.loadRevision(q)
	if e != nil {
		return nil, 0, e
	}
	if e = s.reserved(q, r); e != nil {
		return nil, 0, e
	}
	objects, e := decodeObjects(q.Body["objects"])
	if e != nil {
		return nil, 0, e
	}
	var previous []byte
	e = q.Tx.QueryRow(q.Ctx, `SELECT objects FROM upload_plans WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, r["document_id"], r["revision"]).Scan(&previous)
	if e == nil {
		if !bytes.Equal(jsonBytes(json.RawMessage(previous)), jsonBytes(objects)) { // compare decoded values to ignore JSONB key order
			var old []s3x.Object
			_ = json.Unmarshal(previous, &old)
			if !bytes.Equal(jsonBytes(old), jsonBytes(objects)) {
				return nil, 0, problem(422, "UploadPlanConflict", "upload metadata is already fixed")
			}
		}
	} else if e == pgx.ErrNoRows {
		_, e = q.Tx.Exec(q.Ctx, `INSERT INTO upload_plans VALUES($1,$2,$3,$4,now())`, q.Project, r["document_id"], r["revision"], jsonBytes(objects))
		if e != nil {
			return nil, 0, e
		}
	} else {
		return nil, 0, e
	}
	urls := M{}
	for _, o := range objects {
		objectKey, err := revisionKey(s.Config.S3Bucket, r, o.Path)
		if err != nil {
			return nil, 0, err
		}
		u, e := s.S3.PutURL(q.Ctx, objectKey, o)
		if e != nil {
			return nil, 0, e
		}
		urls[o.Path] = u
	}
	return M{"uploads": urls, "expires_in": 900}, 200, nil
}
func (s *Server) publish(q *Request) (any, int, error) {
	r, e := s.loadRevision(q)
	if e != nil {
		return nil, 0, e
	}
	if e = s.reserved(q, r); e != nil {
		return nil, 0, e
	}
	id, rev := text(r, "document_id"), text(r, "revision")
	t, e := s.loadTask(q, text(r, "task_id"))
	if e != nil {
		return nil, 0, e
	}
	var plan []byte
	e = q.Tx.QueryRow(q.Ctx, `SELECT objects FROM upload_plans WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, id, rev).Scan(&plan)
	if e != nil {
		return nil, 0, problem(422, "InvalidManifest", "upload plan required")
	}
	objects, e := decodeObjects(q.Body["objects"])
	if e != nil {
		return nil, 0, e
	}
	var planned []s3x.Object
	_ = json.Unmarshal(plan, &planned)
	if !bytes.Equal(jsonBytes(planned), jsonBytes(objects)) {
		return nil, 0, problem(422, "InvalidManifest", "manifest differs from upload plan")
	}
	var fm M
	var entry s3x.Object
	files := []s3x.Object{}
	for _, o := range objects {
		objectKey, err := revisionKey(s.Config.S3Bucket, r, o.Path)
		if err != nil {
			return nil, 0, err
		}
		data, version, e := s.S3.Verify(q.Ctx, objectKey, o, 64<<20)
		if e != nil {
			return nil, 0, problem(422, "ChecksumMismatch", "object missing or checksum/size mismatch: "+o.Path)
		}
		o.Version = version
		if o.Path == "result.md" {
			entry = o
			fm, _, e = protocol.Parse(data)
			if e != nil {
				return nil, 0, problem(422, "InvalidDocument", e.Error())
			}
		} else {
			files = append(files, o)
		}
	}
	if !bytes.Equal(jsonBytes(fm), jsonBytes(q.Body["frontmatter"])) {
		return nil, 0, problem(422, "InvalidManifest", "front matter differs from uploaded document")
	}
	if r["attempt"] != nil {
		if e = s.active(q, t, num(r, "attempt", 0)); e != nil {
			return nil, 0, e
		}
	}
	for _, pair := range [][2]string{{"id", "document_id"}, {"revision", "revision"}, {"project_id", "project_id"}, {"trace_id", "trace_id"}, {"task_id", "task_id"}, {"from", "author_role"}, {"previous_revision", "previous_revision"}} {
		if text(fm, pair[0]) != text(r, pair[1]) {
			return nil, 0, problem(422, "IdentityMismatch", "front matter differs from reservation: "+pair[0])
		}
	}
	var current *string
	if e = q.Tx.QueryRow(q.Ctx, `SELECT current_revision FROM documents WHERE project_id=$1 AND document_id=$2 FOR UPDATE`, q.Project, id).Scan(&current); e != nil {
		return nil, 0, e
	}
	base := ""
	if current != nil {
		base = *current
	}
	if base != text(r, "previous_revision") {
		return nil, 0, problem(409, "StaleBase", "current changed during upload")
	}
	declared := map[string]M{}
	for _, item := range list(fm, "child_files") {
		p, ok := item.(string)
		if ok {
			declared[p] = M{}
		} else {
			descriptor := item.(map[string]any)
			declared[text(descriptor, "path")] = descriptor
		}
	}
	if len(declared) != len(files) {
		return nil, 0, problem(422, "InvalidManifest", "attachment set mismatch")
	}
	for _, f := range files {
		descriptor, ok := declared[f.Path]
		if !ok {
			return nil, 0, problem(422, "InvalidManifest", "undeclared attachment")
		}
		for field, value := range (M{"sha256": f.SHA256, "size": f.Size, "content_type": f.ContentType}) {
			if manifestValue, present := descriptor[field]; present && !bytes.Equal(jsonBytes(manifestValue), jsonBytes(value)) {
				return nil, 0, problem(422, "InvalidManifest", "attachment metadata mismatch: "+f.Path)
			}
		}
	}
	history := list(fm, "history")
	for _, input := range history {
		ref := input.(map[string]any)
		var tr string
		e = q.Tx.QueryRow(q.Ctx, `SELECT trace_id FROM document_revisions WHERE project_id=$1 AND document_id=$2 AND revision=$3 AND status='published'`, q.Project, text(ref, "id"), text(ref, "revision")).Scan(&tr)
		if e != nil {
			return nil, 0, problem(422, "NotPublished", "dependency is not published")
		}
		if tr != text(r, "trace_id") {
			return nil, 0, problem(422, "CrossTrace", "cross-trace references unsupported")
		}
		_, e = q.Tx.Exec(q.Ctx, `INSERT INTO document_dependencies VALUES($1,$2,$3,$4,$5)`, q.Project, id, rev, text(ref, "id"), text(ref, "revision"))
		if e != nil {
			return nil, 0, e
		}
	}
	for _, f := range files {
		_, e = q.Tx.Exec(q.Ctx, `INSERT INTO document_attachments VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, q.Project, id, rev, f.Path, f.ContentType, f.Size, f.SHA256, nullable(f.Version))
		if e != nil {
			return nil, 0, e
		}
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE document_revisions SET status='published',subject=$4,manifest=$5,checksum_sha256=$6,size_bytes=$7,published_at=now(),object_version=$8 WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, id, rev, text(fm, "subject"), jsonBytes(fm), entry.SHA256, entry.Size, nullable(entry.Version))
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE documents SET current_revision=$3 WHERE project_id=$1 AND document_id=$2`, q.Project, id, rev)
	if e != nil {
		return nil, 0, e
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE tasks SET result_document_id=COALESCE(result_document_id,$3),result_revision=COALESCE(result_revision,$4) WHERE project_id=$1 AND task_id=$2`, q.Project, r["task_id"], id, rev)
	if e != nil {
		return nil, 0, e
	}
	if base != "" {
		if e = s.propagate(q, r); e != nil {
			return nil, 0, e
		}
	}
	_, e = q.Tx.Exec(q.Ctx, `UPDATE document_staleness st SET state='resolved',resolved_by_rev=$3 WHERE st.project_id=$1 AND st.document_id=$2 AND state='open' AND EXISTS(SELECT 1 FROM document_dependencies dep WHERE dep.project_id=$1 AND dep.dependent_id=$2 AND dep.dependent_rev=$3 AND dep.source_id=st.caused_by_id AND dep.source_rev=st.caused_by_rev)`, q.Project, id, rev)
	if e != nil {
		return nil, 0, e
	}
	if e = s.event(q, "result.published", t, M{"role": q.Role}, M{"id": id, "revision": rev}, M{"document": M{"id": id, "revision": rev}, "recipients": fm["to"]}, nil); e != nil {
		return nil, 0, e
	}
	if e = s.release(q); e != nil {
		return nil, 0, e
	}
	return M{"id": id, "revision": rev, "trace_id": r["trace_id"]}, 201, nil
}
func (s *Server) document(q *Request) (any, int, error) {
	r, e := s.loadRevision(q)
	if e != nil {
		return nil, 0, e
	}
	if text(r, "status") != "published" {
		return nil, 0, problem(404, "NotPublished", "revision not published")
	}
	objectKey, e := revisionKey(s.Config.S3Bucket, r, "result.md")
	if e != nil {
		return nil, 0, e
	}
	url, e := s.S3.GetURL(q.Ctx, objectKey, text(r, "object_version"))
	if e != nil {
		return nil, 0, e
	}
	r["download_url"] = url
	r["ref"] = M{"id": r["document_id"], "revision": r["revision"]}
	files, e := store.Many(q.Ctx, q.Tx, `SELECT to_jsonb(f)||jsonb_build_object('path',rel_path,'size',size_bytes,'sha256',checksum_sha256) FROM document_attachments f WHERE project_id=$1 AND document_id=$2 AND revision=$3`, q.Project, r["document_id"], r["revision"])
	if e != nil {
		return nil, 0, e
	}
	for _, f := range files {
		objectKey, err := revisionKey(s.Config.S3Bucket, r, text(f, "path"))
		if err != nil {
			return nil, 0, err
		}
		u, e := s.S3.GetURL(q.Ctx, objectKey, text(f, "object_version"))
		if e != nil {
			return nil, 0, e
		}
		f["download_url"] = u
	}
	r["attachments"] = files
	return r, 200, nil
}
func (s *Server) current(q *Request) (any, int, error) {
	r, e := store.One(q.Ctx, q.Tx, `SELECT jsonb_build_object('id',document_id,'revision',current_revision) FROM documents WHERE project_id=$1 AND document_id=$2 AND current_revision IS NOT NULL`, q.Project, param(q, "did"))
	return r, 200, e
}
func (s *Server) revisions(q *Request) (any, int, error) {
	v, e := store.Many(q.Ctx, q.Tx, `SELECT to_jsonb(r) FROM document_revisions r WHERE project_id=$1 AND document_id=$2 AND status='published' AND revision_seq>COALESCE(NULLIF($3,'')::int,0) ORDER BY revision_seq LIMIT $4`, q.Project, param(q, "did"), q.HTTP.URL.Query().Get("cursor"), limit(q))
	return M{"items": v}, 200, e
}
