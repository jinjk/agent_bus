package api

import (
	"agentbus/registry/internal/protocol"
	"agentbus/registry/internal/s3x"
	"agentbus/registry/internal/store"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// taskMdFileKey builds the MinIO parent_dir, file_name, and full object key for a task_md_file:
//
//	parent_dir: <project_name>/<module_name>/<role_name>/<task_id> (no leading '/')
//	file_name:  <task_id>_<seq_number>.md (seq_number >= 1000000)
//	objectKey:  <parent_dir>/<file_name>
func taskMdFileKey(projectName, moduleName, roleName, taskID string, seq int64) (parentDir, fileName, objectKey string, err error) {
	for _, seg := range []string{projectName, moduleName, roleName} {
		if err = protocol.ValidatePathSegment(seg); err != nil {
			return "", "", "", err
		}
	}
	if !protocol.TaskID.MatchString(taskID) {
		return "", "", "", fmt.Errorf("invalid task_id: %q", taskID)
	}
	if seq < protocol.MinFileSeq {
		return "", "", "", fmt.Errorf("seq_number must be >= %d", protocol.MinFileSeq)
	}
	parentDir = fmt.Sprintf("%s/%s/%s/%s", projectName, moduleName, roleName, taskID)
	fileName = fmt.Sprintf("%s_%d.md", taskID, seq)
	objectKey = parentDir + "/" + fileName
	return parentDir, fileName, objectKey, nil
}

// allocateTaskFileSeq locks the task row and allocates the next monotonic seq_number (>= 1000000).
func (s *Server) allocateTaskFileSeq(q *Request, taskID string) (int64, string, string, string, error) {
	var seq int64
	var projectName, moduleName, roleName string
	err := q.Tx.QueryRow(q.Ctx, `
		SELECT t.next_file_seq, p.name, m.name, r.name
		FROM tasks t
		JOIN projects p ON p.project_id = t.project_id
		JOIN modules m ON m.project_id = t.project_id AND m.module_id = t.module_id
		JOIN roles r ON r.role_id = COALESCE(t.assigned_role, $3)
		WHERE t.project_id = $1 AND t.task_id = $2
		FOR UPDATE OF t`,
		q.Project, taskID, q.Role,
	).Scan(&seq, &projectName, &moduleName, &roleName)
	if err != nil {
		return 0, "", "", "", err
	}
	if seq < protocol.MinFileSeq {
		seq = protocol.MinFileSeq
	}
	if _, err = q.Tx.Exec(q.Ctx, `UPDATE tasks SET next_file_seq = $3, updated_at = now() WHERE project_id = $1 AND task_id = $2`, q.Project, taskID, seq+1); err != nil {
		return 0, "", "", "", err
	}
	return seq, projectName, moduleName, roleName, nil
}

// nextFileSeq handles POST /v1/projects/{pid}/tasks/{tid}/files/next-seq.
func (s *Server) nextFileSeq(q *Request) (any, int, error) {
	taskID := param(q, "tid")
	if !protocol.TaskID.MatchString(taskID) {
		return nil, 0, problem(422, "InvalidRequest", "invalid task_id")
	}
	seq, projectName, moduleName, roleName, err := s.allocateTaskFileSeq(q, taskID)
	if err != nil {
		return nil, 0, err
	}
	parentDir, fileName, _, err := taskMdFileKey(projectName, moduleName, roleName, taskID, seq)
	if err != nil {
		return nil, 0, problem(422, "InvalidPathSegment", err.Error())
	}
	return M{
		"task_id":    taskID,
		"seq_number": seq,
		"file_name":  fileName,
		"parent_dir": parentDir,
		"storage":    "minio",
	}, 200, nil
}

// reserveTaskMdFile handles POST /v1/projects/{pid}/tasks/{tid}/files/reserve.
func (s *Server) reserveTaskMdFile(q *Request) (any, int, error) {
	if q.Admin {
		return nil, 0, problem(422, "InvalidRequest", "worker credential required")
	}
	taskID := param(q, "tid")
	if !protocol.TaskID.MatchString(taskID) {
		return nil, 0, problem(422, "InvalidRequest", "invalid task_id")
	}
	seq, projectName, moduleName, roleName, err := s.allocateTaskFileSeq(q, taskID)
	if err != nil {
		return nil, 0, err
	}
	parentDir, fileName, objectKey, err := taskMdFileKey(projectName, moduleName, roleName, taskID, seq)
	if err != nil {
		return nil, 0, problem(422, "InvalidPathSegment", err.Error())
	}
	storageURI := "s3://" + s.Config.S3Bucket + "/" + objectKey
	_, err = q.Tx.Exec(q.Ctx, `
		INSERT INTO task_md_files(file_name, project_id, task_id, seq_number, parent_dir, storage, storage_uri, author_worker_id, author_role_id)
		VALUES($1, $2, $3, $4, $5, 'minio', $6, $7, $8)`,
		fileName, q.Project, taskID, seq, parentDir, storageURI, q.Agent, q.Role,
	)
	if err != nil {
		return nil, 0, err
	}
	resp := M{
		"file_name":   fileName,
		"task_id":     taskID,
		"seq_number":  seq,
		"parent_dir":  parentDir,
		"storage":     "minio",
		"storage_uri": storageURI,
		"status":      "reserved",
	}
	if sha := text(q.Body, "sha256"); sha != "" {
		size := int64(num(q.Body, "size", -1))
		if size < 0 || size > protocol.MaxEntry || !protocol.SHA.MatchString(sha) {
			return nil, 0, problem(422, "InvalidManifest", "valid size (<=1 MiB) and sha256 required")
		}
		u, err := s.S3.PutURL(q.Ctx, objectKey, s3x.Object{Path: fileName, ContentType: "text/markdown; charset=utf-8", Size: size, SHA256: sha})
		if err != nil {
			return nil, 0, err
		}
		resp["upload_url"] = u
		resp["expires_in"] = 900
	}
	return resp, 201, nil
}

// uploadTaskMdFile handles POST /v1/projects/{pid}/tasks/{tid}/files/{file_name}/uploads.
func (s *Server) uploadTaskMdFile(q *Request) (any, int, error) {
	taskID, fileName := param(q, "tid"), param(q, "file_name")
	r, err := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(f) FROM task_md_files f WHERE project_id=$1 AND task_id=$2 AND file_name=$3`, q.Project, taskID, fileName)
	if err != nil {
		return nil, 0, err
	}
	if text(r, "author_worker_id") != q.Agent || text(r, "author_role_id") != q.Role {
		return nil, 0, problem(403, "Forbidden", "reservation author mismatch")
	}
	if text(r, "status") != "reserved" {
		return nil, 0, problem(409, "NotReserved", "file is not reserved")
	}
	until, _ := time.Parse(time.RFC3339Nano, text(r, "reserved_until"))
	if !until.After(time.Now()) {
		return nil, 0, problem(409, "ReservationExpired", "reservation expired")
	}
	size := int64(num(q.Body, "size", -1))
	sha := text(q.Body, "sha256")
	ct := text(q.Body, "content_type")
	if ct == "" {
		ct = "text/markdown; charset=utf-8"
	}
	if size < 0 || size > protocol.MaxEntry || !protocol.SHA.MatchString(sha) {
		return nil, 0, problem(422, "InvalidManifest", "valid size (<=1 MiB) and sha256 required")
	}
	objectKey := strings.TrimPrefix(text(r, "storage_uri"), "s3://"+s.Config.S3Bucket+"/")
	u, err := s.S3.PutURL(q.Ctx, objectKey, s3x.Object{Path: fileName, ContentType: ct, Size: size, SHA256: sha})
	if err != nil {
		return nil, 0, err
	}
	return M{"upload_url": u, "file_name": fileName, "expires_in": 900}, 200, nil
}

// publishTaskMdFile handles POST /v1/projects/{pid}/tasks/{tid}/files/{file_name}/publish.
func (s *Server) publishTaskMdFile(q *Request) (any, int, error) {
	taskID, fileName := param(q, "tid"), param(q, "file_name")
	r, err := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(f) FROM task_md_files f WHERE project_id=$1 AND task_id=$2 AND file_name=$3`, q.Project, taskID, fileName)
	if err != nil {
		return nil, 0, err
	}
	if text(r, "author_worker_id") != q.Agent || text(r, "author_role_id") != q.Role {
		return nil, 0, problem(403, "Forbidden", "reservation author mismatch")
	}
	if text(r, "status") != "reserved" {
		return nil, 0, problem(409, "NotReserved", "file is not reserved")
	}
	size := int64(num(q.Body, "size", -1))
	sha := text(q.Body, "sha256")
	ct := text(q.Body, "content_type")
	if ct == "" {
		ct = "text/markdown; charset=utf-8"
	}
	if size < 0 || size > protocol.MaxEntry || !protocol.SHA.MatchString(sha) {
		return nil, 0, problem(422, "InvalidManifest", "valid size (<=1 MiB) and sha256 required")
	}
	objectKey := strings.TrimPrefix(text(r, "storage_uri"), "s3://"+s.Config.S3Bucket+"/")
	data, version, err := s.S3.Verify(q.Ctx, objectKey, s3x.Object{Path: fileName, ContentType: ct, Size: size, SHA256: sha}, protocol.MaxEntry)
	if err != nil {
		return nil, 0, problem(422, "ChecksumMismatch", "object missing or checksum/size mismatch: "+fileName)
	}
	fields, _, err := protocol.Parse(data)
	if err != nil {
		return nil, 0, problem(422, "InvalidDocument", err.Error())
	}
	if text(fields, "task_id") != taskID || !strings.HasPrefix(fileName, taskID+"_") || !strings.HasSuffix(text(r, "parent_dir"), "/"+taskID) {
		return nil, 0, problem(422, "IdentityMismatch", "task_id mismatch")
	}
	if text(fields, "project_id") != q.Project {
		return nil, 0, problem(422, "IdentityMismatch", "project_id mismatch")
	}
	if fromMap, ok := fields["from"].(map[string]any); !ok || text(fromMap, "role_id") != q.Role || (text(fromMap, "worker_id") != "" && text(fromMap, "worker_id") != q.Agent) {
		return nil, 0, problem(422, "IdentityMismatch", "from.role_id mismatch")
	}
	if q.Body["final_attempt"] != nil {
		task, err := s.loadTask(q, taskID)
		if err != nil {
			return nil, 0, err
		}
		if err = s.active(q, task, num(q.Body, "final_attempt", 0)); err != nil {
			return nil, 0, err
		}
		if task["result_file_name"] != nil {
			return nil, 0, problem(409, "ResultAlreadyPublished", "final file already recorded")
		}
		if _, err = q.Tx.Exec(q.Ctx, `UPDATE tasks SET result_file_name=$3 WHERE project_id=$1 AND task_id=$2`, q.Project, taskID, fileName); err != nil {
			return nil, 0, err
		}
	}
	fieldsJSON, _ := json.Marshal(fields)
	_, err = q.Tx.Exec(q.Ctx, `
		UPDATE task_md_files
		SET status='published', fields_in_md_file=$4, checksum_sha256=$5, size_bytes=$6, object_version=$7, published_at=now()
		WHERE project_id=$1 AND task_id=$2 AND file_name=$3`,
		q.Project, taskID, fileName, fieldsJSON, sha, size, nullable(version),
	)
	if err != nil {
		return nil, 0, err
	}
	return M{
		"file_name":       fileName,
		"parent_dir":      text(r, "parent_dir"),
		"storage":         "minio",
		"storage_uri":     text(r, "storage_uri"),
		"checksum_sha256": sha,
		"size_bytes":      size,
		"status":          "published",
	}, 201, nil
}

// getTaskMdFile handles GET /v1/projects/{pid}/tasks/{tid}/files/{file_name}.
func (s *Server) getTaskMdFile(q *Request) (any, int, error) {
	taskID, fileName := param(q, "tid"), param(q, "file_name")
	r, err := store.One(q.Ctx, q.Tx, `SELECT to_jsonb(f) FROM task_md_files f WHERE project_id=$1 AND task_id=$2 AND file_name=$3`, q.Project, taskID, fileName)
	if err != nil {
		return nil, 0, err
	}
	if text(r, "status") != "published" {
		return nil, 0, problem(404, "NotPublished", "file not published")
	}
	objectKey := strings.TrimPrefix(text(r, "storage_uri"), "s3://"+s.Config.S3Bucket+"/")
	url, err := s.S3.GetURL(q.Ctx, objectKey, text(r, "object_version"))
	if err != nil {
		return nil, 0, err
	}
	r["download_url"] = url
	return r, 200, nil
}
