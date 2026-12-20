package api

import (
	"agentbus/registry/internal/natsx"
	"context"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"strings"
	"testing"
)

func TestReplyScope(t *testing.T) {
	q := &Request{Project: "project-11111111-1111-4111-8111-111111111111", Role: "role-33333333-3333-4333-8333-333333333333", Member: M{"module_id": "module-22222222-2222-4222-8222-222222222222"}}
	tid := "task-55555555-5555-4555-8555-555555555555"
	role := natsx.RoleQueueSubject(q.Project, text(q.Member, "module_id"), q.Role)
	for addr, allowed := range map[string]bool{
		role: true, "t-" + tid: true, role[:len(role)-1] + "4": false,
		"t-task-55555555-5555-4555-8555-555555555556": false, "$JS.ACK.test": false,
	} {
		if replyDestination(q, M{"task_id": tid}, addr) != allowed {
			t.Errorf("wrong scope for %s", addr)
		}
	}
}

func TestRecipientBinding(t *testing.T) {
	actual := M{"role_id": "r", "worker_id": "a"}
	if !addresses(M{"role_id": "r"}, actual) || !addresses(actual, actual) {
		t.Fatal("valid delivery rejected")
	}
	for _, to := range []M{nil, {"role_id": "other"}, {"role_id": "r", "worker_id": "b"}} {
		if addresses(to, actual) {
			t.Errorf("wrong worker matched %v", to)
		}
	}
}

// Exercise sendMessage up to the transaction boundary. The test captures
// the outbox destination independently of the return address in the JSON.
type routingTx struct {
	pgx.Tx
	parent      M
	module      string
	destination string
}

type routeRow func(...any) error

func (row routeRow) Scan(dest ...any) error { return row(dest...) }

func (tx *routingTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return routeRow(func(dest ...any) error {
		switch {
		case strings.Contains(sql, "SELECT envelope"):
			*dest[0].(*[]byte) = jsonBytes(tx.parent)
		case strings.Contains(sql, "SELECT module_id"):
			*dest[0].(*string) = tx.module
		case strings.Contains(sql, "array_agg"):
			*dest[0].(*[]string) = []string{args[2].(string)}
		case strings.Contains(sql, "SELECT EXISTS"):
			*dest[0].(*bool) = false
		default:
			return fmt.Errorf("unexpected query %s", sql)
		}
		return nil
	})
}
func (tx *routingTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.Contains(sql, "INSERT INTO outbox") {
		tx.destination = args[2].(string)
	}
	return pgconn.NewCommandTag("UPDATE 0"), nil
}

func TestRouteReplyWithStoredParent(t *testing.T) {
	const (
		tid         = "task-55555555-5555-4555-8555-555555555555"
		module      = "module-22222222-2222-4222-8222-222222222222"
		requestRole = "role-bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
		worker      = "worker-44444444-4444-4444-8444-444444444444"
	)
	tx := &routingTx{module: module}
	q := &Request{Ctx: context.Background(), Tx: tx, Project: "project-11111111-1111-4111-8111-111111111111", Agent: worker, Role: "role-33333333-3333-4333-8333-333333333333", Member: M{"module_id": module}}
	task := M{"task_id": tid, "trace_id": "trace", "status": "running"}
	original := M{"role_id": requestRole, "worker_id": "worker-aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"}
	subject := natsx.RoleQueueSubject(q.Project, module, requestRole)
	tx.parent = M{"from": original, "to": M{"role_id": q.Role, "worker_id": worker}, "trace_id": "trace", "reply_to": subject}
	msg := M{"id": "77777777-7777-4777-8777-777777777777", "in_reply_to": "66666666-6666-4666-8666-666666666666", "message_type": "response", "content": "ok", "to": original}
	s := &Server{}
	if err := s.sendMessage(q, task, msg); err != nil {
		t.Fatal(err)
	}
	if tx.destination != subject || msg["reply_to"] != "t-"+tid {
		t.Fatalf("wrong route %s, %v", tx.destination, msg)
	}
	tx.destination = ""
	tx.parent["reply_to"] = "t-task-55555555-5555-4555-8555-555555555556"
	if err := s.sendMessage(q, task, msg); err == nil || tx.destination != "" {
		t.Fatal("accepted untrusted stored address")
	}
}
