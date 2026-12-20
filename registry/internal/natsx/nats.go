package natsx

import (
	"agentbus/registry/internal/config"
	"agentbus/registry/internal/protocol"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	RoleQueuesStream = "ROLE_QUEUES"
	TaskQueuesStream = "TASK_QUEUES"
)

type Bus struct {
	Conn *nats.Conn
	JS   nats.JetStreamContext
}

func New(c config.Config) (*Bus, error) {
	opts := []nats.Option{nats.Name("agentbus-registry"), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second)}
	if c.NATSUser != "" {
		opts = append(opts, nats.UserInfo(c.NATSUser, c.NATSPassword))
	}
	conn, e := nats.Connect(c.NATSURL, opts...)
	if e != nil {
		return nil, e
	}
	js, e := conn.JetStream()
	return &Bus{conn, js}, e
}

func (b *Bus) Bootstrap(path string) error {
	raw, e := os.ReadFile(path)
	if e != nil {
		return e
	}
	var streams []nats.StreamConfig
	if e = json.Unmarshal(raw, &streams); e != nil {
		return e
	}
	for _, s := range streams {
		if _, e = b.JS.StreamInfo(s.Name); errors.Is(e, nats.ErrStreamNotFound) {
			_, e = b.JS.AddStream(&s)
		} else if e == nil {
			_, e = b.JS.UpdateStream(&s)
		}
		if e != nil {
			return e
		}
	}
	return nil
}

// RoleQueueSubject returns c-<project_id>.<module_id>.<role_id>, or "" if any ID is invalid.
func RoleQueueSubject(projectID, moduleID, roleID string) string {
	if !protocol.ProjectID.MatchString(projectID) || !protocol.ModuleID.MatchString(moduleID) || !protocol.RoleID.MatchString(roleID) {
		return ""
	}
	return "c-" + projectID + "." + moduleID + "." + roleID
}

// TaskQueueSubject returns t-<task_id>, or "" if taskID is invalid.
func TaskQueueSubject(taskID string) string {
	if !protocol.TaskID.MatchString(taskID) {
		return ""
	}
	return "t-" + taskID
}

// WireSubject keeps stored addresses stable while giving JetStream an
// entire prefix token to match in the c.*.*.* and t.* stream filters.
func WireSubject(subject string) string {
	if !protocol.RoleQueueSubject.MatchString(subject) && !protocol.TaskQueueSubject.MatchString(subject) {
		return ""
	}
	return subject[:1] + "." + subject[2:]
}

func RoleConsumerName(projectID, moduleID, roleID string) string {
	return "role-" + projectID + "-" + moduleID + "-" + roleID
}

func TaskConsumerName(taskID string) string {
	return "task-" + taskID
}

func (b *Bus) ProvisionRoleQueue(projectID, moduleID, roleID string) error {
	subject := RoleQueueSubject(projectID, moduleID, roleID)
	if subject == "" {
		return fmt.Errorf("invalid role queue identifiers")
	}
	_, err := b.JS.AddConsumer(RoleQueuesStream, &nats.ConsumerConfig{
		Durable:       RoleConsumerName(projectID, moduleID, roleID),
		FilterSubject: WireSubject(subject),
		AckPolicy:     nats.AckExplicitPolicy,
		AckWait:       60 * time.Second,
		MaxDeliver:    5,
		MaxAckPending: 64,
		DeliverPolicy: nats.DeliverAllPolicy,
	})
	return err
}

func (b *Bus) Provision(projectID, moduleID, roleID, workerID string) error {
	if !protocol.WorkerID.MatchString(workerID) {
		return fmt.Errorf("invalid worker_id")
	}
	return b.ProvisionRoleQueue(projectID, moduleID, roleID)
}

func (b *Bus) ProvisionTaskQueue(taskID string) error {
	subject := TaskQueueSubject(taskID)
	if subject == "" {
		return fmt.Errorf("invalid task_id")
	}
	_, err := b.JS.AddConsumer(TaskQueuesStream, &nats.ConsumerConfig{
		Durable:       TaskConsumerName(taskID),
		FilterSubject: WireSubject(subject),
		AckPolicy:     nats.AckExplicitPolicy,
		AckWait:       60 * time.Second,
		MaxDeliver:    5,
		MaxAckPending: 64,
		DeliverPolicy: nats.DeliverAllPolicy,
	})
	return err
}

// CloseTaskQueue releases the runtime consumer for t-<task_id> after task completion.
// Persisted messages and task_md_file objects are retained in PostgreSQL and MinIO.
func (b *Bus) CloseTaskQueue(taskID string) error {
	if !protocol.TaskID.MatchString(taskID) {
		return fmt.Errorf("invalid task_id")
	}
	err := b.JS.DeleteConsumer(TaskQueuesStream, TaskConsumerName(taskID))
	if errors.Is(err, nats.ErrConsumerNotFound) {
		return nil
	}
	return err
}

func (b *Bus) Publish(ctx context.Context, subject, id string, payload []byte) error {
	wire := WireSubject(subject)
	if wire == "" {
		return fmt.Errorf("invalid delivery subject")
	}
	m := nats.NewMsg(wire)
	m.Data = payload
	m.Header.Set("Nats-Msg-Id", id)
	_, e := b.JS.PublishMsg(m, nats.Context(ctx))
	return e
}

// ACL renders dev NATS permissions for a worker participating in a project module-role.
func ACL(projectID, moduleID, roleID, workerID string) (map[string]any, error) {
	roleSubject := RoleQueueSubject(projectID, moduleID, roleID)
	if roleSubject == "" || !protocol.WorkerID.MatchString(workerID) {
		return nil, fmt.Errorf("invalid subject token")
	}
	roleConsumer := RoleConsumerName(projectID, moduleID, roleID)
	pub := []string{
		"$JS.API.CONSUMER.MSG.NEXT." + RoleQueuesStream + "." + roleConsumer,
		"$JS.API.CONSUMER.INFO." + RoleQueuesStream + "." + roleConsumer,
		"$JS.ACK." + RoleQueuesStream + "." + roleConsumer + ".>",
	}
	return map[string]any{
		"publish":   map[string]any{"allow": pub},
		"subscribe": map[string]any{"allow": []string{"_INBOX.>"}},
	}, nil
}
