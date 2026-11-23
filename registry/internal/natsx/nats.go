package natsx

import (
	"agentbus/registry/internal/config"
	"agentbus/registry/internal/protocol"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/nats-io/nats.go"
	"os"
	"time"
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
func (b *Bus) Provision(p, role, agent string) error {
	if !protocol.Project.MatchString(p) || !protocol.Token.MatchString(role) || !protocol.Token.MatchString(agent) {
		return fmt.Errorf("invalid subject token")
	}
	roleConsumer, directConsumer := ConsumerNames(p, role, agent)
	for _, v := range []struct{ stream, name, filter string }{{"TASKS", roleConsumer, "project." + p + ".role." + role + ".request"}, {"DIRECT", directConsumer, "project." + p + ".agent." + agent + ".message"}} {
		_, e := b.JS.AddConsumer(v.stream, &nats.ConsumerConfig{Durable: v.name, FilterSubject: v.filter, AckPolicy: nats.AckExplicitPolicy, AckWait: 60 * time.Second, MaxDeliver: 5, MaxAckPending: 64, DeliverPolicy: nats.DeliverAllPolicy})
		if e != nil {
			return e
		}
	}
	return nil
}

func ConsumerNames(project, role, agent string) (string, string) {
	if project == "PROJECT-001" {
		return "role-" + project + "-" + role, "agent-" + project + "-" + agent
	}
	scope := fmt.Sprintf("%d-%s-", len(project), project)
	return "role-" + scope + role, "agent-" + scope + agent
}
func (b *Bus) Publish(ctx context.Context, subject, id string, payload []byte) error {
	m := nats.NewMsg(subject)
	m.Data = payload
	m.Header.Set("Nats-Msg-Id", id)
	_, e := b.JS.PublishMsg(m, nats.Context(ctx))
	return e
}

// ACL is intended for the dev NATS user config; new memberships require a server reload.
func ACL(p, role, agent string) (map[string]any, error) {
	if !protocol.Project.MatchString(p) || !protocol.Token.MatchString(role) || !protocol.Token.MatchString(agent) {
		return nil, fmt.Errorf("invalid subject token")
	}
	pub := []string{"registry.agent.heartbeat"}
	roleConsumer, directConsumer := ConsumerNames(p, role, agent)
	for _, v := range []struct{ s, n string }{{"TASKS", roleConsumer}, {"DIRECT", directConsumer}} {
		pub = append(pub, "$JS.API.CONSUMER.MSG.NEXT."+v.s+"."+v.n, "$JS.API.CONSUMER.INFO."+v.s+"."+v.n, "$JS.ACK."+v.s+"."+v.n+".>")
	}
	return map[string]any{"publish": map[string]any{"allow": pub}, "subscribe": map[string]any{"allow": []string{"_INBOX.>"}}}, nil
}
