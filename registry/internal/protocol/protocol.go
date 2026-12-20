package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
	"golang.org/x/text/unicode/norm"
)

const MaxEntry = 1 << 20
const MaxMessage = 65536
const MinFileSeq int64 = 1000000

const uuidPattern = `[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`

var (
	UUID             = regexp.MustCompile(`^` + uuidPattern + `$`)
	ProjectID        = regexp.MustCompile(`^project-` + uuidPattern + `$`)
	ModuleID         = regexp.MustCompile(`^module-` + uuidPattern + `$`)
	RoleID           = regexp.MustCompile(`^role-` + uuidPattern + `$`)
	WorkerID         = regexp.MustCompile(`^worker-` + uuidPattern + `$`)
	TaskID           = regexp.MustCompile(`^task-` + uuidPattern + `$`)
	TaskMdFileName   = regexp.MustCompile(`^task-` + uuidPattern + `_[1-9][0-9]{6,}\.md$`)
	RoleQueueSubject = regexp.MustCompile(`^c-project-` + uuidPattern + `\.module-` + uuidPattern + `\.role-` + uuidPattern + `$`)
	TaskQueueSubject = regexp.MustCompile(`^t-task-` + uuidPattern + `$`)
	SHA              = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

var compiled map[string]*jsonschema.Schema

func init() {
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	raw, ok := contracts["entities.schema.json"]
	if !ok {
		panic("missing embedded entities.schema.json")
	}
	var root any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		panic(err)
	}
	const baseID = "https://agentbus.local/schemas/entities.schema.json"
	if err := c.AddResource(baseID, root); err != nil {
		panic(err)
	}
	// Register targeted sub-schema wrappers referencing $defs in entities.schema.json.
	wrappers := map[string]string{
		"agent_msg":           `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"` + baseID + `#/$defs/agent_msg"}`,
		"task_md_file":        `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"` + baseID + `#/$defs/task_md_file"}`,
		"task_md_file_fields": `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"` + baseID + `#/$defs/task_md_fields"}`,
	}
	compiled = map[string]*jsonschema.Schema{}
	for name, doc := range wrappers {
		var v any
		if err := json.Unmarshal([]byte(doc), &v); err != nil {
			panic(err)
		}
		uri := "https://agentbus.local/schemas/" + name + ".json"
		if err := c.AddResource(uri, v); err != nil {
			panic(err)
		}
		s, err := c.Compile(uri)
		if err != nil {
			panic(err)
		}
		compiled[name] = s
	}
}

func Validate(name string, v any) error {
	s, ok := compiled[name]
	if !ok {
		return fmt.Errorf("unknown schema %q", name)
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	var normalized any
	if err := json.Unmarshal(raw, &normalized); err != nil {
		return err
	}
	return s.Validate(normalized)
}

func ValidateAgentMsg(v any) error {
	if err := Validate("agent_msg", v); err != nil {
		return fmt.Errorf("InvalidMessage: %w", err)
	}
	return nil
}

// ValidatePathSegment checks that a readable entity name (project, module, or role name)
// is safe to use as a single local workspace or MinIO path segment.
func ValidatePathSegment(seg string) error {
	if seg == "" || seg == "." || seg == ".." || len(seg) > 255 ||
		!utf8.ValidString(seg) || !norm.NFC.IsNormalString(seg) ||
		strings.ContainsAny(seg, "/\\\x00\r\n") {
		return fmt.Errorf("InvalidPathSegment: %q", seg)
	}
	return nil
}

func walk(n *yaml.Node, depth int) error {
	if depth > 20 || n.Anchor != "" || n.Kind == yaml.AliasNode || n.Style&yaml.TaggedStyle != 0 {
		return fmt.Errorf("UnsafeYAML")
	}
	if n.Kind == yaml.MappingNode {
		seen := map[string]bool{}
		for i := 0; i < len(n.Content); i += 2 {
			k := n.Content[i]
			if k.Kind != yaml.ScalarNode || k.Tag != "!!str" || seen[k.Value] {
				return fmt.Errorf("UnsafeYAML")
			}
			seen[k.Value] = true
		}
	}
	if n.Kind == yaml.ScalarNode {
		switch n.Tag {
		case "!!str", "!!int", "!!float", "!!bool", "!!null":
		default:
			return fmt.Errorf("UnsafeYAML")
		}
		if n.Tag != "!!str" && len(n.Value) > 128 {
			return fmt.Errorf("UnsafeYAML")
		}
	}
	for _, child := range n.Content {
		if err := walk(child, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// Parse parses a task_md_file Markdown document (YAML front matter + body),
// validating safe YAML and fields_in_md_file against entities.schema.json.
func Parse(data []byte) (map[string]any, []byte, error) {
	if len(data) > MaxEntry || !utf8.Valid(data) || !bytes.HasPrefix(data, []byte("---\n")) {
		return nil, nil, fmt.Errorf("InvalidDocument")
	}
	end := bytes.Index(data[4:], []byte("\n---\n"))
	if end < 0 || end > 65536 {
		return nil, nil, fmt.Errorf("InvalidDocument")
	}
	end += 4
	var n yaml.Node
	if err := yaml.Unmarshal(data[4:end], &n); err != nil {
		return nil, nil, fmt.Errorf("UnsafeYAML: %w", err)
	}
	if err := walk(&n, 0); err != nil {
		return nil, nil, err
	}
	if len(n.Content) != 1 || n.Content[0].Kind != yaml.MappingNode {
		return nil, nil, fmt.Errorf("UnsafeYAML")
	}
	var m map[string]any
	if err := n.Decode(&m); err != nil {
		return nil, nil, fmt.Errorf("UnsafeYAML")
	}
	body := data[end+5:]
	if _, exists := m["content"]; exists {
		return nil, nil, fmt.Errorf("InvalidDocument: content belongs in the body")
	}
	m["content"] = string(body)
	if err := Validate("task_md_file_fields", m); err != nil {
		return nil, nil, fmt.Errorf("InvalidDocument: %w", err)
	}
	if task, ok := m["task_id"].(string); ok {
		var previous time.Time
		for _, item := range m["history"].([]any) {
			msg := item.(map[string]any)
			if msg["task_id"] != task {
				return nil, nil, fmt.Errorf("InvalidDocument: unrelated history")
			}
			if raw, ok := msg["created_at"].(string); ok {
				stamp, err := time.Parse(time.RFC3339Nano, raw)
				if err != nil || stamp.Before(previous) {
					return nil, nil, fmt.Errorf("InvalidDocument: unordered history")
				}
				previous = stamp
			}
		}
	}
	return m, body, nil
}
