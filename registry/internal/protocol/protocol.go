package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
	"golang.org/x/text/unicode/norm"
	"regexp"
	"strings"
	"unicode/utf8"
)

const MaxEntry = 1 << 20

var Token = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
var Project = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`)
var DocID = regexp.MustCompile(`^[A-Z]{1,3}[0-9]+$`)
var Revision = regexp.MustCompile(`^R[1-9][0-9]*$`)
var Trace = regexp.MustCompile(`^T[1-9][0-9]*$`)
var DocType = regexp.MustCompile(`^[A-Z]{1,3}$`)
var SHA = regexp.MustCompile(`^[a-f0-9]{64}$`)
var compiled map[string]*jsonschema.Schema

func init() {
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	for name, raw := range contracts {
		var v any
		if err := json.Unmarshal([]byte(raw), &v); err != nil {
			panic(err)
		}
		if err := c.AddResource("https://agentbus.local/schemas/"+name, v); err != nil {
			panic(err)
		}
	}
	compiled = map[string]*jsonschema.Schema{}
	for _, name := range []string{"document.frontmatter.v1.json", "envelope.v1.json"} {
		s, e := c.Compile("https://agentbus.local/schemas/" + name)
		if e != nil {
			panic(e)
		}
		compiled[name] = s
	}
}
func Validate(name string, v any) error {
	raw, e := json.Marshal(v)
	if e != nil {
		return e
	}
	var normalized any
	if e = json.Unmarshal(raw, &normalized); e != nil {
		return e
	}
	return compiled[name].Validate(normalized)
}
func Path(p string) error {
	if !utf8.ValidString(p) || !norm.NFC.IsNormalString(p) || !strings.HasPrefix(p, "files/") || strings.ContainsAny(p, "\\\x00\r\n") {
		return fmt.Errorf("InvalidDocument: unsafe path")
	}
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." || len(part) > 255 {
			return fmt.Errorf("InvalidDocument: unsafe path")
		}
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
	if err := Validate("document.frontmatter.v1.json", m); err != nil {
		return nil, nil, fmt.Errorf("InvalidDocument: %w", err)
	}
	paths := map[string]bool{}
	for _, f := range m["child_files"].([]any) {
		p, ok := f.(string)
		if !ok {
			p = f.(map[string]any)["path"].(string)
		}
		if err := Path(p); err != nil {
			return nil, nil, err
		}
		if paths[p] {
			return nil, nil, fmt.Errorf("InvalidDocument: duplicate path")
		}
		paths[p] = true
	}
	for _, r := range m["history"].([]any) {
		ref := r.(map[string]any)
		if ref["id"] == m["id"] && ref["revision"] == m["revision"] {
			return nil, nil, fmt.Errorf("InvalidDocument: self reference")
		}
	}
	return m, data[end+5:], nil
}
