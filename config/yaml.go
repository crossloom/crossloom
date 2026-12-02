package config

import (
	"encoding/json"
	"fmt"

	"go.yaml.in/yaml/v3"
)

func yamlValue(n *yaml.Node) (any, error) {
	switch n.Kind {
	case yaml.MappingNode:
		if n.ShortTag() != "!!map" {
			break
		}
		m := make(map[string]any, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i]
			if key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" {
				return nil, fmt.Errorf("line %d: mapping keys must be strings", key.Line)
			}
			if _, ok := m[key.Value]; ok {
				return nil, fmt.Errorf("line %d: duplicate key %q", key.Line, key.Value)
			}
			value, err := yamlValue(n.Content[i+1])
			if err != nil {
				return nil, err
			}
			m[key.Value] = value
		}
		return m, nil
	case yaml.SequenceNode:
		if n.ShortTag() != "!!seq" {
			break
		}
		items := make([]any, len(n.Content))
		for i, child := range n.Content {
			value, err := yamlValue(child)
			if err != nil {
				return nil, err
			}
			items[i] = value
		}
		return items, nil
	case yaml.ScalarNode:
		switch n.ShortTag() {
		case "!!str":
			return n.Value, nil
		case "!!bool", "!!null", "!!int", "!!float":
			var value any
			if err := n.Decode(&value); err != nil {
				return nil, fmt.Errorf("line %d: invalid YAML scalar", n.Line)
			}
			if _, err := json.Marshal(value); err != nil {
				return nil, fmt.Errorf("line %d: invalid JSON scalar", n.Line)
			}
			return value, nil
		}
	case yaml.AliasNode:
		return nil, fmt.Errorf("line %d: YAML aliases are not supported", n.Line)
	}
	return nil, fmt.Errorf("line %d: unsupported YAML type %q", n.Line, n.ShortTag())
}
