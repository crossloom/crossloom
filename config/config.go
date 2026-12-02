package config

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/registry"
)

//go:embed schema.json
var schemaJSON []byte

var commonSchema = mustCompile(schemaJSON)

const maxConfigBytes = 1 << 20

func Schema() json.RawMessage { return slices.Clone(schemaJSON) }

func ModuleSchema(modules *registry.Modules, kind, name string) (json.RawMessage, error) {
	switch kind {
	case "transport":
		if def, ok := modules.Transports.Lookup(name); ok {
			return def.ConfigSchema, nil
		}
	case "inbound":
		if def, ok := modules.Inbounds.Lookup(name); ok {
			return def.ConfigSchema, nil
		}
	default:
		return nil, fmt.Errorf("unknown module kind %q", kind)
	}
	return nil, fmt.Errorf("unknown %s type %q", kind, name)
}

// Check validates a single YAML document without starting any modules.
func Check(r io.Reader, modules *registry.Modules) error {
	data, err := io.ReadAll(io.LimitReader(r, maxConfigBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxConfigBytes {
		return errors.New("configuration exceeds 1 MiB")
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return fmt.Errorf("read YAML: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return fmt.Errorf("read YAML: %w", err)
		}
		return errors.New("expected a single YAML document")
	}
	value, err := yamlValue(doc.Content[0])
	if err != nil {
		return err
	}
	if err := commonSchema.Validate(value); err != nil {
		return err
	}
	root := value.(map[string]any)
	if err := checkModules(root, "listeners", "name", &modules.Transports); err != nil {
		return err
	}
	if err := checkModules(root, "inbounds", "tag", &modules.Inbounds); err != nil {
		return err
	}
	if err := checkModules(root, "transports", "name", &modules.Transports); err != nil {
		return err
	}
	if server, ok := root["server"].(map[string]any); ok {
		names := make(map[string]bool)
		for _, v := range root["transports"].([]any) {
			names[v.(map[string]any)["name"].(string)] = true
		}
		for _, v := range server["transports"].([]any) {
			if !names[v.(string)] {
				return fmt.Errorf("server.transports: no transport named %q", v)
			}
		}
	}
	return nil
}

func checkModules[T any](root map[string]any, list, key string, reg *registry.Registry[T]) error {
	items, _ := root[list].([]any)
	seen := make(map[string]bool, len(items))
	schemas := make(map[string]*jsonschema.Schema)
	for i, v := range items {
		item := v.(map[string]any)
		name := item[key].(string)
		if seen[name] {
			return fmt.Errorf("%s[%d]: duplicate %s %q", list, i, key, name)
		}
		seen[name] = true
		kind := item["type"].(string)
		def, ok := reg.Lookup(kind)
		if !ok {
			return fmt.Errorf("%s[%d]: unknown module type %q", list, i, kind)
		}
		schema := schemas[kind]
		if schema == nil {
			var err error
			schema, err = compile(def.ConfigSchema)
			if err != nil {
				return fmt.Errorf("%s[%d]: invalid schema for %q: %w", list, i, kind, err)
			}
			schemas[kind] = schema
		}
		settings, ok := item["settings"].(map[string]any)
		if !ok {
			settings = map[string]any{}
		}
		if err := schema.Validate(settings); err != nil {
			return fmt.Errorf("%s[%d].settings: %w", list, i, err)
		}
		if def.Validate != nil {
			address, _ := item["address"].(string)
			listen, _ := item["listen"].(string)
			cfg := crossloom.Config{Name: name, Address: address, Listen: listen, Settings: settings}
			if err := def.Validate(cfg); err != nil {
				return fmt.Errorf("%s[%d]: %w", list, i, err)
			}
		}
	}
	return nil
}

func mustCompile(raw []byte) *jsonschema.Schema {
	schema, err := compile(raw)
	if err != nil {
		panic(err)
	}
	return schema
}

func compile(raw []byte) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	const location = "https://crossloom.invalid/schema.json"
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(offlineLoader{})
	if err := compiler.AddResource(location, doc); err != nil {
		return nil, err
	}
	return compiler.Compile(location)
}

type offlineLoader struct{}

func (offlineLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("external schema references are not supported: %s", url)
}
