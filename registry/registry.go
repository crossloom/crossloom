package registry

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/crossloom/crossloom/pkg/crossloom"
)

type Definition[T any] struct {
	APIVersion   int
	ConfigSchema json.RawMessage
	Module       T
	Validate     func(crossloom.Config) error
}

type Modules struct {
	Transports Registry[crossloom.Transport]
	Inbounds   Registry[crossloom.InboundFactory]
}

var Default Modules

// Registry is safe for concurrent use. Its zero value is ready to use.
type Registry[T any] struct {
	mu      sync.RWMutex
	entries map[string]Definition[T]
}

func (r *Registry[T]) Register(name string, def Definition[T]) error {
	if name == "" || strings.TrimSpace(name) != name {
		return fmt.Errorf("invalid module type %q", name)
	}
	if def.APIVersion != crossloom.APIVersion {
		return fmt.Errorf("module %q requires API %d, have %d", name, def.APIVersion, crossloom.APIVersion)
	}
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(def.ConfigSchema, &schema); err != nil || schema == nil {
		return fmt.Errorf("module %q: config schema must be a JSON object", name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.entries[name]; ok {
		return fmt.Errorf("module %q already registered", name)
	}
	if r.entries == nil {
		r.entries = make(map[string]Definition[T])
	}
	def.ConfigSchema = slices.Clone(def.ConfigSchema)
	r.entries[name] = def
	return nil
}

func (r *Registry[T]) MustRegister(name string, def Definition[T]) {
	if err := r.Register(name, def); err != nil {
		panic(err)
	}
}

func (r *Registry[T]) Lookup(name string) (Definition[T], bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	def, ok := r.entries[name]
	def.ConfigSchema = slices.Clone(def.ConfigSchema)
	return def, ok
}
