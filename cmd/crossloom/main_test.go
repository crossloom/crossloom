package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/registry"
)

func TestCommands(t *testing.T) {
	var modules registry.Modules
	modules.Transports.MustRegister("stub", registry.Definition[crossloom.Transport]{
		APIVersion:   crossloom.APIVersion,
		ConfigSchema: []byte(`{"type":"object","additionalProperties":false}`),
	})
	for _, args := range [][]string{{"schema"}, {"schema", "transport", "stub"}} {
		var out bytes.Buffer
		if err := run(args, &out, &modules); err != nil || !json.Valid(out.Bytes()) {
			t.Fatalf("%v: output %q, error %v", args, out.String(), err)
		}
	}
	file := filepath.Join(t.TempDir(), "server.yaml")
	cfg := `schema_version: 1
listeners: [{type: stub, name: main}]
auth: {crypto_profile: hybrid, private_key_file: server.key}
`
	if err := os.WriteFile(file, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"check", file}, io.Discard, &modules); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"check", file}, io.Discard, &registry.Modules{}); err == nil || !strings.Contains(err.Error(), "unknown module") {
		t.Fatalf("check error = %v, want unknown module", err)
	}
}
