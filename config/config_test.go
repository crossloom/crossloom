package config_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/crossloom/crossloom/config"
	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/registry"
)

const client = `schema_version: 1
inbounds:
  - {type: stub, tag: local}
server:
  public_key: BASE64
  crypto_profile: hybrid
  transports: [main]
transports:
  - name: main
    type: stub
    address: example.com:443
    settings: {mux: yamux}
auth:
  private_key_file: device.key
`

const server = `schema_version: 1
listeners:
  - {type: stub, name: main, listen: '127.0.0.1:443'}
auth:
  crypto_profile: hybrid
  private_key_file: server.key
  hello_window: 120s
`

func TestCheck(t *testing.T) {
	var modules registry.Modules
	modules.Transports.MustRegister("stub", registry.Definition[crossloom.Transport]{
		APIVersion: crossloom.APIVersion,
		ConfigSchema: []byte(`{
		  "type": "object", "additionalProperties": false,
		  "properties": {"mux": {"const": "yamux"}}
		}`),
		Validate: func(cfg crossloom.Config) error {
			if cfg.Address == "" && cfg.Listen == "" {
				return errors.New("endpoint required")
			}
			return nil
		},
	})
	modules.Inbounds.MustRegister("stub", registry.Definition[crossloom.InboundFactory]{
		APIVersion:   crossloom.APIVersion,
		ConfigSchema: []byte(`{"type":"object","additionalProperties":false}`),
	})
	for _, tc := range []struct{ name, input, want string }{
		{"client", client, ""},
		{"server", server, ""},
		{"empty", "", "read YAML"},
		{"second document", server + "---\n{}\n", "single YAML document"},
		{"version", strings.Replace(server, "version: 1", "version: 2", 1), "schema_version"},
		{"server profile", strings.Replace(server, "  crypto_profile: hybrid\n", "", 1), "crypto_profile"},
		{"unknown field", server + "unknown: true\n", "unknown"},
		{"module field", strings.Replace(client, "    settings:", "    mux: yamux\n    settings:", 1), "mux"},
		{"settings field", strings.Replace(client, "{mux: yamux}", "{extra: true}", 1), "extra"},
		{"settings enum", strings.Replace(client, "{mux: yamux}", "{mux: other}", 1), "mux"},
		{"settings null", strings.Replace(client, "{mux: yamux}", "null", 1), "settings"},
		{"endpoint", strings.Replace(client, "    address: example.com:443\n", "", 1), "endpoint required"},
		{"missing module", strings.Replace(server, "type: stub", "type: absent", 1), "unknown module"},
		{"missing reference", strings.Replace(client, "transports: [main]", "transports: [absent]", 1), "no transport named"},
		{"duplicate module", strings.Replace(server, "auth:", "  - {type: stub, name: main}\nauth:", 1), "duplicate name"},
		{"duplicate key", server + "schema_version: 1\n", "duplicate key"},
		{"mixed roles", client + "listeners: [{type: stub, name: main}]\n", "oneOf"},
		{"alias", strings.Replace(client, "{mux: yamux}", "{mux: &mux yamux, extra: *mux}", 1), "aliases"},
		{"non-string key", strings.Replace(client, "{mux: yamux}", "{1: yamux}", 1), "keys must be strings"},
		{"non-finite float", strings.Replace(client, "{mux: yamux}", "{mux: .inf}", 1), "invalid JSON scalar"},
		{"too large", server + strings.Repeat(" ", 1<<20), "exceeds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := config.Check(strings.NewReader(tc.input), &modules)
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("check error = %v, want %q", err, tc.want)
			}
		})
	}
}
