package registry_test

import (
	"testing"

	"github.com/crossloom/crossloom/pkg/crossloom"
	"github.com/crossloom/crossloom/registry"
)

func TestRegister(t *testing.T) {
	var reg registry.Registry[string]
	def := registry.Definition[string]{APIVersion: crossloom.APIVersion, ConfigSchema: []byte(`{}`), Module: "first"}
	if err := reg.Register("stub", def); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register("stub", def); err == nil {
		t.Fatal("accepted duplicate module")
	}
	def.ConfigSchema[0] = '['
	got, ok := reg.Lookup("stub")
	if !ok || got.Module != "first" || string(got.ConfigSchema) != "{}" {
		t.Fatalf("lookup = %+v, %v", got, ok)
	}
	got.ConfigSchema[0] = '['
	got, _ = reg.Lookup("stub")
	if string(got.ConfigSchema) != "{}" {
		t.Fatal("lookup exposed the registered schema")
	}
	def = got
	def.APIVersion++
	if err := reg.Register("future", def); err == nil {
		t.Fatal("accepted incompatible module")
	}
	def.APIVersion = crossloom.APIVersion
	def.ConfigSchema = []byte(`null`)
	if err := reg.Register("invalid", def); err == nil {
		t.Fatal("accepted non-object schema")
	}
}
