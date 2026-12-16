// reads the yaml config file: the initial state, in the shapes of the api
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"go.yaml.in/yaml/v3"

	"github.com/crossloom/crossloom/api"
	"github.com/crossloom/crossloom/core"
)

type File struct {
	API *api.Config `json:"api,omitempty"`
	core.State
}

// one yaml document. unknown fields are errors at every level, module settings
// included
func Read(r io.Reader) (File, error) {
	dec := yaml.NewDecoder(r)
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return File{}, fmt.Errorf("yaml: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return File{}, errors.New("yaml: expected a single document")
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return File{}, fmt.Errorf("yaml: %w", err)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	var f File
	if err := d.Decode(&f); err != nil {
		return File{}, err
	}
	return f, nil
}
