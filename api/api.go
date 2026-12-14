// Package api serves the control API: JSON over HTTP, one resource per
// path, the same shapes as the configuration file.
package api

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"strconv"
	"strings"

	"github.com/crossloom/crossloom/core"
	"github.com/crossloom/crossloom/pkg/crossloom"
)

// Config selects where the API listens and how it authenticates.
type Config struct {
	// Listen is host:port for TCP or unix:/path for a Unix socket.
	Listen string `json:"listen"`
	// Token, if set, must be sent as "Authorization: Bearer <token>".
	Token string `json:"token,omitempty"`
}

type Server struct {
	srv *http.Server
	ln  net.Listener
}

// Start binds the API and serves it in the background.
func Start(cfg Config, c *core.Core) (*Server, error) {
	ln, err := listen(cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("api: %w", err)
	}
	s := &Server{ln: ln, srv: &http.Server{Handler: Handler(c, cfg.Token)}}
	go s.srv.Serve(ln)
	return s, nil
}

func listen(addr string) (net.Listener, error) {
	if path, ok := strings.CutPrefix(addr, "unix:"); ok {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		return net.Listen("unix", path)
	}
	if addr == "" {
		return nil, errors.New("listen is required")
	}
	return net.Listen("tcp", addr)
}

func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Close stops the server, including event streams.
func (s *Server) Close() error { return s.srv.Close() }

// Handler returns the API routes. An empty token disables authentication.
func Handler(c *core.Core, token string) http.Handler {
	mux := http.NewServeMux()
	h := handlers{c}
	mux.HandleFunc("GET /v1/state", h.state)
	mux.HandleFunc("GET /v1/modules", h.modules)
	mux.HandleFunc("GET /v1/users", h.users)
	mux.HandleFunc("PUT /v1/state", h.putState)
	mux.HandleFunc("GET /v1/users/{name}", h.user)
	mux.HandleFunc("PUT /v1/users/{name}", h.putUser)
	mux.HandleFunc("PUT /v1/users/{name}/used", h.setUsed)
	mux.HandleFunc("DELETE /v1/users/{name}", h.deleteUser)
	mux.HandleFunc("GET /v1/inbounds", h.inbounds)
	mux.HandleFunc("PUT /v1/inbounds/{tag}", h.putInbound)
	mux.HandleFunc("DELETE /v1/inbounds/{tag}", h.deleteInbound)
	mux.HandleFunc("GET /v1/outbounds", h.outbounds)
	mux.HandleFunc("PUT /v1/outbounds/{tag}", h.putOutbound)
	mux.HandleFunc("DELETE /v1/outbounds/{tag}", h.deleteOutbound)
	mux.HandleFunc("GET /v1/routes", h.routes)
	mux.HandleFunc("PUT /v1/routes", h.putRoutes)
	mux.HandleFunc("GET /v1/connections", h.connections)
	mux.HandleFunc("DELETE /v1/connections", h.closeConnections)
	mux.HandleFunc("GET /v1/stats", h.stats)
	mux.HandleFunc("GET /v1/events", h.events)
	// Go runtime profiles, for go tool pprof.
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	if token == "" {
		return mux
	}
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="crossloom"`)
			writeError(w, http.StatusUnauthorized, errors.New("invalid or missing bearer token"))
			return
		}
		mux.ServeHTTP(w, r)
	})
}

type handlers struct{ c *core.Core }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

// done answers a change: 204 on success, otherwise an error whose status
// follows the core error kind.
func done(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, core.ErrNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, core.ErrConflict):
		writeError(w, http.StatusConflict, err)
	default:
		writeError(w, http.StatusBadRequest, err)
	}
}

// decode reads a JSON body strictly: unknown fields and trailing data are
// errors.
func decode(r *http.Request, v any) error {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return fmt.Errorf("body: %w", err)
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return errors.New("body: trailing data")
	}
	return nil
}

func (h handlers) state(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.c.Snapshot())
}

func (h handlers) modules(w http.ResponseWriter, _ *http.Request) {
	in, out, tr := crossloom.Modules()
	writeJSON(w, http.StatusOK, map[string][]string{"inbounds": in, "outbounds": out, "transports": tr})
}

func (h handlers) users(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.c.Users())
}

// putState changes the running state into the body, touching only what
// differs.
func (h handlers) putState(w http.ResponseWriter, r *http.Request) {
	var s core.State
	if err := decode(r, &s); err != nil {
		done(w, err)
		return
	}
	done(w, h.c.Reconcile(s))
}

func (h handlers) user(w http.ResponseWriter, r *http.Request) {
	u, err := h.c.User(r.PathValue("name"))
	if err != nil {
		done(w, err)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

// putUser takes a user without the name, which comes from the path.
func (h handlers) putUser(w http.ResponseWriter, r *http.Request) {
	var u core.User
	if err := decode(r, &u); err != nil {
		done(w, err)
		return
	}
	if u.Name != "" {
		writeError(w, http.StatusBadRequest, errors.New("name comes from the path"))
		return
	}
	u.Name = r.PathValue("name")
	done(w, h.c.PutUser(u))
}

func (h handlers) setUsed(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Used *uint64 `json:"used"`
	}
	if err := decode(r, &body); err != nil {
		done(w, err)
		return
	}
	if body.Used == nil {
		writeError(w, http.StatusBadRequest, errors.New("used is required"))
		return
	}
	done(w, h.c.SetUsed(r.PathValue("name"), *body.Used))
}

func (h handlers) deleteUser(w http.ResponseWriter, r *http.Request) {
	done(w, h.c.DeleteUser(r.PathValue("name")))
}

func readModule(r *http.Request) (core.Module, error) {
	var spec crossloom.Spec
	if err := decode(r, &spec); err != nil {
		return core.Module{}, err
	}
	return core.Module{Tag: r.PathValue("tag"), Type: spec.Type, Settings: spec.Settings}, nil
}

func (h handlers) inbounds(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.c.Inbounds())
}

func (h handlers) putInbound(w http.ResponseWriter, r *http.Request) {
	m, err := readModule(r)
	if err == nil {
		err = h.c.PutInbound(m)
	}
	done(w, err)
}

func (h handlers) deleteInbound(w http.ResponseWriter, r *http.Request) {
	done(w, h.c.DeleteInbound(r.PathValue("tag")))
}

func (h handlers) outbounds(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.c.Outbounds())
}

func (h handlers) putOutbound(w http.ResponseWriter, r *http.Request) {
	m, err := readModule(r)
	if err == nil {
		err = h.c.PutOutbound(m)
	}
	done(w, err)
}

func (h handlers) deleteOutbound(w http.ResponseWriter, r *http.Request) {
	done(w, h.c.DeleteOutbound(r.PathValue("tag")))
}

func (h handlers) routes(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.c.Routes())
}

func (h handlers) putRoutes(w http.ResponseWriter, r *http.Request) {
	var routes []core.Rule
	err := decode(r, &routes)
	if err == nil {
		err = h.c.PutRoutes(routes)
	}
	done(w, err)
}

func filter(r *http.Request) (core.Filter, error) {
	q := r.URL.Query()
	for name := range q {
		switch name {
		case "id", "user", "inbound", "outbound", "all":
		default:
			return core.Filter{}, fmt.Errorf("unknown query parameter %q", name)
		}
	}
	f := core.Filter{User: q.Get("user"), Inbound: q.Get("inbound"), Outbound: q.Get("outbound")}
	if s := q.Get("id"); s != "" {
		id, err := strconv.ParseUint(s, 10, 64)
		if err != nil || id == 0 {
			return core.Filter{}, errors.New("id must be a positive integer")
		}
		f.ID = id
	}
	return f, nil
}

func (h handlers) connections(w http.ResponseWriter, r *http.Request) {
	f, err := filter(r)
	if err != nil {
		done(w, err)
		return
	}
	writeJSON(w, http.StatusOK, h.c.Connections(f))
}

func (h handlers) closeConnections(w http.ResponseWriter, r *http.Request) {
	f, err := filter(r)
	if err != nil {
		done(w, err)
		return
	}
	if f == (core.Filter{}) && !r.URL.Query().Has("all") {
		// An empty filter would match every connection; require it to be
		// spelled out.
		done(w, errors.New("give id, user, inbound or outbound; to close everything use ?all"))
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"closed": h.c.CloseConnections(f)})
}

func (h handlers) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.c.Stats())
}

// events streams newline-delimited JSON events until the client
// disconnects.
func (h handlers) events(w http.ResponseWriter, r *http.Request) {
	sub := h.c.Subscribe()
	defer sub.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	enc := json.NewEncoder(w)
	for {
		ev, err := sub.Next(r.Context())
		if err != nil {
			return
		}
		if enc.Encode(ev) != nil || rc.Flush() != nil {
			return
		}
	}
}
