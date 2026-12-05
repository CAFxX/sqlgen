// Package httpapi serves the read side of the marketplace over HTTP: searching and product pages.
//
// Everything a client sends is turned into the application's domain types here or refused with 400;
// entities are named by their public ids only. Which marketplace a request is for is decided by the
// server (TenantResolver), never by a parameter of the request.
//
//	GET /v1/search          q, category (id), brand (repeatable), opt.<key> (repeatable),
//	                        flag.<key>=true|false, range.<key>=lo..hi (plain decimals, exact, as
//	                        the min and max of a numeric facet), min_price, max_price (minor
//	                        units), sort, limit, cursor
//	GET /v1/products/{id}
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/app"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/search"
)

// TenantResolver decides which marketplace serves a request.
type TenantResolver func(*http.Request) (platform.TenantID, bool)

// Hosts resolves the marketplace by the host name of the request; the keys are in lower case.
func Hosts(tenants map[string]platform.TenantID) TenantResolver {
	return func(r *http.Request) (platform.TenantID, bool) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host // no port
		}
		id, ok := tenants[strings.ToLower(host)]
		return id, ok
	}
}

// Config is what a handler needs. Every field but Log is required.
type Config struct {
	App     *app.App
	Tenant  TenantResolver
	Timeout time.Duration // of one request, the database included
	Log     *slog.Logger  // where failures that are the server's own go; nil: slog.Default()
}

type server struct{ Config }

// New returns the API's handler.
func New(c Config) http.Handler {
	if c.App == nil || c.Tenant == nil || c.Timeout <= 0 {
		panic("httpapi: App, Tenant and a positive Timeout are required")
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
	s := &server{c}
	mux := http.NewServeMux()
	mux.Handle("GET /v1/search", s.endpoint(s.search))
	mux.Handle("GET /v1/products/{id}", s.endpoint(s.product))
	return mux
}

// NewServer wraps the handler in a server whose connections cannot be held open or fed without
// bound.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr: addr, Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 16 << 10,
	}
}

// errBadInput marks what the client got wrong in a request.
var errBadInput = errors.New("bad request")

type failure struct {
	Error string `json:"error"`
}

// endpoint resolves the marketplace, bounds the request's time and writes what the operation
// returns, or the status its error stands for.
func (s *server) endpoint(
	op func(context.Context, platform.TenantID, *http.Request) (any, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := s.Tenant(r)
		if !ok {
			reply(w, http.StatusNotFound, failure{"unknown marketplace"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), s.Timeout)
		defer cancel()
		body, err := op(ctx, tenant, r)
		switch {
		case err == nil:
			reply(w, http.StatusOK, body)
		case errors.Is(err, errBadInput), errors.Is(err, search.ErrBadRequest):
			reply(w, http.StatusBadRequest, failure{err.Error()})
		case errors.Is(err, app.ErrNotFound):
			reply(w, http.StatusNotFound, failure{err.Error()})
		case ctx.Err() != nil:
			// A request out of time is the server's to look into; one its client gave up is not.
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				s.Log.WarnContext(ctx, "request timed out", "path", r.URL.Path,
					"timeout", s.Timeout, "error", err)
			}
			reply(w, http.StatusServiceUnavailable, failure{"the request took too long"})
		default:
			s.Log.ErrorContext(ctx, "request failed", "path", r.URL.Path, "error", err)
			reply(w, http.StatusInternalServerError, failure{"internal error"})
		}
	})
}

func reply(w http.ResponseWriter, status int, body any) {
	b, err := json.Marshal(body)
	if err != nil {
		status, b = http.StatusInternalServerError, []byte(`{"error":"internal error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	w.Write(b) //nolint:errcheck // the client is gone; there is nobody to tell
}
