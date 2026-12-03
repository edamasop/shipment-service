package http

import (
	stdhttp "net/http"

	"github.com/edamasop/auth/auth"
	"github.com/edamasop/observability/tracing"

	"shipment-service/internal/delivery/http/v1"
)

// Options carries everything the HTTP layer needs besides the route handlers.
type Options struct {
	AllowedOrigins []string
	Monitoring     MonitoringDeps
	Auth           *auth.Manager
}

func NewRouter(handlers *Handlers, opts Options) stdhttp.Handler {
	mux := stdhttp.NewServeMux()
	v1.RegisterShipmentRoutes(mux, handlers.Shipment)

	httpStats := newHTTPMetrics()
	registerMonitoring(mux, opts.Monitoring, httpStats)

	// Outermost first: a panic anywhere below is recovered, every response
	// carries a request id, and every request is logged and counted.
	handler := chain(
		mux,
		withRecovery(opts.Monitoring.Log),
		withRequestID,
		withCORS(opts.AllowedOrigins),
		withAccessLog(opts.Monitoring.Log),
		withMetrics(httpStats),
	)
	if opts.Auth != nil {
		handler = opts.Auth.Middleware(isPublicPath, handler)
	}
	// Resolve the route before auth can reject a request. This makes the route
	// available to both access logs and the outer tracing middleware on 401s.
	handler = withRoutePattern(mux)(handler)

	return tracing.HTTPMiddleware("shipment-service", handler)
}

func isPublicPath(r *stdhttp.Request) bool {
	switch r.URL.Path {
	case "/health", "/ready", "/metrics":
		return true
	default:
		return false
	}
}

func chain(handler stdhttp.Handler, middlewares ...func(stdhttp.Handler) stdhttp.Handler) stdhttp.Handler {
	for i := len(middlewares) - 1; i >= 0; i-- {
		handler = middlewares[i](handler)
	}

	return handler
}
