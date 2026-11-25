package router

import (
	"context"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorelay/internal/connector"
	"gorelay/internal/handler"
	"gorelay/internal/mcpserver"
	"gorelay/internal/queue"
)

func SetupRouter(services ...*connector.Service) *gin.Engine {
	var connSvc *connector.Service
	if len(services) > 0 {
		connSvc = services[0]
	}

	r := gin.Default()
	r.StaticFile("/", "./web/index.html")
	r.StaticFile("/evidence", "./web/evidence.html")
	r.GET("/livez", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/healthz", func(c *gin.Context) {
		checks := map[string]string{}
		ready := true
		pingCtx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		if connSvc != nil && connSvc.DB != nil {
			sqlDB, err := connSvc.DB.DB()
			if err != nil {
				ready = false
				checks["mysql"] = "error: " + err.Error()
			} else if err := sqlDB.PingContext(pingCtx); err != nil {
				ready = false
				checks["mysql"] = "error: " + err.Error()
			} else {
				checks["mysql"] = "ok"
			}
		}
		if queue.Client != nil {
			if err := queue.Client.Ping(pingCtx).Err(); err != nil {
				ready = false
				checks["redis"] = "error: " + err.Error()
			} else {
				checks["redis"] = "ok"
			}
		}
		if !ready {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "degraded", "checks": checks})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok", "checks": checks})
	})

	tracer := mcpserver.NewTraceStore(512)
	auth := authMiddleware()
	if connSvc != nil {
		publicBaseURL := strings.TrimSpace(os.Getenv("GORELAY_PUBLIC_BASE_URL"))
		backend := mcpserver.ConnectorBackend{Service: connSvc}
		mcpHandler := mcpserver.NewHandlerWithTracer(backend, publicBaseURL, tracer)
		r.Any("/mcp", auth, gin.WrapH(mcpHandler))
		v3 := mcpserver.NewHandlerWithOptions(backend, publicBaseURL, tracer, mcpserver.HandlerOptions{V3Only: true})
		r.Any("/mcp/v3", auth, gin.WrapH(v3))
	}

	h := handler.V2Handler{Service: connSvc, Tracer: tracer}
	v1 := r.Group("/api/v1", auth)
	{
		v1.GET("/connectors", h.ListConnectors)
		v1.GET("/metrics/summary", requireAdmin, h.MetricsSummary)
		v1.GET("/traces", requireAdmin, h.ListTraces)
		v1.GET("/traces/:trace_id", requireAdmin, h.GetTrace)
		v1.GET("/drift-events", requireAdmin, h.ListDriftEvents)
		v1.GET("/canary-runs", requireAdmin, h.ListCanaryRuns)
		v1.GET("/sources/:id/export", h.ExportSource)
		v1.GET("/jobs/:id", h.GetJob)
		v1.GET("/jobs/:id/export", h.ExportJob)
		v1.GET("/evidence", h.ReadEvidence)
	}
	return r
}
