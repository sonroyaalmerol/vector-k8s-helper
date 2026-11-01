package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestHealthHandler(t *testing.T) {
	var ready atomic.Bool
	handler := healthHandler(&ready)

	tests := []struct {
		name       string
		path       string
		ready      bool
		statusCode int
	}{
		{name: "health before seed", path: "/health", statusCode: http.StatusNoContent},
		{name: "readiness before seed", path: "/ready", statusCode: http.StatusServiceUnavailable},
		{name: "readiness after seed", path: "/ready", ready: true, statusCode: http.StatusNoContent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ready.Store(tt.ready)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, tt.path, nil))
			if response.Code != tt.statusCode {
				t.Fatalf("GET %s returned %d, want %d", tt.path, response.Code, tt.statusCode)
			}
		})
	}
}
