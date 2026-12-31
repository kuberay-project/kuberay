package historyserver

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestObservabilityEndpoints(t *testing.T) {
	s := &ServerHandler{sessionLoader: NewSessionLoader(context.Background(), nil, DefaultSessionProcessTimeout, 2, 0, 0)}
	for _, enabled := range []bool{false, true} {
		s.EnablePprof = enabled
		handler := s.observabilityHandler()
		req := httptest.NewRequestWithContext(t.Context(), "GET", "/debug/pprof/", nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		if enabled {
			assert.Equal(t, 200, response.Code)
		} else {
			assert.Equal(t, 404, response.Code)
		}
		response = httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
		assert.Equal(t, 200, response.Code)
		assert.Contains(t, response.Body.String(), "historyserver_cache_entries 0")
		assert.Contains(t, response.Body.String(), "historyserver_in_flight_loads 0")
	}
}
