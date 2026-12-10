package main

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
)

// telemetryProxy forwards the frontend's authenticated browser request to the
// receiver. The receiver remains the trust boundary for device identity,
// tenant assignment, OBU allowlisting and Kafka publication.
func telemetryProxy() http.Handler {
	targetValue := strings.TrimSpace(os.Getenv("DATA_RECEIVER_HTTP_TARGET"))
	if targetValue == "" {
		targetValue = "http://127.0.0.1:30000"
	}
	target, err := url.Parse(targetValue)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "telemetry service is unavailable"})
		})
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	originalDirector := proxy.Director
	proxy.Director = func(r *http.Request) {
		originalDirector(r)
		r.URL.Path = "/telemetry"
		r.URL.RawPath = ""
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "telemetry service is unavailable"})
	}
	return proxy
}
