package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/internal/postgres"
	"github.com/Tanmoy095/FleetToll-Engine/internal/tenantauth"
	"github.com/Tanmoy095/FleetToll-Engine/types"
)

const maxAggregateBodyBytes = 1 << 20

func main() {
	listenAddr := flag.String("listenaddr", ":3000", "the listen address of the HTTP server")
	grpcListenAddr := flag.String("grpc-listenaddr", "127.0.0.1:3001", "the listen address of the internal gRPC server")
	flag.Parse()
	tenantKeys, err := tenantauth.FromEnv()
	if err != nil {
		log.Fatalf("load tenant credentials: %v", err)
	}
	serviceToken, err := tenantauth.ServiceTokenFromEnv()
	if err != nil {
		log.Fatal(err)
	}

	var store storer = NewMemoryStore()
	if databaseURL := os.Getenv("DATABASE_URL"); databaseURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		pool, err := postgres.Open(ctx, databaseURL)
		cancel()
		if err != nil {
			log.Fatalf("open PostgreSQL: %v", err)
		}
		defer pool.Close()
		validateCtx, validateCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := postgres.ValidateTenantIDs(validateCtx, pool, tenantKeys.TenantIDs()); err != nil {
			validateCancel()
			log.Fatalf("validate tenant configuration: %v", err)
		}
		validateCancel()
		store = NewPostgresStore(pool)
	} else {
		log.Print("DATABASE_URL is unset; using volatile in-memory aggregation")
	}
	svc := NewLoggingMiddleware(NewInvoiceAggregator(store))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runTransports(ctx, *listenAddr, *grpcListenAddr, svc, tenantKeys, serviceToken); err != nil {
		log.Fatalf("aggregator server failed: %v", err)
	}
}

func runTransports(ctx context.Context, httpAddr, grpcAddr string, svc Aggregator, tenantKeys tenantauth.Authenticator, serviceToken string) error {
	httpListener, err := net.Listen("tcp", httpAddr)
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	defer httpListener.Close()
	grpcListener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	defer grpcListener.Close()
	httpServer := &http.Server{Handler: newHTTPHandler(svc, tenantKeys, serviceToken), ReadHeaderTimeout: 5 * time.Second}
	grpcServer := newGRPCServer(svc, serviceToken)
	httpErrors := make(chan error, 1)
	grpcErrors := make(chan error, 1)
	go func() { httpErrors <- httpServer.Serve(httpListener) }()
	go func() { grpcErrors <- grpcServer.Serve(grpcListener) }()
	fmt.Printf("aggregator HTTP listening on %s; gRPC listening on %s\n", httpAddr, grpcAddr)

	select {
	case err := <-httpErrors:
		grpcServer.Stop()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("HTTP server: %w", err)
	case err := <-grpcErrors:
		_ = httpServer.Close()
		if err != nil {
			return fmt.Errorf("gRPC server: %w", err)
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownErr := httpServer.Shutdown(shutdownCtx)
		grpcStopped := make(chan struct{})
		go func() { grpcServer.GracefulStop(); close(grpcStopped) }()
		select {
		case <-grpcStopped:
		case <-shutdownCtx.Done():
			grpcServer.Stop()
		}
		if shutdownErr != nil {
			return fmt.Errorf("shut down HTTP server: %w", shutdownErr)
		}
		return nil
	}
}

func newHTTPHandler(svc Aggregator, tenantKeys tenantauth.Authenticator, serviceToken string) http.Handler {
	mux := http.NewServeMux()
	aggregate := tenantauth.ServiceTokenHTTPMiddleware(serviceToken, handleAggregate(svc))
	mux.Handle("/aggregate", aggregate)
	mux.Handle("/invoice", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleGetInvoice(svc))))
	mux.Handle("/invoice/events", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleGetInvoiceEvents(svc))))
	mux.Handle("/trips", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleGetTrips(svc))))
	mux.Handle("/vehicles", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleFleetVehicles(svc))))
	mux.Handle("/toll-zones", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleTollZones(svc))))
	mux.Handle("/toll-tariffs", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleTollTariffs(svc))))
	mux.Handle("/toll-assessments", tenantKeys.HTTPMiddleware(http.HandlerFunc(handleTollAssessments(svc))))
	mux.Handle("/api/telemetry", telemetryProxy())
	mux.Handle("/assets/", dashboardAssets())
	mux.HandleFunc("/", serveDashboard)
	return mux
}

func handleGetTrips(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeMethodNotAllowed(w, http.MethodGet)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["obu"]) != 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "exactly one valid OBU ID is required"})
			return
		}
		obuID, err := strconv.Atoi(query["obu"][0])
		if err != nil || obuID <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "OBU ID must be a positive integer"})
			return
		}
		limit := 10
		if values, ok := query["limit"]; ok {
			if len(values) != 1 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be specified once"})
				return
			}
			limit, err = strconv.Atoi(values[0])
			if err != nil || limit < 1 || limit > 100 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be between 1 and 100"})
				return
			}
		}
		principal, ok := tenantauth.PrincipalFromContext(r.Context())
		if !ok || principal.Role != tenantauth.RoleTenant {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant credential required"})
			return
		}
		if !principal.AllowsOBU(obuID) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "OBU ID is outside credential scope"})
			return
		}
		reader, ok := svc.(interface {
			RecentTrips(int64, int, int) ([]types.Trip, error)
		})
		if !ok {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "trip history is unavailable"})
			return
		}
		trips, err := reader.RecentTrips(principal.TenantID, obuID, limit)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not retrieve trips"})
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, trips)
	}
}

type fleetVehicleService interface {
	CreateVehicle(types.FleetVehicle) error
	ListVehicles(int64, int) ([]types.FleetVehicle, error)
	DeleteVehicle(int64, int) error
}

func handleFleetVehicles(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, ok := tenantauth.PrincipalFromContext(r.Context())
		if !ok || principal.Role != tenantauth.RoleTenant {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant credential required"})
			return
		}
		fleet, ok := svc.(fleetVehicleService)
		if !ok {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "fleet registry unavailable"})
			return
		}
		switch r.Method {
		case http.MethodGet:
			limit := 100
			if raw := r.URL.Query().Get("limit"); raw != "" {
				value, err := strconv.Atoi(raw)
				if err != nil || value < 1 || value > 200 {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be between 1 and 200"})
					return
				}
				limit = value
			}
			vehicles, err := fleet.ListVehicles(principal.TenantID, limit)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not retrieve fleet"})
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			writeJSON(w, http.StatusOK, vehicles)
		case http.MethodPost:
			if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
				writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()
			var input struct {
				OBUID       int    `json:"obuID"`
				DisplayName string `json:"displayName"`
				VehicleType string `json:"vehicleType"`
			}
			if err := decoder.Decode(&input); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid fleet vehicle body"})
				return
			}
			var trailing any
			if decoder.Decode(&trailing) != io.EOF {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must contain one JSON object"})
				return
			}
			input.DisplayName, input.VehicleType = strings.TrimSpace(input.DisplayName), strings.TrimSpace(input.VehicleType)
			if input.OBUID <= 0 || input.DisplayName == "" || len(input.DisplayName) > 120 || input.VehicleType == "" || len(input.VehicleType) > 60 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "OBU ID, display name, and vehicle type are required"})
				return
			}
			err := fleet.CreateVehicle(types.FleetVehicle{TenantID: principal.TenantID, OBUID: input.OBUID, DisplayName: input.DisplayName, VehicleType: input.VehicleType})
			if errors.Is(err, ErrVehicleExists) {
				writeJSON(w, http.StatusConflict, map[string]string{"error": "OBU ID is already registered"})
				return
			}
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not register vehicle"})
				return
			}
			writeJSON(w, http.StatusCreated, map[string]string{"status": "registered"})
		case http.MethodDelete:
			values, ok := r.URL.Query()["obu"]
			if !ok || len(values) != 1 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "exactly one OBU ID is required"})
				return
			}
			obuID, err := strconv.Atoi(values[0])
			if err != nil || obuID <= 0 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "OBU ID must be a positive integer"})
				return
			}
			if err := fleet.DeleteVehicle(principal.TenantID, obuID); errors.Is(err, ErrVehicleNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "fleet vehicle not found"})
				return
			} else if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not remove vehicle"})
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			writeMethodNotAllowed(w, "GET, POST, DELETE")
		}
	}
}

type tollZoneService interface {
	CreateTollZone(int64, types.TollZoneCreate) (int64, error)
	ListTollZones(int64) ([]types.TollZone, error)
	ScheduleTollTariff(int64, types.TollTariffCreate) error
	RecentTollAssessments(int64, int, int) ([]types.TollAssessment, error)
}

func tollServiceFrom(w http.ResponseWriter, r *http.Request, svc Aggregator) (tenantauth.Principal, tollZoneService, bool) {
	principal, ok := tenantauth.PrincipalFromContext(r.Context())
	if !ok || principal.Role != tenantauth.RoleTenant {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant credential required"})
		return tenantauth.Principal{}, nil, false
	}
	service, ok := svc.(tollZoneService)
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "PostGIS toll service requires PostgreSQL mode"})
		return tenantauth.Principal{}, nil, false
	}
	return principal, service, true
}

func handleTollZones(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, service, ok := tollServiceFrom(w, r, svc)
		if !ok {
			return
		}
		switch r.Method {
		case http.MethodGet:
			zones, err := service.ListTollZones(principal.TenantID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not retrieve toll zones"})
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			writeJSON(w, http.StatusOK, zones)
		case http.MethodPost:
			if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
				writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, 128<<10)
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()
			var input types.TollZoneCreate
			if err := decoder.Decode(&input); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid toll-zone body"})
				return
			}
			var trailing any
			if decoder.Decode(&trailing) != io.EOF {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must contain one JSON object"})
				return
			}
			zoneID, err := service.CreateTollZone(principal.TenantID, input)
			switch {
			case errors.Is(err, ErrInvalidTollGeometry):
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "geometry must be a valid Polygon or MultiPolygon in GeoJSON"})
			case errors.Is(err, ErrTollZoneExists):
				writeJSON(w, http.StatusConflict, map[string]string{"error": "zone name already exists"})
			case errors.Is(err, ErrSpatialUnavailable):
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "PostGIS toll service requires PostgreSQL mode"})
			case errors.Is(err, ErrInvalidTollZone):
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid toll zone name or tariff"})
			case err != nil:
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not create toll zone"})
			default:
				writeJSON(w, http.StatusCreated, map[string]int64{"zoneID": zoneID})
			}
		default:
			writeMethodNotAllowed(w, "GET, POST")
		}
	}
}

func handleTollTariffs(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeMethodNotAllowed(w, http.MethodPost)
			return
		}
		principal, service, ok := tollServiceFrom(w, r, svc)
		if !ok {
			return
		}
		if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
			writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		var input types.TollTariffCreate
		if err := decoder.Decode(&input); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid toll-tariff body"})
			return
		}
		var trailing any
		if decoder.Decode(&trailing) != io.EOF {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body must contain one JSON object"})
			return
		}
		err := service.ScheduleTollTariff(principal.TenantID, input)
		switch {
		case errors.Is(err, ErrTollTariffOverlap):
			writeJSON(w, http.StatusConflict, map[string]string{"error": "tariff period overlaps an existing tariff"})
		case errors.Is(err, ErrTollZoneNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "toll zone not found"})
		case errors.Is(err, ErrSpatialUnavailable):
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "PostGIS toll service requires PostgreSQL mode"})
		case errors.Is(err, ErrInvalidTollTariff):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid toll tariff"})
		case err != nil:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not schedule tariff"})
		default:
			writeJSON(w, http.StatusCreated, map[string]string{"status": "scheduled"})
		}
	}
}

func handleTollAssessments(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeMethodNotAllowed(w, http.MethodGet)
			return
		}
		principal, service, ok := tollServiceFrom(w, r, svc)
		if !ok {
			return
		}
		values, ok := r.URL.Query()["obu"]
		if !ok || len(values) != 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "exactly one OBU ID is required"})
			return
		}
		obuID, err := strconv.Atoi(values[0])
		if err != nil || obuID <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "OBU ID must be a positive integer"})
			return
		}
		if !principal.AllowsOBU(obuID) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "OBU ID is outside credential scope"})
			return
		}
		limit := 25
		if raw := r.URL.Query().Get("limit"); raw != "" {
			limit, err = strconv.Atoi(raw)
			if err != nil || limit < 1 || limit > 100 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be between 1 and 100"})
				return
			}
		}
		items, err := service.RecentTollAssessments(principal.TenantID, obuID, limit)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not retrieve toll assessments"})
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, items)
	}
}

func handleGetInvoiceEvents(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeMethodNotAllowed(w, http.MethodGet)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query string"})
			return
		}
		obuValues := query["obu"]
		if len(obuValues) != 1 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "exactly one OBU ID is required"})
			return
		}
		obuID, err := strconv.Atoi(obuValues[0])
		if err != nil || obuID <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "OBU ID must be a positive integer"})
			return
		}
		limit := 50
		if values, ok := query["limit"]; ok {
			if len(values) != 1 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be specified once"})
				return
			}
			limit, err = strconv.Atoi(values[0])
			if err != nil || limit < 1 || limit > 100 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be between 1 and 100"})
				return
			}
		}
		principal, ok := tenantauth.PrincipalFromContext(r.Context())
		if !ok || principal.Role != tenantauth.RoleTenant {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant credential required"})
			return
		}
		if !principal.AllowsOBU(obuID) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "OBU ID is outside credential scope"})
			return
		}
		reader, ok := svc.(interface {
			RecentEvents(int64, int, int) ([]types.Distance, error)
		})
		if !ok {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "event history is unavailable"})
			return
		}
		events, err := reader.RecentEvents(principal.TenantID, obuID, limit)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not retrieve event history"})
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, events)
	}
}

func handleGetInvoice(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeMethodNotAllowed(w, http.MethodGet)
			return
		}

		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query string"})
			return
		}
		values, ok := query["obu"]
		if !ok || len(values) != 1 || values[0] == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "exactly one OBU ID is required"})
			return
		}
		obuID, err := strconv.Atoi(values[0])
		if err != nil || obuID <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "OBU ID must be a positive integer"})
			return
		}

		principal, ok := tenantauth.PrincipalFromContext(r.Context())
		if !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		if principal.Role != tenantauth.RoleTenant {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant credential required"})
			return
		}
		if !principal.AllowsOBU(obuID) {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "OBU ID is outside credential scope"})
			return
		}
		invoice, err := svc.Calculate_Invoice(principal.TenantID, obuID)
		if err != nil {
			if errors.Is(err, ErrInvoiceNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "invoice not found"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not retrieve invoice"})
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, invoice)
	}
}

func handleAggregate(svc Aggregator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeMethodNotAllowed(w, http.MethodPost)
			return
		}
		mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || !strings.EqualFold(mediaType, "application/json") {
			writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "Content-Type must be application/json"})
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, maxAggregateBodyBytes)
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		var distance types.Distance
		if err := decoder.Decode(&distance); err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON request body"})
			return
		}
		var trailing any
		if err := decoder.Decode(&trailing); err != io.EOF {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request body must contain one JSON object"})
			return
		}
		if distance.TenantID <= 0 || !validEventID(distance.EventID) || distance.OBUID <= 0 || math.IsNaN(distance.Value) || math.IsInf(distance.Value, 0) || distance.Value < 0 || distance.Unix <= 0 || math.IsNaN(distance.Latitude) || math.IsInf(distance.Latitude, 0) || distance.Latitude < -90 || distance.Latitude > 90 || math.IsNaN(distance.Longitude) || math.IsInf(distance.Longitude, 0) || distance.Longitude < -180 || distance.Longitude > 180 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "distance must include an event ID, positive OBU ID, non-negative finite value, and positive timestamp"})
			return
		}
		if err := svc.AggregateDistance(distance); err != nil {
			if errors.Is(err, ErrEventIDConflict) {
				writeJSON(w, http.StatusConflict, map[string]string{"error": "event ID conflicts with an existing distance"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not aggregate distance"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "aggregated"})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) error {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(v)
}

func writeMethodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
}
