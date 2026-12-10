//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	fleettollv1 "github.com/Tanmoy095/FleetToll-Engine/api/fleettoll/v1"
	"github.com/Tanmoy095/FleetToll-Engine/internal/postgres"
	"github.com/Tanmoy095/FleetToll-Engine/internal/tenantauth"
	"github.com/Tanmoy095/FleetToll-Engine/types"
)

func TestPostgresStoreDeduplicatesReplayedDistance(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	store := NewPostgresStore(pool)
	obuID := int(time.Now().UnixNano() % 1_000_000_000)
	event := types.Distance{TenantID: types.LegacyTenantID, EventID: fmt.Sprintf("pg-test:%d", time.Now().UnixNano()), OBUID: obuID, Value: 4.25, Unix: time.Now().UnixNano()}
	const duplicateDeliveries = 32
	var wg sync.WaitGroup
	errCh := make(chan error, duplicateDeliveries)
	for i := 0; i < duplicateDeliveries; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errCh <- store.Insert(event) }()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Error(err)
		}
	}
	conflict := event
	conflict.Value++
	if err := store.Insert(conflict); err != ErrEventIDConflict {
		t.Fatalf("conflicting reuse error = %v, want %v", err, ErrEventIDConflict)
	}
	if err := store.Insert(event); err != nil {
		t.Fatal(err)
	}
	got, err := store.Get(event.TenantID, event.OBUID)
	if err != nil {
		t.Fatal(err)
	}
	if got != event.Value {
		t.Fatalf("sum = %v, want %v after replay", got, event.Value)
	}
}

func TestPostgresStoreReturnsRecentEventsScopedAndOrdered(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `INSERT INTO tenants(tenant_id,tenant_name) VALUES (2,'recent-events-test') ON CONFLICT (tenant_id) DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	store := NewPostgresStore(pool)
	obuID := int(time.Now().UnixNano() % 1_000_000_000)
	baseID := fmt.Sprintf("recent-events:%d", time.Now().UnixNano())
	events := []types.Distance{
		{TenantID: 1, EventID: baseID + ":old", OBUID: obuID, Value: 1, Unix: 100},
		{TenantID: 1, EventID: baseID + ":middle", OBUID: obuID, Value: 3, Unix: 200},
		{TenantID: 1, EventID: baseID + ":new", OBUID: obuID, Value: 2, Unix: 300},
		{TenantID: 2, EventID: baseID + ":other-tenant", OBUID: obuID, Value: 99, Unix: 400},
	}
	for _, event := range events {
		if err := store.Insert(event); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.Recent(1, obuID, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].EventID != events[2].EventID || got[1].EventID != events[1].EventID {
		t.Fatalf("recent events = %+v, want newest tenant-1 events in descending event time", got)
	}
}

func TestPostgresStoreReturnsRecentTripsScopedAndOrdered(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `INSERT INTO tenants(tenant_id,tenant_name) VALUES (2,'recent-trips-test') ON CONFLICT (tenant_id) DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	obuID := int(time.Now().UnixNano() % 1_000_000_000)
	started := time.Now().UTC()
	var latestID int64
	if err := pool.QueryRow(ctx, `INSERT INTO trips(tenant_id,obu_id,started_at,last_event_at,status,total_distance_km,event_count) VALUES (1,$1,$2,$2,'active',0,1) RETURNING trip_id`, obuID, started.Add(time.Minute)).Scan(&latestID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO trips(tenant_id,obu_id,started_at,last_event_at,ended_at,status,total_distance_km,event_count) VALUES (1,$1,$2,$2,$2,'completed',12,5),(2,$1,$3,$3,NULL,'active',99,10)`, obuID, started, started.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	got, err := NewPostgresStore(pool).RecentTrips(1, obuID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].TripID != latestID || got[0].TenantID != 1 || got[0].Status != "active" {
		t.Fatalf("recent trips = %+v, want tenant 1 latest active trip %d", got, latestID)
	}
}

func TestPostgresStoreTreatsEventIDAsData(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	nonce := time.Now().UnixNano()
	event := types.Distance{TenantID: types.LegacyTenantID, EventID: fmt.Sprintf("event'); DROP TABLE aggregated_distance_events; --:%d", nonce), OBUID: int(nonce % 1_000_000_000), Value: 1, Unix: nonce}
	if err := NewPostgresStore(pool).Insert(event); err != nil {
		t.Fatalf("parameterized insert rejected event ID: %v", err)
	}
	if _, err := pool.Exec(ctx, `SELECT 1 FROM aggregated_distance_events LIMIT 1`); err != nil {
		t.Fatalf("table missing after injection-shaped input: %v", err)
	}
}

func TestPostgresAggregatorGRPCRoundTrip(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	_, server, conn := startGRPCTestServer(t, NewInvoiceAggregator(NewPostgresStore(pool)))
	defer server.Stop()
	defer conn.Close()
	rpc := fleettollv1.NewAggregatorServiceClient(conn)
	obuID := time.Now().UnixNano() % 1_000_000_000
	ctx = tenantauth.WithServiceToken(ctx, testServiceToken)
	request := &fleettollv1.AggregateDistanceRequest{TenantId: types.LegacyTenantID, EventId: fmt.Sprintf("grpc-pg:%d", time.Now().UnixNano()), ObuId: obuID, DistanceKm: 3.75, EventUnixNano: time.Now().UnixNano()}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := rpc.AggregateDistance(ctx, request); err != nil {
			t.Fatalf("AggregateDistance() error = %v", err)
		}
	}
	invoice, err := rpc.GetInvoice(ctx, &fleettollv1.GetInvoiceRequest{TenantId: types.LegacyTenantID, ObuId: obuID})
	if err != nil {
		t.Fatalf("GetInvoice() error = %v", err)
	}
	if invoice.GetTotalDistanceKm() != 3.75 {
		t.Fatalf("invoice distance = %v, want 3.75 after replay", invoice.GetTotalDistanceKm())
	}
}

func TestPostgresStoreIsolatesSameOBUAndEventAcrossTenants(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	tenantID := time.Now().UnixNano()
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (tenant_id, tenant_name) VALUES ($1, $2)`, tenantID, fmt.Sprintf("integration-%d", tenantID)); err != nil {
		t.Fatal(err)
	}
	store := NewPostgresStore(pool)
	obuID := int(tenantID % 1_000_000_000)
	eventID := fmt.Sprintf("shared-event:%d", tenantID)
	first := types.Distance{TenantID: types.LegacyTenantID, EventID: eventID, OBUID: obuID, Value: 2, Unix: tenantID}
	second := types.Distance{TenantID: tenantID, EventID: eventID, OBUID: obuID, Value: 8, Unix: tenantID}
	if err := store.Insert(first); err != nil {
		t.Fatal(err)
	}
	if err := store.Insert(second); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tenant int64
		want   float64
	}{{first.TenantID, 2}, {second.TenantID, 8}} {
		got, err := store.Get(tc.tenant, obuID)
		if err != nil || got != tc.want {
			t.Fatalf("tenant %d total = %v, err %v; want %v", tc.tenant, got, err, tc.want)
		}
	}
}

func TestPostgresConfiguredTenantValidation(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := postgres.ValidateTenantIDs(ctx, pool, []int64{types.LegacyTenantID}); err != nil {
		t.Fatalf("validate seeded tenant: %v", err)
	}
	if err := postgres.ValidateTenantIDs(ctx, pool, []int64{time.Now().UnixNano()}); err == nil {
		t.Fatal("expected unprovisioned tenant to fail validation")
	}
}

func TestPostgresFleetVehicleCRUDIsTenantScoped(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	tenantID := time.Now().UnixNano()
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (tenant_id, tenant_name) VALUES ($1,$2)`, tenantID, fmt.Sprintf("fleet-%d", tenantID)); err != nil {
		t.Fatal(err)
	}
	store := NewPostgresStore(pool)
	obuID := int(tenantID % 1_000_000_000)
	vehicle := types.FleetVehicle{TenantID: tenantID, OBUID: obuID, DisplayName: "Interview demo truck", VehicleType: "Heavy truck"}
	if err := store.CreateVehicle(vehicle); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateVehicle(vehicle); !errors.Is(err, ErrVehicleExists) {
		t.Fatalf("duplicate create error = %v, want ErrVehicleExists", err)
	}
	got, err := store.ListVehicles(tenantID, 10)
	if err != nil || len(got) != 1 || got[0].DisplayName != vehicle.DisplayName {
		t.Fatalf("tenant fleet = %+v, err=%v", got, err)
	}
	other, err := store.ListVehicles(types.LegacyTenantID, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range other {
		if row.OBUID == obuID {
			t.Fatalf("vehicle leaked across tenants: %+v", row)
		}
	}
	if err := store.DeleteVehicle(tenantID, obuID); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteVehicle(tenantID, obuID); !errors.Is(err, ErrVehicleNotFound) {
		t.Fatalf("missing delete error = %v, want ErrVehicleNotFound", err)
	}
}

func TestPostgresTollAssessmentUsesCoveredGeometryAndEventTimeTariff(t *testing.T) {
	dsn := os.Getenv("DATABASE_TEST_URL")
	if dsn == "" {
		t.Skip("set DATABASE_TEST_URL to run against PostgreSQL with PostGIS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	tenantID := time.Now().UnixNano()
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (tenant_id,tenant_name) VALUES ($1,$2)`, tenantID, fmt.Sprintf("toll-%d", tenantID)); err != nil {
		t.Fatal(err)
	}
	secondTenant := tenantID + 1
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (tenant_id,tenant_name) VALUES ($1,$2)`, secondTenant, fmt.Sprintf("toll-%d", secondTenant)); err != nil {
		t.Fatal(err)
	}
	store := NewPostgresStore(pool)
	svc := NewInvoiceAggregator(store).(*InvoiceAggregator)
	geometry := json.RawMessage(`{"type":"Polygon","coordinates":[[[90.4,23.77],[90.42,23.77],[90.42,23.79],[90.4,23.79],[90.4,23.77]]]}`)
	start := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	zoneID, err := svc.CreateTollZone(tenantID, types.TollZoneCreate{Name: "Dhaka demo zone", Geometry: geometry, VehicleType: "*", AmountMinor: 500, Currency: "BDT", EffectiveFrom: start})
	if err != nil {
		t.Fatalf("create toll zone: %v", err)
	}
	if _, err := svc.CreateTollZone(tenantID, types.TollZoneCreate{Name: "bad zone", Geometry: json.RawMessage(`{"type":"Polygon","coordinates":[[[0,0],[1,1],[1,0],[0,1],[0,0]]]}`), AmountMinor: 10, Currency: "BDT", EffectiveFrom: start}); !errors.Is(err, ErrInvalidTollGeometry) {
		t.Fatalf("invalid polygon error = %v", err)
	}
	if err := store.CreateVehicle(types.FleetVehicle{TenantID: tenantID, OBUID: 777, DisplayName: "Toll truck", VehicleType: "truck"}); err != nil {
		t.Fatal(err)
	}
	future := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	if err := svc.ScheduleTollTariff(tenantID, types.TollTariffCreate{ZoneID: zoneID, VehicleType: "truck", AmountMinor: 750, Currency: "BDT", EffectiveFrom: future}); err != nil {
		t.Fatalf("schedule truck tariff: %v", err)
	}
	if err := svc.ScheduleTollTariff(tenantID, types.TollTariffCreate{ZoneID: zoneID, VehicleType: "truck", AmountMinor: 900, Currency: "BDT", EffectiveFrom: future.Add(-time.Minute)}); !errors.Is(err, ErrTollTariffOverlap) {
		t.Fatalf("overlapping tariff error = %v", err)
	}
	baseEventTime := start.Add(time.Minute).UnixNano()
	inside := types.Distance{TenantID: tenantID, EventID: fmt.Sprintf("toll-inside:%d", tenantID), OBUID: 777, Value: 1, Unix: baseEventTime, Latitude: 23.78, Longitude: 90.4}
	if err := svc.AggregateDistance(inside); err != nil {
		t.Fatalf("assess boundary point: %v", err)
	}
	if err := svc.AggregateDistance(inside); err != nil {
		t.Fatalf("idempotent toll replay: %v", err)
	}
	stayInside := inside
	stayInside.EventID = fmt.Sprintf("toll-stay:%d", tenantID)
	stayInside.Longitude = 90.41
	stayInside.Unix = inside.Unix
	if err := svc.AggregateDistance(stayInside); err != nil {
		t.Fatalf("process point while remaining inside: %v", err)
	}
	outside := inside
	outside.EventID = fmt.Sprintf("toll-outside:%d", tenantID)
	outside.Longitude = 90.43
	outside.Unix += 2
	if err := svc.AggregateDistance(outside); err != nil {
		t.Fatalf("process outside point: %v", err)
	}
	futureEvent := inside
	futureEvent.EventID = fmt.Sprintf("toll-future:%d", tenantID)
	futureEvent.Unix = future.Add(time.Hour).UnixNano()
	futureEvent.Longitude = 90.41
	if err := svc.AggregateDistance(futureEvent); err != nil {
		t.Fatalf("assess future tariff: %v", err)
	}
	exitEvent := futureEvent
	exitEvent.EventID = fmt.Sprintf("toll-exit:%d", tenantID)
	exitEvent.Unix = futureEvent.Unix + 1
	exitEvent.Longitude = 90.43
	if err := svc.AggregateDistance(exitEvent); err != nil {
		t.Fatalf("process toll-zone exit: %v", err)
	}
	crossingEvent := exitEvent
	crossingEvent.EventID = fmt.Sprintf("toll-crossing:%d", tenantID)
	crossingEvent.Unix = exitEvent.Unix + 1
	crossingEvent.Longitude = 90.39
	if err := svc.AggregateDistance(crossingEvent); err != nil {
		t.Fatalf("assess segment crossing: %v", err)
	}
	if err := svc.AggregateDistance(crossingEvent); err != nil {
		t.Fatalf("replay crossing event: %v", err)
	}
	lateEvent := inside
	lateEvent.EventID = fmt.Sprintf("toll-late:%d", tenantID)
	lateEvent.Unix = inside.Unix + 1
	if err := svc.AggregateDistance(lateEvent); !errors.Is(err, ErrTollEventOutOfOrder) {
		t.Fatalf("late toll event error = %v", err)
	}
	events, err := svc.RecentEvents(tenantID, 777, 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.EventID == lateEvent.EventID {
			t.Fatalf("late event committed despite rejection: %+v", event)
		}
	}
	items, err := svc.RecentTollAssessments(tenantID, 777, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 {
		t.Fatalf("assessments=%+v, want boundary, re-entry, and segment crossing only", items)
	}
	amounts := map[string]int64{}
	for _, item := range items {
		amounts[item.EventID] = item.AmountMinor
	}
	if amounts[inside.EventID] != 500 || amounts[futureEvent.EventID] != 750 || amounts[crossingEvent.EventID] != 750 {
		t.Fatalf("assessed amounts = %+v", amounts)
	}
	other, err := svc.RecentTollAssessments(secondTenant, 777, 10)
	if err != nil || len(other) != 0 {
		t.Fatalf("other-tenant assessments=%+v err=%v", other, err)
	}
	zones, err := svc.ListTollZones(tenantID)
	if err != nil || len(zones) != 1 || zones[0].ZoneID != zoneID || string(zones[0].Geometry) == "" {
		t.Fatalf("zones=%+v err=%v", zones, err)
	}
	conflict := inside
	conflict.Latitude = 23.785
	if err := svc.AggregateDistance(conflict); !errors.Is(err, ErrEventIDConflict) {
		t.Fatalf("changed event location error = %v", err)
	}
}
