//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/internal/postgres"
	"github.com/Tanmoy095/FleetToll-Engine/types"
)

func TestPostgresTripLifecycleSplitsIdleGapsAndRejectsLatePoints(t *testing.T) {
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
	service := NewPostgresCalculator(pool)
	service.idleTimeout = time.Minute
	obuID := int(time.Now().UnixNano() % 1_000_000_000)
	base := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	first := types.OBUData{TenantID: 1, OBUID: obuID, Latitude: 0, Longitude: 0}
	second := types.OBUData{TenantID: 1, OBUID: obuID, Latitude: 0, Longitude: 0.001}
	newTrip := types.OBUData{TenantID: 1, OBUID: obuID, Latitude: 1, Longitude: 1}
	firstID := fmt.Sprintf("trip-lifecycle:%d:1", obuID)
	secondID := fmt.Sprintf("trip-lifecycle:%d:2", obuID)
	newTripID := fmt.Sprintf("trip-lifecycle:%d:3", obuID)
	if distance, err := service.CalculateEventAt(ctx, firstID, first, base.UnixNano()); err != nil || distance != 0 {
		t.Fatalf("first trip point = %v, %v; want zero distance", distance, err)
	}
	withinTripTime := base.Add(10 * time.Second)
	withinTripDistance, err := service.CalculateEventAt(ctx, secondID, second, withinTripTime.UnixNano())
	if err != nil || withinTripDistance <= 0 {
		t.Fatalf("within-trip point = %v, %v; want positive distance", withinTripDistance, err)
	}
	gapTime := base.Add(2 * time.Hour)
	if distance, err := service.CalculateEventAt(ctx, newTripID, newTrip, gapTime.UnixNano()); err != nil || distance != 0 {
		t.Fatalf("first point after idle gap = %v, %v; want new-trip baseline distance zero", distance, err)
	}
	if distance, err := service.CalculateEventAt(ctx, secondID, second, withinTripTime.UnixNano()); err != nil || distance != withinTripDistance {
		t.Fatalf("replayed event = %v, %v; want prior distance %v", distance, err, withinTripDistance)
	}
	late := types.OBUData{TenantID: 1, OBUID: obuID, Latitude: 0, Longitude: 0.002}
	if _, err := service.CalculateEventAt(ctx, fmt.Sprintf("trip-lifecycle:%d:late", obuID), late, base.Add(20*time.Second).UnixNano()); !errors.Is(err, ErrOutOfOrderTelemetry) {
		t.Fatalf("late event error = %v, want %v", err, ErrOutOfOrderTelemetry)
	}
	var completed, active int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='completed'), count(*) FILTER (WHERE status='active') FROM trips WHERE tenant_id=1 AND obu_id=$1`, obuID).Scan(&completed, &active); err != nil {
		t.Fatalf("read trip lifecycle rows: %v", err)
	}
	if completed != 1 || active != 1 {
		t.Fatalf("trip status counts completed=%d active=%d, want 1/1", completed, active)
	}
}

func TestPostgresCalculatorReplayKeepsDistanceAndBaseline(t *testing.T) {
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
	service := NewPostgresCalculator(pool)
	obuID := int(time.Now().UnixNano()%1_000_000_000) + 1
	first := types.OBUData{TenantID: types.LegacyTenantID, OBUID: obuID, Latitude: 0, Longitude: 0}
	second := types.OBUData{TenantID: types.LegacyTenantID, OBUID: obuID, Latitude: 0, Longitude: 1}
	third := types.OBUData{TenantID: types.LegacyTenantID, OBUID: obuID, Latitude: 0, Longitude: 2}
	if got, err := service.CalculateEvent(ctx, fmt.Sprintf("pg-trip:%d:1", obuID), first); err != nil || got != 0 {
		t.Fatalf("baseline event distance = %v, err = %v", got, err)
	}
	want := 111.1949266
	got, err := service.CalculateEvent(ctx, fmt.Sprintf("pg-trip:%d:2", obuID), second)
	if err != nil || math.Abs(got-want) > 0.001 {
		t.Fatalf("second event distance = %.8f, err = %v; want %.8f", got, err, want)
	}
	// Simulate a process restart: a new service instance shares only PostgreSQL state.
	restarted := NewPostgresCalculator(pool)
	replay, err := restarted.CalculateEvent(ctx, fmt.Sprintf("pg-trip:%d:2", obuID), second)
	if err != nil || replay != got {
		t.Fatalf("replayed distance = %.8f, err = %v; want original %.8f", replay, err, got)
	}
	next, err := restarted.CalculateEvent(ctx, fmt.Sprintf("pg-trip:%d:3", obuID), third)
	if err != nil || math.Abs(next-want) > 0.001 {
		t.Fatalf("next distance after replay = %.8f, err = %v; want %.8f", next, err, want)
	}
}

func TestPostgresCalculatorIsolatesSameOBUAcrossTenants(t *testing.T) {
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
	if _, err := pool.Exec(ctx, `INSERT INTO tenants (tenant_id, tenant_name) VALUES ($1, $2)`, tenantID, fmt.Sprintf("calc-integration-%d", tenantID)); err != nil {
		t.Fatal(err)
	}
	service := NewPostgresCalculator(pool)
	obuID := int(tenantID % 1_000_000_000)
	firstTenant := types.OBUData{TenantID: types.LegacyTenantID, OBUID: obuID, Latitude: 0, Longitude: 0}
	secondTenant := types.OBUData{TenantID: tenantID, OBUID: obuID, Latitude: 0, Longitude: 10}
	eventID := fmt.Sprintf("shared-event-id:%d", tenantID)
	if got, err := service.CalculateEvent(ctx, eventID, firstTenant); err != nil || got != 0 {
		t.Fatalf("first tenant baseline = %v, err %v", got, err)
	}
	if got, err := service.CalculateEvent(ctx, eventID, secondTenant); err != nil || got != 0 {
		t.Fatalf("second tenant baseline = %v, err %v", got, err)
	}
	next := secondTenant
	next.Longitude = 11
	got, err := service.CalculateEvent(ctx, "second-tenant-next", next)
	if err != nil || math.Abs(got-111.1949266) > 0.001 {
		t.Fatalf("second tenant distance = %v, err %v", got, err)
	}
}
