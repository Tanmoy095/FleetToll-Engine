package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/types"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct{ pool *pgxpool.Pool }

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore { return &PostgresStore{pool: pool} }

func (s *PostgresStore) Insert(distance types.Distance) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command, err := s.pool.Exec(ctx, `
		INSERT INTO aggregated_distance_events (tenant_id, event_id, obu_id, distance_km, event_unix)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT (tenant_id, event_id) DO NOTHING`,
		distance.TenantID, distance.EventID, distance.OBUID, distance.Value, distance.Unix)
	if err != nil {
		return fmt.Errorf("insert distance event: %w", err)
	}
	if command.RowsAffected() == 0 {
		var obuID int64
		var value float64
		var eventUnix int64
		if err := s.pool.QueryRow(ctx, `SELECT obu_id, distance_km, event_unix FROM aggregated_distance_events WHERE tenant_id=$1 AND event_id=$2`, distance.TenantID, distance.EventID).Scan(&obuID, &value, &eventUnix); err != nil {
			return fmt.Errorf("read existing event identity: %w", err)
		}
		if obuID != int64(distance.OBUID) || value != distance.Value || eventUnix != distance.Unix {
			return ErrEventIDConflict
		}
	}
	return nil
}

func (s *PostgresStore) Get(tenantID int64, obuID int) (float64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var distance float64
	var count int64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(distance_km), 0), COUNT(*)
		FROM aggregated_distance_events WHERE tenant_id=$1 AND obu_id=$2`, tenantID, obuID).Scan(&distance, &count)
	if err != nil {
		return 0, fmt.Errorf("query invoice distance: %w", err)
	}
	if count == 0 {
		return 0, fmt.Errorf("OBU ID %d: %w", obuID, ErrInvoiceNotFound)
	}
	return distance, nil
}

func (s *PostgresStore) Recent(tenantID int64, obuID, limit int) ([]types.Distance, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("event limit must be between 1 and 100")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, `
		SELECT tenant_id, event_id, distance_km, obu_id, event_unix
		FROM aggregated_distance_events
		WHERE tenant_id=$1 AND obu_id=$2
		ORDER BY event_unix DESC, event_id DESC
		LIMIT $3`, tenantID, obuID, limit)
	if err != nil {
		return nil, fmt.Errorf("query recent invoice events: %w", err)
	}
	defer rows.Close()
	events := make([]types.Distance, 0, limit)
	for rows.Next() {
		var event types.Distance
		if err := rows.Scan(&event.TenantID, &event.EventID, &event.Value, &event.OBUID, &event.Unix); err != nil {
			return nil, fmt.Errorf("scan invoice event: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read invoice events: %w", err)
	}
	return events, nil
}

func (s *PostgresStore) RecentTrips(tenantID int64, obuID, limit int) ([]types.Trip, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("trip limit must be between 1 and 100")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, `
		SELECT trip_id, tenant_id, obu_id, started_at, last_event_at, ended_at, status, total_distance_km, event_count
		FROM trips WHERE tenant_id=$1 AND obu_id=$2
		ORDER BY started_at DESC, trip_id DESC LIMIT $3`, tenantID, obuID, limit)
	if err != nil {
		return nil, fmt.Errorf("query recent trips: %w", err)
	}
	defer rows.Close()
	trips := make([]types.Trip, 0, limit)
	for rows.Next() {
		var trip types.Trip
		if err := rows.Scan(&trip.TripID, &trip.TenantID, &trip.OBUID, &trip.StartedAt, &trip.LastEventAt, &trip.EndedAt, &trip.Status, &trip.TotalDistanceKM, &trip.EventCount); err != nil {
			return nil, fmt.Errorf("scan recent trip: %w", err)
		}
		trips = append(trips, trip)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read recent trips: %w", err)
	}
	return trips, nil
}

func (s *PostgresStore) CreateVehicle(vehicle types.FleetVehicle) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := s.pool.Exec(ctx, `INSERT INTO fleet_vehicles (tenant_id, obu_id, display_name, vehicle_type) VALUES ($1,$2,$3,$4)`, vehicle.TenantID, vehicle.OBUID, vehicle.DisplayName, vehicle.VehicleType)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return ErrVehicleExists
		}
		return fmt.Errorf("create fleet vehicle: %w", err)
	}
	return nil
}

func (s *PostgresStore) ListVehicles(tenantID int64, limit int) ([]types.FleetVehicle, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, obu_id, display_name, vehicle_type, created_at, updated_at FROM fleet_vehicles WHERE tenant_id=$1 ORDER BY obu_id LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, fmt.Errorf("list fleet vehicles: %w", err)
	}
	defer rows.Close()
	vehicles := make([]types.FleetVehicle, 0)
	for rows.Next() {
		var vehicle types.FleetVehicle
		if err := rows.Scan(&vehicle.TenantID, &vehicle.OBUID, &vehicle.DisplayName, &vehicle.VehicleType, &vehicle.CreatedAt, &vehicle.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan fleet vehicle: %w", err)
		}
		vehicles = append(vehicles, vehicle)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read fleet vehicles: %w", err)
	}
	return vehicles, nil
}

func (s *PostgresStore) DeleteVehicle(tenantID int64, obuID int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command, err := s.pool.Exec(ctx, `DELETE FROM fleet_vehicles WHERE tenant_id=$1 AND obu_id=$2`, tenantID, obuID)
	if err != nil {
		return fmt.Errorf("delete fleet vehicle: %w", err)
	}
	if command.RowsAffected() == 0 {
		return ErrVehicleNotFound
	}
	return nil
}
