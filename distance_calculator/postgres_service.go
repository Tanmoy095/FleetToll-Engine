package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type EventCalculator interface {
	CalculateEvent(context.Context, string, types.OBUData) (float64, error)
}

type EventTimeCalculator interface {
	CalculateEventAt(context.Context, string, types.OBUData, int64) (float64, error)
}

var ErrTelemetryEventConflict = errors.New("telemetry event identity conflicts with existing tenant or OBU data")
var ErrOutOfOrderTelemetry = errors.New("telemetry event is older than the latest accepted vehicle point")

const defaultTripIdleTimeout = 30 * time.Minute

type PostgresCalculator struct {
	pool        *pgxpool.Pool
	idleTimeout time.Duration
}

func NewPostgresCalculator(pool *pgxpool.Pool) *PostgresCalculator {
	return &PostgresCalculator{pool: pool, idleTimeout: defaultTripIdleTimeout}
}

func (s *PostgresCalculator) CalculateDistance(types.OBUData) (float64, error) {
	return 0, fmt.Errorf("PostgreSQL distance calculation requires a Kafka event identity")
}

// CalculateEvent commits event identity, distance and the next vehicle baseline atomically.
func (s *PostgresCalculator) CalculateEvent(ctx context.Context, eventID string, data types.OBUData) (float64, error) {
	return s.CalculateEventAt(ctx, eventID, data, time.Now().UnixNano())
}

func (s *PostgresCalculator) CalculateEventAt(ctx context.Context, eventID string, data types.OBUData, eventUnix int64) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if eventID == "" {
		return 0, fmt.Errorf("event identity is required")
	}
	if eventUnix <= 0 {
		return 0, fmt.Errorf("event timestamp must be positive")
	}
	if err := validateOBUData(data); err != nil {
		return 0, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin telemetry transaction: %w", err)
	}
	defer tx.Rollback(context.Background())
	lockKey := fmt.Sprintf("%d:%d", data.TenantID, data.OBUID)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
		return 0, fmt.Errorf("lock vehicle state: %w", err)
	}
	var priorDistance float64
	var priorOBUID int64
	err = tx.QueryRow(ctx, `SELECT distance_km, obu_id FROM processed_telemetry WHERE tenant_id=$1 AND event_id=$2`, data.TenantID, eventID).Scan(&priorDistance, &priorOBUID)
	if err == nil {
		if priorOBUID != int64(data.OBUID) {
			return 0, ErrTelemetryEventConflict
		}
		if err := tx.Commit(ctx); err != nil {
			return 0, fmt.Errorf("commit replay lookup: %w", err)
		}
		return priorDistance, nil
	}
	if err != pgx.ErrNoRows {
		return 0, fmt.Errorf("lookup processed event: %w", err)
	}
	var previous coordinate
	var previousEventUnix, activeTripID int64
	err = tx.QueryRow(ctx, `SELECT latitude, longitude, last_event_unix, active_trip_id FROM trip_state WHERE tenant_id=$1 AND obu_id=$2 FOR UPDATE`, data.TenantID, data.OBUID).Scan(&previous.latitude, &previous.longitude, &previousEventUnix, &activeTripID)
	distance := 0.0
	eventAt := time.Unix(0, eventUnix).UTC()
	if err == pgx.ErrNoRows {
		activeTripID, err = s.createTrip(ctx, tx, data.TenantID, data.OBUID, eventAt)
		if err != nil {
			return 0, err
		}
		_, err = tx.Exec(ctx, `INSERT INTO trip_state (tenant_id, obu_id, latitude, longitude, last_event_unix, active_trip_id) VALUES ($1,$2,$3,$4,$5,$6)`, data.TenantID, data.OBUID, data.Latitude, data.Longitude, eventUnix, activeTripID)
	} else if err == nil {
		if previousEventUnix > 1 && eventUnix < previousEventUnix {
			return 0, fmt.Errorf("%w: incoming=%d latest=%d", ErrOutOfOrderTelemetry, eventUnix, previousEventUnix)
		}
		if previousEventUnix > 1 && eventUnix-previousEventUnix > s.idleTimeout.Nanoseconds() {
			completed, err := tx.Exec(ctx, `UPDATE trips SET status='completed', ended_at=last_event_at WHERE tenant_id=$1 AND trip_id=$2 AND status='active'`, data.TenantID, activeTripID)
			if err != nil {
				return 0, fmt.Errorf("complete idle trip: %w", err)
			}
			if completed.RowsAffected() != 1 {
				return 0, fmt.Errorf("active trip %d is missing", activeTripID)
			}
			activeTripID, err = s.createTrip(ctx, tx, data.TenantID, data.OBUID, eventAt)
			if err != nil {
				return 0, err
			}
		} else {
			distance = haversineDistance(previous, coordinate{latitude: data.Latitude, longitude: data.Longitude})
			command, updateErr := tx.Exec(ctx, `UPDATE trips SET last_event_at=GREATEST(last_event_at,$3), total_distance_km=total_distance_km+$4, event_count=event_count+1 WHERE tenant_id=$1 AND trip_id=$2 AND status='active'`, data.TenantID, activeTripID, eventAt, distance)
			if updateErr != nil {
				return 0, fmt.Errorf("update active trip: %w", updateErr)
			}
			if command.RowsAffected() != 1 {
				return 0, fmt.Errorf("active trip %d is missing", activeTripID)
			}
		}
		_, err = tx.Exec(ctx, `UPDATE trip_state SET latitude=$3, longitude=$4, last_event_unix=$5, active_trip_id=$6, updated_at=now() WHERE tenant_id=$1 AND obu_id=$2`, data.TenantID, data.OBUID, data.Latitude, data.Longitude, eventUnix, activeTripID)
	} else {
		return 0, fmt.Errorf("load vehicle baseline: %w", err)
	}
	if err != nil {
		return 0, fmt.Errorf("update vehicle trip state: %w", err)
	}
	if math.IsNaN(distance) || math.IsInf(distance, 0) {
		return 0, fmt.Errorf("computed distance is not finite")
	}
	_, err = tx.Exec(ctx, `INSERT INTO processed_telemetry (tenant_id, event_id, obu_id, distance_km, trip_id) VALUES ($1,$2,$3,$4,$5)`, data.TenantID, eventID, data.OBUID, distance, activeTripID)
	if err != nil {
		return 0, fmt.Errorf("record processed event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit telemetry processing: %w", err)
	}
	return distance, nil
}

func (s *PostgresCalculator) createTrip(ctx context.Context, tx pgx.Tx, tenantID int64, obuID int, startedAt time.Time) (int64, error) {
	var tripID int64
	err := tx.QueryRow(ctx, `INSERT INTO trips (tenant_id, obu_id, started_at, last_event_at, status, event_count) VALUES ($1,$2,$3,$3,'active',1) RETURNING trip_id`, tenantID, obuID, startedAt).Scan(&tripID)
	if err != nil {
		return 0, fmt.Errorf("start vehicle trip: %w", err)
	}
	return tripID, nil
}

func validateOBUData(data types.OBUData) error {
	if data.TenantID <= 0 || data.OBUID <= 0 {
		return fmt.Errorf("tenant and OBU IDs must be positive")
	}
	if math.IsNaN(data.Latitude) || math.IsInf(data.Latitude, 0) || data.Latitude < -90 || data.Latitude > 90 {
		return fmt.Errorf("invalid latitude")
	}
	if math.IsNaN(data.Longitude) || math.IsInf(data.Longitude, 0) || data.Longitude < -180 || data.Longitude > 180 {
		return fmt.Errorf("invalid longitude")
	}
	return nil
}

var _ EventCalculator = (*PostgresCalculator)(nil)
var _ EventTimeCalculator = (*PostgresCalculator)(nil)
