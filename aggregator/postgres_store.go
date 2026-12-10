package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct{ pool *pgxpool.Pool }

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore { return &PostgresStore{pool: pool} }

func (s *PostgresStore) Insert(distance types.Distance) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin distance and toll transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	vehicleLockKey := fmt.Sprintf("toll-vehicle:%d:%d", distance.TenantID, distance.OBUID)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, vehicleLockKey); err != nil {
		return fmt.Errorf("lock toll vehicle sequence: %w", err)
	}
	command, err := tx.Exec(ctx, `
		INSERT INTO aggregated_distance_events (tenant_id, event_id, obu_id, distance_km, event_unix, latitude, longitude)
		VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (tenant_id, event_id) DO NOTHING`,
		distance.TenantID, distance.EventID, distance.OBUID, distance.Value, distance.Unix, distance.Latitude, distance.Longitude)
	if err != nil {
		return fmt.Errorf("insert distance event: %w", err)
	}
	if command.RowsAffected() == 0 {
		var obuID int64
		var value float64
		var eventUnix int64
		var latitude, longitude *float64
		if err := tx.QueryRow(ctx, `SELECT obu_id, distance_km, event_unix, latitude, longitude FROM aggregated_distance_events WHERE tenant_id=$1 AND event_id=$2`, distance.TenantID, distance.EventID).Scan(&obuID, &value, &eventUnix, &latitude, &longitude); err != nil {
			return fmt.Errorf("read existing event identity: %w", err)
		}
		if obuID != int64(distance.OBUID) || value != distance.Value || eventUnix != distance.Unix || (latitude != nil && *latitude != distance.Latitude) || (longitude != nil && *longitude != distance.Longitude) {
			return ErrEventIDConflict
		}
	}
	created, err := tx.Exec(ctx, `INSERT INTO processed_toll_events (tenant_id,event_id,obu_id,latitude,longitude,event_unix,vehicle_type)
		VALUES ($1,$2,$3,$4,$5,$6,COALESCE((SELECT lower(vehicle_type) FROM fleet_vehicles WHERE tenant_id=$1 AND obu_id=$3),'*'))
		ON CONFLICT (tenant_id,event_id) DO NOTHING`, distance.TenantID, distance.EventID, distance.OBUID, distance.Latitude, distance.Longitude, distance.Unix)
	if err != nil {
		return fmt.Errorf("record toll event: %w", err)
	}
	if created.RowsAffected() == 0 {
		var obuID int64
		var latitude, longitude float64
		var eventUnix int64
		if err := tx.QueryRow(ctx, `SELECT obu_id,latitude,longitude,event_unix FROM processed_toll_events WHERE tenant_id=$1 AND event_id=$2`, distance.TenantID, distance.EventID).Scan(&obuID, &latitude, &longitude, &eventUnix); err != nil {
			return fmt.Errorf("read existing toll event: %w", err)
		}
		if obuID != int64(distance.OBUID) || latitude != distance.Latitude || longitude != distance.Longitude || eventUnix != distance.Unix {
			return ErrTollEventConflict
		}
	} else if err := assessTollEvent(ctx, tx, distance); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit distance and toll transaction: %w", err)
	}
	return nil
}

func assessTollEvent(ctx context.Context, tx pgx.Tx, distance types.Distance) error {
	var newestEventUnix int64
	err := tx.QueryRow(ctx, `SELECT event_unix FROM processed_toll_events
		WHERE tenant_id=$1 AND obu_id=$2 AND event_id<>$3 ORDER BY event_unix DESC LIMIT 1`,
		distance.TenantID, distance.OBUID, distance.EventID).Scan(&newestEventUnix)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read latest toll event time: %w", err)
	}
	if err == nil && newestEventUnix > distance.Unix {
		return ErrTollEventOutOfOrder
	}
	var previousLatitude, previousLongitude float64
	var previousUnix int64
	var hasPrevious bool
	err = tx.QueryRow(ctx, `SELECT latitude,longitude,event_unix FROM processed_toll_events
		WHERE tenant_id=$1 AND obu_id=$2 AND event_id<>$3 ORDER BY processed_sequence DESC LIMIT 1`,
		distance.TenantID, distance.OBUID, distance.EventID).Scan(&previousLatitude, &previousLongitude, &previousUnix)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read previous toll location: %w", err)
	}
	if err == nil {
		if previousUnix > distance.Unix {
			return ErrTollEventOutOfOrder
		}
		hasPrevious = true
	}
	rows, err := tx.Query(ctx, `
		SELECT z.zone_id,z.zone_name,
		       (z.enabled AND ST_Covers(z.geom,ST_SetSRID(ST_MakePoint($4,$5),4326))) AS is_inside,
		       (z.enabled AND $6 AND ST_Intersects(z.geom,ST_MakeLine(ST_SetSRID(ST_MakePoint($2,$3),4326),ST_SetSRID(ST_MakePoint($4,$5),4326)))) AS crosses_zone,
		       t.tariff_id,t.amount_minor,btrim(t.currency)
		FROM toll_zones z
		LEFT JOIN LATERAL (
			SELECT tariff_id,amount_minor,currency,effective_from FROM toll_tariffs
			WHERE tenant_id=z.tenant_id AND zone_id=z.zone_id AND (vehicle_type='*' OR vehicle_type=(
				SELECT vehicle_type FROM processed_toll_events WHERE tenant_id=$1 AND event_id=$7
			))
			  AND effective_from <= to_timestamp($8::double precision / 1000000000.0)
			  AND (effective_to IS NULL OR effective_to > to_timestamp($8::double precision / 1000000000.0))
			ORDER BY (vehicle_type=(SELECT vehicle_type FROM processed_toll_events WHERE tenant_id=$1 AND event_id=$7)) DESC,effective_from DESC,tariff_id DESC LIMIT 1
		) t ON TRUE
		WHERE z.tenant_id=$1
		ORDER BY z.zone_id`, distance.TenantID, previousLongitude, previousLatitude, distance.Longitude, distance.Latitude, hasPrevious, distance.EventID, distance.Unix)
	if err != nil {
		return fmt.Errorf("find current toll zones: %w", err)
	}
	type zoneEvaluation struct {
		zoneID           int64
		name             string
		inside, crosses  bool
		tariffID, amount *int64
		currency         *string
	}
	zones := make([]zoneEvaluation, 0)
	for rows.Next() {
		var zone zoneEvaluation
		if err := rows.Scan(&zone.zoneID, &zone.name, &zone.inside, &zone.crosses, &zone.tariffID, &zone.amount, &zone.currency); err != nil {
			rows.Close()
			return fmt.Errorf("scan toll-zone state: %w", err)
		}
		zones = append(zones, zone)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("read toll tariffs: %w", err)
	}
	rows.Close()
	for _, zone := range zones {
		var wasInside bool
		var lastEvent int64
		err := tx.QueryRow(ctx, `SELECT is_inside,last_event_unix FROM vehicle_toll_zone_state WHERE tenant_id=$1 AND obu_id=$2 AND zone_id=$3 FOR UPDATE`, distance.TenantID, distance.OBUID, zone.zoneID).Scan(&wasInside, &lastEvent)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("read vehicle toll-zone state: %w", err)
		}
		if err == nil && lastEvent > distance.Unix {
			return ErrTollEventOutOfOrder
		}
		entered := !wasInside && (zone.inside || zone.crosses)
		if _, err := tx.Exec(ctx, `INSERT INTO vehicle_toll_zone_state (tenant_id,obu_id,zone_id,is_inside,last_event_unix) VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (tenant_id,obu_id,zone_id) DO UPDATE SET is_inside=EXCLUDED.is_inside,last_event_unix=EXCLUDED.last_event_unix,updated_at=now()`, distance.TenantID, distance.OBUID, zone.zoneID, zone.inside, distance.Unix); err != nil {
			return fmt.Errorf("update vehicle toll-zone state: %w", err)
		}
		if entered && zone.tariffID != nil && zone.amount != nil && zone.currency != nil {
			if _, err := tx.Exec(ctx, `INSERT INTO toll_assessments (tenant_id,event_id,zone_id,tariff_id,amount_minor,currency) VALUES ($1,$2,$3,$4,$5,$6)
				ON CONFLICT (tenant_id,event_id,zone_id) DO NOTHING`, distance.TenantID, distance.EventID, zone.zoneID, *zone.tariffID, *zone.amount, *zone.currency); err != nil {
				return fmt.Errorf("persist toll assessment: %w", err)
			}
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
		SELECT tenant_id, event_id, distance_km, obu_id, event_unix, COALESCE(latitude,0), COALESCE(longitude,0)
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
		if err := rows.Scan(&event.TenantID, &event.EventID, &event.Value, &event.OBUID, &event.Unix, &event.Latitude, &event.Longitude); err != nil {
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

func (s *PostgresStore) CreateTollZone(tenantID int64, input types.TollZoneCreate) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin toll-zone creation: %w", err)
	}
	defer tx.Rollback(ctx)
	var zoneID int64
	err = tx.QueryRow(ctx, `
		WITH parsed AS (
			SELECT ST_Multi(ST_Force2D(ST_SetSRID(ST_GeomFromGeoJSON($3),4326))) AS geom
		)
		INSERT INTO toll_zones (tenant_id,zone_name,geom)
		SELECT $1,$2,geom FROM parsed
		WHERE ST_GeometryType(geom)='ST_MultiPolygon' AND ST_IsValid(geom) AND NOT ST_IsEmpty(geom)
		RETURNING zone_id`, tenantID, input.Name, string(input.Geometry)).Scan(&zoneID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			if pgErr.Code == "23505" {
				return 0, ErrTollZoneExists
			}
			if pgErr.Code == "22023" || pgErr.Code == "XX000" || pgErr.Code == "23514" {
				return 0, ErrInvalidTollGeometry
			}
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrInvalidTollGeometry
		}
		return 0, fmt.Errorf("insert toll-zone geometry: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO toll_tariffs (tenant_id,zone_id,vehicle_type,amount_minor,currency,effective_from) VALUES ($1,$2,$3,$4,$5,$6)`, tenantID, zoneID, input.VehicleType, input.AmountMinor, input.Currency, input.EffectiveFrom); err != nil {
		return 0, fmt.Errorf("create initial toll tariff: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit toll-zone creation: %w", err)
	}
	return zoneID, nil
}

func (s *PostgresStore) ListTollZones(tenantID int64) ([]types.TollZone, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, `
		SELECT z.zone_id,z.tenant_id,z.zone_name,ST_AsGeoJSON(z.geom),z.enabled,
		       COALESCE(t.vehicle_type,'*'),COALESCE(t.amount_minor,0),COALESCE(btrim(t.currency),''),t.effective_from
		FROM toll_zones z
		LEFT JOIN LATERAL (
			SELECT vehicle_type,amount_minor,currency,effective_from FROM toll_tariffs
			WHERE tenant_id=z.tenant_id AND zone_id=z.zone_id AND vehicle_type='*'
			  AND effective_from <= now() AND (effective_to IS NULL OR effective_to > now())
			ORDER BY effective_from DESC,tariff_id DESC LIMIT 1
		) t ON TRUE
		WHERE z.tenant_id=$1 ORDER BY z.zone_id DESC`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list toll zones: %w", err)
	}
	defer rows.Close()
	zones := make([]types.TollZone, 0)
	for rows.Next() {
		var zone types.TollZone
		var geometry string
		var effectiveFrom *time.Time
		if err := rows.Scan(&zone.ZoneID, &zone.TenantID, &zone.Name, &geometry, &zone.Enabled, &zone.VehicleType, &zone.AmountMinor, &zone.Currency, &effectiveFrom); err != nil {
			return nil, fmt.Errorf("scan toll zone: %w", err)
		}
		zone.Geometry = json.RawMessage(geometry)
		if effectiveFrom != nil {
			zone.EffectiveFrom = *effectiveFrom
		}
		zones = append(zones, zone)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read toll zones: %w", err)
	}
	return zones, nil
}

func (s *PostgresStore) ScheduleTollTariff(tenantID int64, input types.TollTariffCreate) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tariff scheduling: %w", err)
	}
	defer tx.Rollback(ctx)
	lockKey := fmt.Sprintf("%d:%d:%s", tenantID, input.ZoneID, input.VehicleType)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, lockKey); err != nil {
		return fmt.Errorf("lock tariff schedule: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE toll_tariffs SET effective_to=$4 WHERE tenant_id=$1 AND zone_id=$2 AND vehicle_type=$3 AND effective_to IS NULL AND effective_from<$4`, tenantID, input.ZoneID, input.VehicleType, input.EffectiveFrom); err != nil {
		return fmt.Errorf("close prior tariff: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO toll_tariffs (tenant_id,zone_id,vehicle_type,amount_minor,currency,effective_from) VALUES ($1,$2,$3,$4,$5,$6)`, tenantID, input.ZoneID, input.VehicleType, input.AmountMinor, input.Currency, input.EffectiveFrom); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23P01" {
			return ErrTollTariffOverlap
		}
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			return ErrTollZoneNotFound
		}
		return fmt.Errorf("insert toll tariff: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tariff schedule: %w", err)
	}
	return nil
}

func (s *PostgresStore) RecentTollAssessments(tenantID int64, obuID, limit int) ([]types.TollAssessment, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows, err := s.pool.Query(ctx, `SELECT p.event_id,p.obu_id,z.zone_id,z.zone_name,a.tariff_id,a.amount_minor,btrim(a.currency),p.event_unix,a.assessed_at
		FROM toll_assessments a JOIN processed_toll_events p USING (tenant_id,event_id) JOIN toll_zones z USING (tenant_id,zone_id)
		WHERE a.tenant_id=$1 AND p.obu_id=$2 ORDER BY p.event_unix DESC,a.assessment_id DESC LIMIT $3`, tenantID, obuID, limit)
	if err != nil {
		return nil, fmt.Errorf("query toll assessments: %w", err)
	}
	defer rows.Close()
	items := make([]types.TollAssessment, 0)
	for rows.Next() {
		var item types.TollAssessment
		if err := rows.Scan(&item.EventID, &item.OBUID, &item.ZoneID, &item.ZoneName, &item.TariffID, &item.AmountMinor, &item.Currency, &item.EventUnix, &item.AssessedAt); err != nil {
			return nil, fmt.Errorf("scan toll assessment: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read toll assessments: %w", err)
	}
	return items, nil
}
