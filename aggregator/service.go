package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/types"
)

const basePrice = 10.0

var ErrInvoiceNotFound = errors.New("invoice not found")
var ErrEventIDConflict = errors.New("event identity already used for different distance data")
var ErrVehicleNotFound = errors.New("fleet vehicle not found")
var ErrVehicleExists = errors.New("fleet vehicle already exists")
var ErrTollEventConflict = errors.New("toll event identity already used for different location data")
var ErrTollTariffOverlap = errors.New("toll tariff overlaps an existing effective period")
var ErrSpatialUnavailable = errors.New("PostGIS toll service is unavailable in memory mode")
var ErrInvalidTollGeometry = errors.New("invalid toll-zone geometry")
var ErrTollZoneExists = errors.New("toll-zone name already exists")
var ErrTollZoneNotFound = errors.New("toll zone not found")
var ErrInvalidTollZone = errors.New("invalid toll zone")
var ErrInvalidTollTariff = errors.New("invalid toll tariff")
var ErrTollEventOutOfOrder = errors.New("toll event is older than the latest accepted location")

var currencyCodePattern = regexp.MustCompile(`^[A-Z]{3}$`)

type Aggregator interface {
	AggregateDistance(types.Distance) error
	Calculate_Invoice(tenantID int64, obuID int) (*types.Invoice, error)
}
type storer interface {
	Insert(types.Distance) error
	Get(int64, int) (float64, error)
	Recent(int64, int, int) ([]types.Distance, error)
	RecentTrips(int64, int, int) ([]types.Trip, error)
	CreateVehicle(types.FleetVehicle) error
	ListVehicles(int64, int) ([]types.FleetVehicle, error)
	DeleteVehicle(int64, int) error
	CreateTollZone(int64, types.TollZoneCreate) (int64, error)
	ListTollZones(int64) ([]types.TollZone, error)
	ScheduleTollTariff(int64, types.TollTariffCreate) error
	RecentTollAssessments(int64, int, int) ([]types.TollAssessment, error)
}

type InvoiceAggregator struct {
	store storer
}

func NewInvoiceAggregator(store storer) Aggregator {
	return &InvoiceAggregator{
		store: store,
	}
}

func (i *InvoiceAggregator) AggregateDistance(distance types.Distance) error {
	if distance.TenantID <= 0 || !validEventID(distance.EventID) || distance.OBUID <= 0 || math.IsNaN(distance.Value) || math.IsInf(distance.Value, 0) || distance.Value < 0 || distance.Unix <= 0 || math.IsNaN(distance.Latitude) || math.IsInf(distance.Latitude, 0) || distance.Latitude < -90 || distance.Latitude > 90 || math.IsNaN(distance.Longitude) || math.IsInf(distance.Longitude, 0) || distance.Longitude < -180 || distance.Longitude > 180 {
		return fmt.Errorf("invalid distance record")
	}
	if err := i.store.Insert(distance); err != nil {
		return fmt.Errorf("insert distance: %w", err)
	}
	return nil
}

func (i *InvoiceAggregator) CreateTollZone(tenantID int64, input types.TollZoneCreate) (int64, error) {
	input.Name = strings.TrimSpace(input.Name)
	input.VehicleType = normalizedVehicleType(input.VehicleType)
	input.Currency = strings.ToUpper(strings.TrimSpace(input.Currency))
	if tenantID <= 0 || input.Name == "" || len(input.Name) > 120 || !json.Valid(input.Geometry) || input.AmountMinor < 0 || !currencyCodePattern.MatchString(input.Currency) {
		return 0, ErrInvalidTollZone
	}
	if input.EffectiveFrom.IsZero() {
		input.EffectiveFrom = time.Now().UTC()
	} else {
		input.EffectiveFrom = input.EffectiveFrom.UTC()
	}
	return i.store.CreateTollZone(tenantID, input)
}

func (i *InvoiceAggregator) ListTollZones(tenantID int64) ([]types.TollZone, error) {
	if tenantID <= 0 {
		return nil, fmt.Errorf("tenant ID must be positive")
	}
	return i.store.ListTollZones(tenantID)
}

func (i *InvoiceAggregator) ScheduleTollTariff(tenantID int64, input types.TollTariffCreate) error {
	input.VehicleType = normalizedVehicleType(input.VehicleType)
	input.Currency = strings.ToUpper(strings.TrimSpace(input.Currency))
	if tenantID <= 0 || input.ZoneID <= 0 || input.AmountMinor < 0 || !currencyCodePattern.MatchString(input.Currency) || input.EffectiveFrom.IsZero() {
		return ErrInvalidTollTariff
	}
	input.EffectiveFrom = input.EffectiveFrom.UTC()
	return i.store.ScheduleTollTariff(tenantID, input)
}

func normalizedVehicleType(vehicleType string) string {
	vehicleType = strings.ToLower(strings.TrimSpace(vehicleType))
	if vehicleType == "" {
		return "*"
	}
	return vehicleType
}

func (i *InvoiceAggregator) RecentTollAssessments(tenantID int64, obuID, limit int) ([]types.TollAssessment, error) {
	if tenantID <= 0 || obuID <= 0 || limit < 1 || limit > 100 {
		return nil, fmt.Errorf("tenant, OBU, and assessment limit must be valid")
	}
	return i.store.RecentTollAssessments(tenantID, obuID, limit)
}

func validEventID(eventID string) bool {
	return eventID != "" && len(eventID) <= 512 && strings.TrimSpace(eventID) == eventID
}
func (i *InvoiceAggregator) Calculate_Invoice(tenantID int64, obuID int) (*types.Invoice, error) {
	if tenantID <= 0 || obuID <= 0 {
		return nil, fmt.Errorf("tenant and OBU IDs must be positive")
	}

	dist, err := i.store.Get(tenantID, obuID)
	if err != nil {
		return nil, fmt.Errorf("OBU ID %d: %w", obuID, err)

	}
	inv := &types.Invoice{
		TenantID:      tenantID,
		OBUID:         obuID,
		TotalDistance: dist,
		TotalAmount:   basePrice * dist, // 10 cents per km
	}
	return inv, nil

}

func (i *InvoiceAggregator) RecentEvents(tenantID int64, obuID, limit int) ([]types.Distance, error) {
	if tenantID <= 0 || obuID <= 0 || limit <= 0 || limit > 100 {
		return nil, fmt.Errorf("tenant, OBU and event limit must be valid")
	}
	return i.store.Recent(tenantID, obuID, limit)
}

func (i *InvoiceAggregator) RecentTrips(tenantID int64, obuID, limit int) ([]types.Trip, error) {
	if tenantID <= 0 || obuID <= 0 || limit < 1 || limit > 100 {
		return nil, fmt.Errorf("tenant, OBU and trip limit must be valid")
	}
	return i.store.RecentTrips(tenantID, obuID, limit)
}

func (i *InvoiceAggregator) CreateVehicle(vehicle types.FleetVehicle) error {
	if vehicle.TenantID <= 0 || vehicle.OBUID <= 0 || strings.TrimSpace(vehicle.DisplayName) == "" || len(vehicle.DisplayName) > 120 || strings.TrimSpace(vehicle.VehicleType) == "" || len(vehicle.VehicleType) > 60 {
		return fmt.Errorf("invalid fleet vehicle")
	}
	return i.store.CreateVehicle(vehicle)
}

func (i *InvoiceAggregator) ListVehicles(tenantID int64, limit int) ([]types.FleetVehicle, error) {
	if tenantID <= 0 || limit < 1 || limit > 200 {
		return nil, fmt.Errorf("tenant and vehicle limit must be valid")
	}
	return i.store.ListVehicles(tenantID, limit)
}

func (i *InvoiceAggregator) DeleteVehicle(tenantID int64, obuID int) error {
	if tenantID <= 0 || obuID <= 0 {
		return fmt.Errorf("tenant and OBU IDs must be positive")
	}
	return i.store.DeleteVehicle(tenantID, obuID)
}
