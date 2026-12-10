package main

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/types"
)

type MemoryStore struct {
	mu       sync.RWMutex
	data     map[tenantOBU]float64
	events   map[tenantEvent]types.Distance
	vehicles map[tenantOBU]types.FleetVehicle
}

type tenantOBU struct {
	tenantID int64
	obuID    int
}

type tenantEvent struct {
	tenantID int64
	eventID  string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data:     make(map[tenantOBU]float64),
		events:   make(map[tenantEvent]types.Distance),
		vehicles: make(map[tenantOBU]types.FleetVehicle),
	}
}
func (s *MemoryStore) Insert(distance types.Distance) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tenantEvent{tenantID: distance.TenantID, eventID: distance.EventID}
	if previous, exists := s.events[key]; exists {
		if previous.OBUID != distance.OBUID || previous.Value != distance.Value || previous.Unix != distance.Unix || previous.Latitude != distance.Latitude || previous.Longitude != distance.Longitude {
			return ErrEventIDConflict
		}
		return nil
	}
	s.events[key] = distance
	s.data[tenantOBU{tenantID: distance.TenantID, obuID: distance.OBUID}] += distance.Value
	return nil

}

func (s *MemoryStore) Get(tenantID int64, id int) (float64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	dist, ok := s.data[tenantOBU{tenantID: tenantID, obuID: id}]
	if !ok {
		return 0, fmt.Errorf("%w: OBU ID %d", ErrInvoiceNotFound, id)
	}
	return dist, nil

}

func (s *MemoryStore) Recent(tenantID int64, obuID, limit int) ([]types.Distance, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("event limit must be between 1 and 100")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	events := make([]types.Distance, 0)
	for key, event := range s.events {
		if key.tenantID == tenantID && event.OBUID == obuID {
			events = append(events, event)
		}
	}
	sort.Slice(events, func(a, b int) bool {
		if events[a].Unix == events[b].Unix {
			return events[a].EventID > events[b].EventID
		}
		return events[a].Unix > events[b].Unix
	})
	if len(events) > limit {
		events = events[:limit]
	}
	return events, nil
}

func (s *MemoryStore) RecentTrips(_ int64, _ int, limit int) ([]types.Trip, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("trip limit must be between 1 and 100")
	}
	return []types.Trip{}, nil
}

func (s *MemoryStore) CreateVehicle(vehicle types.FleetVehicle) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tenantOBU{tenantID: vehicle.TenantID, obuID: vehicle.OBUID}
	if _, exists := s.vehicles[key]; exists {
		return ErrVehicleExists
	}
	now := time.Now().UTC()
	vehicle.CreatedAt, vehicle.UpdatedAt = now, now
	s.vehicles[key] = vehicle
	return nil
}

func (s *MemoryStore) ListVehicles(tenantID int64, limit int) ([]types.FleetVehicle, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	vehicles := make([]types.FleetVehicle, 0)
	for key, vehicle := range s.vehicles {
		if key.tenantID == tenantID {
			vehicles = append(vehicles, vehicle)
		}
	}
	sort.Slice(vehicles, func(a, b int) bool { return vehicles[a].OBUID < vehicles[b].OBUID })
	if len(vehicles) > limit {
		vehicles = vehicles[:limit]
	}
	return vehicles, nil
}

func (s *MemoryStore) DeleteVehicle(tenantID int64, obuID int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tenantOBU{tenantID: tenantID, obuID: obuID}
	if _, exists := s.vehicles[key]; !exists {
		return ErrVehicleNotFound
	}
	delete(s.vehicles, key)
	return nil
}

func (s *MemoryStore) CreateTollZone(int64, types.TollZoneCreate) (int64, error) {
	return 0, ErrSpatialUnavailable
}

func (s *MemoryStore) ListTollZones(int64) ([]types.TollZone, error) {
	return []types.TollZone{}, nil
}

func (s *MemoryStore) ScheduleTollTariff(int64, types.TollTariffCreate) error {
	return ErrSpatialUnavailable
}

func (s *MemoryStore) RecentTollAssessments(int64, int, int) ([]types.TollAssessment, error) {
	return []types.TollAssessment{}, nil
}
