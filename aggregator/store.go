package main

import (
	"fmt"
	"sort"
	"sync"

	"github.com/Tanmoy095/FleetToll-Engine/types"
)

type MemoryStore struct {
	mu     sync.RWMutex
	data   map[tenantOBU]float64
	events map[tenantEvent]types.Distance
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
		data:   make(map[tenantOBU]float64),
		events: make(map[tenantEvent]types.Distance),
	}
}
func (s *MemoryStore) Insert(distance types.Distance) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tenantEvent{tenantID: distance.TenantID, eventID: distance.EventID}
	if previous, exists := s.events[key]; exists {
		if previous.OBUID != distance.OBUID || previous.Value != distance.Value || previous.Unix != distance.Unix {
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
