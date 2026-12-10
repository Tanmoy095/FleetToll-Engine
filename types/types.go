package types

import (
	"encoding/json"
	"time"
)

const LegacyTenantID int64 = 1

type Invoice struct {
	TenantID      int64   `json:"tenantID"`
	OBUID         int     `json:"obuID"`
	TotalDistance float64 `json:"totalDistance"`
	TotalAmount   float64 `json:"totalAmount"`
}

type OBUData struct {
	TenantID  int64   `json:"tenantID"`
	OBUID     int     `json:"obuID"`
	Latitude  float64 `json:"lat"`
	Longitude float64 `json:"long"`
}

type Distance struct {
	TenantID  int64   `json:"tenantID"`
	EventID   string  `json:"eventID"`
	Value     float64 `json:"value"`
	OBUID     int     `json:"obuID"`
	Unix      int64   `json:"unix"` //time.Unix
	Latitude  float64 `json:"lat"`
	Longitude float64 `json:"long"`
}

type TollZone struct {
	ZoneID        int64           `json:"zoneID"`
	TenantID      int64           `json:"tenantID"`
	Name          string          `json:"name"`
	Geometry      json.RawMessage `json:"geometry"`
	Enabled       bool            `json:"enabled"`
	VehicleType   string          `json:"vehicleType"`
	AmountMinor   int64           `json:"amountMinor"`
	Currency      string          `json:"currency"`
	EffectiveFrom time.Time       `json:"effectiveFrom"`
}

type TollZoneCreate struct {
	Name          string          `json:"name"`
	Geometry      json.RawMessage `json:"geometry"`
	VehicleType   string          `json:"vehicleType"`
	AmountMinor   int64           `json:"amountMinor"`
	Currency      string          `json:"currency"`
	EffectiveFrom time.Time       `json:"effectiveFrom"`
}

type TollTariffCreate struct {
	ZoneID        int64     `json:"zoneID"`
	VehicleType   string    `json:"vehicleType"`
	AmountMinor   int64     `json:"amountMinor"`
	Currency      string    `json:"currency"`
	EffectiveFrom time.Time `json:"effectiveFrom"`
}

type TollAssessment struct {
	EventID     string    `json:"eventID"`
	OBUID       int       `json:"obuID"`
	ZoneID      int64     `json:"zoneID"`
	ZoneName    string    `json:"zoneName"`
	TariffID    int64     `json:"tariffID"`
	AmountMinor int64     `json:"amountMinor"`
	Currency    string    `json:"currency"`
	EventUnix   int64     `json:"eventUnix"`
	AssessedAt  time.Time `json:"assessedAt"`
}

type Trip struct {
	TripID          int64      `json:"tripID"`
	TenantID        int64      `json:"tenantID"`
	OBUID           int        `json:"obuID"`
	StartedAt       time.Time  `json:"startedAt"`
	LastEventAt     time.Time  `json:"lastEventAt"`
	EndedAt         *time.Time `json:"endedAt,omitempty"`
	Status          string     `json:"status"`
	TotalDistanceKM float64    `json:"totalDistanceKm"`
	EventCount      int64      `json:"eventCount"`
}

type FleetVehicle struct {
	TenantID    int64     `json:"tenantID"`
	OBUID       int       `json:"obuID"`
	DisplayName string    `json:"displayName"`
	VehicleType string    `json:"vehicleType"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
}
