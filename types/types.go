package types

import "time"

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
	TenantID int64   `json:"tenantID"`
	EventID  string  `json:"eventID"`
	Value    float64 `json:"value"`
	OBUID    int     `json:"obuID"`
	Unix     int64   `json:"unix"` //time.Unix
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
