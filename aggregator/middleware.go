package main

import (
	"fmt"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/types"
	"github.com/sirupsen/logrus"
)

type LoggingMiddleware struct {
	next Aggregator
}

func NewLoggingMiddleware(next Aggregator) Aggregator {
	return &LoggingMiddleware{
		next: next,
	}
}

func (l *LoggingMiddleware) AggregateDistance(distance types.Distance) (err error) {
	defer func(start time.Time) {

		logrus.WithFields(logrus.Fields{
			"took":   time.Since(start),
			"failed": err != nil,
		}).Info("Aggregate distance")
	}(time.Now())
	err = l.next.AggregateDistance(distance)
	return
}

func (l *LoggingMiddleware) Calculate_Invoice(tenantID int64, obuID int) (invoice *types.Invoice, err error) {
	defer func(start time.Time) {
		var (
			distance float64
			amount   float64
		)
		if invoice != nil {
			distance = invoice.TotalDistance
			amount = invoice.TotalAmount
		}
		logrus.WithFields(logrus.Fields{
			"took":     time.Since(start),
			"failed":   err != nil,
			"tenantID": tenantID,
			"obuID":    obuID,
			"amount":   amount,
			"distance": distance,
		}).Info("CalculateInvoice")
	}(time.Now())

	invoice, err = l.next.Calculate_Invoice(tenantID, obuID)
	return
}

func (l *LoggingMiddleware) RecentEvents(tenantID int64, obuID, limit int) (events []types.Distance, err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "obu_id": obuID, "limit": limit, "took": time.Since(start)}).WithError(err).Info("Read recent distance events")
	}(time.Now())
	reader, ok := l.next.(interface {
		RecentEvents(int64, int, int) ([]types.Distance, error)
	})
	if !ok {
		return nil, fmt.Errorf("recent distance events are unavailable")
	}
	return reader.RecentEvents(tenantID, obuID, limit)
}

func (l *LoggingMiddleware) RecentTrips(tenantID int64, obuID, limit int) (trips []types.Trip, err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "obu_id": obuID, "limit": limit, "took": time.Since(start)}).WithError(err).Info("Read recent trips")
	}(time.Now())
	reader, ok := l.next.(interface {
		RecentTrips(int64, int, int) ([]types.Trip, error)
	})
	if !ok {
		return nil, fmt.Errorf("trip history is unavailable")
	}
	return reader.RecentTrips(tenantID, obuID, limit)
}

func (l *LoggingMiddleware) CreateVehicle(vehicle types.FleetVehicle) (err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": vehicle.TenantID, "obu_id": vehicle.OBUID, "took": time.Since(start)}).WithError(err).Info("Register fleet vehicle")
	}(time.Now())
	writer, ok := l.next.(interface {
		CreateVehicle(types.FleetVehicle) error
	})
	if !ok {
		return fmt.Errorf("fleet registry is unavailable")
	}
	return writer.CreateVehicle(vehicle)
}

func (l *LoggingMiddleware) ListVehicles(tenantID int64, limit int) (vehicles []types.FleetVehicle, err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "limit": limit, "took": time.Since(start)}).WithError(err).Info("List fleet vehicles")
	}(time.Now())
	reader, ok := l.next.(interface {
		ListVehicles(int64, int) ([]types.FleetVehicle, error)
	})
	if !ok {
		return nil, fmt.Errorf("fleet registry is unavailable")
	}
	return reader.ListVehicles(tenantID, limit)
}

func (l *LoggingMiddleware) DeleteVehicle(tenantID int64, obuID int) (err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "obu_id": obuID, "took": time.Since(start)}).WithError(err).Info("Remove fleet vehicle")
	}(time.Now())
	deleter, ok := l.next.(interface{ DeleteVehicle(int64, int) error })
	if !ok {
		return fmt.Errorf("fleet registry is unavailable")
	}
	return deleter.DeleteVehicle(tenantID, obuID)
}

func (l *LoggingMiddleware) CreateTollZone(tenantID int64, input types.TollZoneCreate) (zoneID int64, err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "took": time.Since(start)}).WithError(err).Info("Create toll zone")
	}(time.Now())
	writer, ok := l.next.(interface {
		CreateTollZone(int64, types.TollZoneCreate) (int64, error)
	})
	if !ok {
		return 0, fmt.Errorf("toll-zone service is unavailable")
	}
	return writer.CreateTollZone(tenantID, input)
}

func (l *LoggingMiddleware) ListTollZones(tenantID int64) (zones []types.TollZone, err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "took": time.Since(start)}).WithError(err).Info("List toll zones")
	}(time.Now())
	reader, ok := l.next.(interface {
		ListTollZones(int64) ([]types.TollZone, error)
	})
	if !ok {
		return nil, fmt.Errorf("toll-zone service is unavailable")
	}
	return reader.ListTollZones(tenantID)
}

func (l *LoggingMiddleware) ScheduleTollTariff(tenantID int64, input types.TollTariffCreate) (err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "zone_id": input.ZoneID, "took": time.Since(start)}).WithError(err).Info("Schedule toll tariff")
	}(time.Now())
	writer, ok := l.next.(interface {
		ScheduleTollTariff(int64, types.TollTariffCreate) error
	})
	if !ok {
		return fmt.Errorf("toll tariff service is unavailable")
	}
	return writer.ScheduleTollTariff(tenantID, input)
}

func (l *LoggingMiddleware) RecentTollAssessments(tenantID int64, obuID, limit int) (items []types.TollAssessment, err error) {
	defer func(start time.Time) {
		logrus.WithFields(logrus.Fields{"tenant_id": tenantID, "obu_id": obuID, "limit": limit, "took": time.Since(start)}).WithError(err).Info("Read toll assessments")
	}(time.Now())
	reader, ok := l.next.(interface {
		RecentTollAssessments(int64, int, int) ([]types.TollAssessment, error)
	})
	if !ok {
		return nil, fmt.Errorf("toll assessment history is unavailable")
	}
	return reader.RecentTollAssessments(tenantID, obuID, limit)
}
