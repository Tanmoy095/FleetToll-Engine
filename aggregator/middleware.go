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
