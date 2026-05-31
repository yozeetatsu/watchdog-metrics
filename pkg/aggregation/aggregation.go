package aggregation

import (
	"fmt"
	"math"
	"sort"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type Aggregator interface {
	Aggregate(series []models.MetricSeries) (float64, error)
}

type SumAggregator struct{}

func (s *SumAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	sum := 0.0
	for _, s := range series {
		for _, point := range s.Points {
			sum += point.Value
		}
	}
	return sum, nil
}

type AvgAggregator struct{}

func (a *AvgAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	sum := 0.0
	count := 0
	for _, s := range series {
		for _, point := range s.Points {
			sum += point.Value
			count++
		}
	}
	if count == 0 {
		return 0, fmt.Errorf("no data points")
	}
	return sum / float64(count), nil
}

type MinAggregator struct{}

func (m *MinAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	min := math.MaxFloat64
	found := false
	for _, s := range series {
		for _, point := range s.Points {
			if point.Value < min {
				min = point.Value
				found = true
			}
		}
	}
	if !found {
		return 0, fmt.Errorf("no data points")
	}
	return min, nil
}

type MaxAggregator struct{}

func (m *MaxAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	max := -math.MaxFloat64
	found := false
	for _, s := range series {
		for _, point := range s.Points {
			if point.Value > max {
				max = point.Value
				found = true
			}
		}
	}
	if !found {
		return 0, fmt.Errorf("no data points")
	}
	return max, nil
}

type CountAggregator struct{}

func (c *CountAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	count := 0
	for _, s := range series {
		count += len(s.Points)
	}
	return float64(count), nil
}

type MedianAggregator struct{}

func (m *MedianAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	values := make([]float64, 0)
	for _, s := range series {
		for _, point := range s.Points {
			values = append(values, point.Value)
		}
	}

	if len(values) == 0 {
		return 0, fmt.Errorf("no data points")
	}

	sort.Float64s(values)
	mid := len(values) / 2

	if len(values)%2 == 0 {
		return (values[mid-1] + values[mid]) / 2, nil
	}
	return values[mid], nil
}

type PercentileAggregator struct {
	percentile float64
}

func NewPercentileAggregator(percentile float64) *PercentileAggregator {
	return &PercentileAggregator{
		percentile: percentile,
	}
}

func (p *PercentileAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	values := make([]float64, 0)
	for _, s := range series {
		for _, point := range s.Points {
			values = append(values, point.Value)
		}
	}

	if len(values) == 0 {
		return 0, fmt.Errorf("no data points")
	}

	sort.Float64s(values)
	index := int(float64(len(values)) * p.percentile / 100.0)
	if index >= len(values) {
		index = len(values) - 1
	}

	return values[index], nil
}

type StdDevAggregator struct{}

func (s *StdDevAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	values := make([]float64, 0)
	for _, s := range series {
		for _, point := range s.Points {
			values = append(values, point.Value)
		}
	}

	if len(values) == 0 {
		return 0, fmt.Errorf("no data points")
	}

	mean := 0.0
	for _, v := range values {
		mean += v
	}
	mean /= float64(len(values))

	variance := 0.0
	for _, v := range values {
		diff := v - mean
		variance += diff * diff
	}
	variance /= float64(len(values))

	return math.Sqrt(variance), nil
}

type RateAggregator struct {
	interval float64
}

func NewRateAggregator(interval float64) *RateAggregator {
	return &RateAggregator{
		interval: interval,
	}
}

func (r *RateAggregator) Aggregate(series []models.MetricSeries) (float64, error) {
	if len(series) == 0 {
		return 0, fmt.Errorf("no series")
	}

	totalRate := 0.0
	for _, s := range series {
		if len(s.Points) < 2 {
			continue
		}

		first := s.Points[0]
		last := s.Points[len(s.Points)-1]

		timeDiff := float64(last.Timestamp - first.Timestamp)
		if timeDiff == 0 {
			continue
		}

		valueDiff := last.Value - first.Value
		rate := valueDiff / timeDiff
		totalRate += rate
	}

	return totalRate, nil
}

func AggregateBy(series []models.MetricSeries, aggType string) (float64, error) {
	var agg Aggregator

	switch aggType {
	case "sum":
		agg = &SumAggregator{}
	case "avg":
		agg = &AvgAggregator{}
	case "min":
		agg = &MinAggregator{}
	case "max":
		agg = &MaxAggregator{}
	case "count":
		agg = &CountAggregator{}
	case "median":
		agg = &MedianAggregator{}
	case "stddev":
		agg = &StdDevAggregator{}
	default:
		return 0, fmt.Errorf("unknown aggregation type: %s", aggType)
	}

	return agg.Aggregate(series)
}

func GroupBy(series []models.MetricSeries, labelKey string) map[string][]models.MetricSeries {
	groups := make(map[string][]models.MetricSeries)

	for _, s := range series {
		labelValue := s.Labels[labelKey]
		groups[labelValue] = append(groups[labelValue], s)
	}

	return groups
}

func FilterByLabel(series []models.MetricSeries, labelKey, labelValue string) []models.MetricSeries {
	filtered := make([]models.MetricSeries, 0)

	for _, s := range series {
		if s.Labels[labelKey] == labelValue {
			filtered = append(filtered, s)
		}
	}

	return filtered
}
