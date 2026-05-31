package aggregation

import (
	"fmt"
	"math"

	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

func Sum(series []models.MetricSeries) float64 {
	sum := 0.0
	for _, s := range series {
		for _, point := range s.Points {
			sum += point.Value
		}
	}
	return sum
}

func Avg(series []models.MetricSeries) float64 {
	sum := 0.0
	count := 0
	for _, s := range series {
		for _, point := range s.Points {
			sum += point.Value
			count++
		}
	}
	if count == 0 {
		return 0
	}
	return sum / float64(count)
}

func Min(series []models.MetricSeries) float64 {
	min := math.MaxFloat64
	for _, s := range series {
		for _, point := range s.Points {
			if point.Value < min {
				min = point.Value
			}
		}
	}
	return min
}

func Max(series []models.MetricSeries) float64 {
	max := -math.MaxFloat64
	for _, s := range series {
		for _, point := range s.Points {
			if point.Value > max {
				max = point.Value
			}
		}
	}
	return max
}

func Count(series []models.MetricSeries) int {
	count := 0
	for _, s := range series {
		count += len(s.Points)
	}
	return count
}

func Rate(series []models.MetricSeries) (float64, error) {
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

func Increase(series []models.MetricSeries) float64 {
	increase := 0.0
	for _, s := range series {
		if len(s.Points) < 2 {
			continue
		}
		first := s.Points[0]
		last := s.Points[len(s.Points)-1]
		increase += last.Value - first.Value
	}
	return increase
}

func Delta(series []models.MetricSeries) float64 {
	return Increase(series)
}

func Derivative(series []models.MetricSeries) (float64, error) {
	return Rate(series)
}

func AbsoluteValue(series []models.MetricSeries) []models.MetricSeries {
	result := make([]models.MetricSeries, len(series))
	for i, s := range series {
		result[i] = s
		for j := range result[i].Points {
			result[i].Points[j].Value = math.Abs(result[i].Points[j].Value)
		}
	}
	return result
}

func Ceil(series []models.MetricSeries) []models.MetricSeries {
	result := make([]models.MetricSeries, len(series))
	for i, s := range series {
		result[i] = s
		for j := range result[i].Points {
			result[i].Points[j].Value = math.Ceil(result[i].Points[j].Value)
		}
	}
	return result
}

func Floor(series []models.MetricSeries) []models.MetricSeries {
	result := make([]models.MetricSeries, len(series))
	for i, s := range series {
		result[i] = s
		for j := range result[i].Points {
			result[i].Points[j].Value = math.Floor(result[i].Points[j].Value)
		}
	}
	return result
}

func Round(series []models.MetricSeries) []models.MetricSeries {
	result := make([]models.MetricSeries, len(series))
	for i, s := range series {
		result[i] = s
		for j := range result[i].Points {
			result[i].Points[j].Value = math.Round(result[i].Points[j].Value)
		}
	}
	return result
}

func Clamp(series []models.MetricSeries, min, max float64) []models.MetricSeries {
	result := make([]models.MetricSeries, len(series))
	for i, s := range series {
		result[i] = s
		for j := range result[i].Points {
			val := result[i].Points[j].Value
			if val < min {
				result[i].Points[j].Value = min
			} else if val > max {
				result[i].Points[j].Value = max
			}
		}
	}
	return result
}
