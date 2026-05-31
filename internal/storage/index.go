package storage

import (
	"fmt"
	"sync"
)

type Index struct {
	metricNames map[string]struct{}
	labelIndex  map[string]map[string]struct{}
	mu          sync.RWMutex
}

func NewIndex() *Index {
	return &Index{
		metricNames: make(map[string]struct{}),
		labelIndex:  make(map[string]map[string]struct{}),
	}
}

func (i *Index) AddMetric(name string, labels map[string]string) {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.metricNames[name] = struct{}{}

	for k, v := range labels {
		if _, exists := i.labelIndex[k]; !exists {
			i.labelIndex[k] = make(map[string]struct{})
		}
		i.labelIndex[k][v] = struct{}{}
	}
}

func (i *Index) GetMetricNames() []string {
	i.mu.RLock()
	defer i.mu.RUnlock()

	names := make([]string, 0, len(i.metricNames))
	for name := range i.metricNames {
		names = append(names, name)
	}
	return names
}

func (i *Index) GetLabelValues(labelName string) []string {
	i.mu.RLock()
	defer i.mu.RUnlock()

	values, exists := i.labelIndex[labelName]
	if !exists {
		return []string{}
	}

	result := make([]string, 0, len(values))
	for value := range values {
		result = append(result, value)
	}
	return result
}

func (i *Index) GetLabelNames() []string {
	i.mu.RLock()
	defer i.mu.RUnlock()

	names := make([]string, 0, len(i.labelIndex))
	for name := range i.labelIndex {
		names = append(names, name)
	}
	return names
}

func (i *Index) Clear() {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.metricNames = make(map[string]struct{})
	i.labelIndex = make(map[string]map[string]struct{})
}

func (i *Index) Size() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.metricNames)
}

func (i *Index) HasMetric(name string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	_, exists := i.metricNames[name]
	return exists
}

func (i *Index) HasLabel(name string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	_, exists := i.labelIndex[name]
	return exists
}

func (i *Index) HasLabelValue(labelName, value string) bool {
	i.mu.RLock()
	defer i.mu.RUnlock()

	values, exists := i.labelIndex[labelName]
	if !exists {
		return false
	}

	_, exists = values[value]
	return exists
}

func (i *Index) RemoveMetric(name string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	delete(i.metricNames, name)
}

func (i *Index) RemoveLabelValue(labelName, value string) {
	i.mu.Lock()
	defer i.mu.Unlock()

	if values, exists := i.labelIndex[labelName]; exists {
		delete(values, value)
		if len(values) == 0 {
			delete(i.labelIndex, labelName)
		}
	}
}

func (i *Index) String() string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return fmt.Sprintf("Index{metrics: %d, labels: %d}", len(i.metricNames), len(i.labelIndex))
}
