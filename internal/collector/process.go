package collector

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v3/process"
	"github.com/yozeetatsu/watchdog-metrics/internal/config"
	"github.com/yozeetatsu/watchdog-metrics/internal/models"
)

type ProcessCollector struct {
	cfg config.ProcessConfig
}

func NewProcessCollector(cfg config.ProcessConfig) *ProcessCollector {
	return &ProcessCollector{
		cfg: cfg,
	}
}

func (p *ProcessCollector) Name() string {
	return "process"
}

func (p *ProcessCollector) Collect(ctx context.Context) ([]models.Metric, error) {
	metrics := make([]models.Metric, 0)
	now := time.Now().Unix()

	procs, err := process.ProcessesWithContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("get processes: %w", err)
	}

	metrics = append(metrics, models.Metric{
		Name:      "process_count_total",
		Value:     float64(len(procs)),
		Type:      "gauge",
		Timestamp: now,
		Labels:    map[string]string{},
	})

	type procInfo struct {
		pid     int32
		name    string
		cpu     float64
		memory  float32
		threads int32
	}

	var procList []procInfo

	for _, proc := range procs {
		name, err := proc.NameWithContext(ctx)
		if err != nil {
			continue
		}

		if !p.shouldCollect(name) {
			continue
		}

		cpuPercent, _ := proc.CPUPercentWithContext(ctx)
		memPercent, _ := proc.MemoryPercentWithContext(ctx)
		numThreads, _ := proc.NumThreadsWithContext(ctx)

		procList = append(procList, procInfo{
			pid:     proc.Pid,
			name:    name,
			cpu:     cpuPercent,
			memory:  memPercent,
			threads: numThreads,
		})
	}

	sort.Slice(procList, func(i, j int) bool {
		return procList[i].cpu > procList[j].cpu
	})

	topN := p.cfg.TopN
	if topN == 0 {
		topN = 10
	}
	if topN > len(procList) {
		topN = len(procList)
	}

	for i := 0; i < topN; i++ {
		proc := procList[i]
		labels := map[string]string{
			"pid":  fmt.Sprintf("%d", proc.pid),
			"name": proc.name,
		}

		metrics = append(metrics, models.Metric{
			Name:      "process_cpu_percent",
			Value:     proc.cpu,
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "process_memory_percent",
			Value:     float64(proc.memory),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})

		metrics = append(metrics, models.Metric{
			Name:      "process_threads",
			Value:     float64(proc.threads),
			Type:      "gauge",
			Timestamp: now,
			Labels:    labels,
		})
	}

	stateCount := make(map[string]int)
	for _, proc := range procs {
		status, err := proc.StatusWithContext(ctx)
		if err == nil {
			stateCount[status[0]]++
		}
	}

	for state, count := range stateCount {
		metrics = append(metrics, models.Metric{
			Name:      "process_state_count",
			Value:     float64(count),
			Type:      "gauge",
			Timestamp: now,
			Labels: map[string]string{
				"state": state,
			},
		})
	}

	return metrics, nil
}

func (p *ProcessCollector) Close() error {
	return nil
}

func (p *ProcessCollector) shouldCollect(name string) bool {
	if len(p.cfg.Whitelist) > 0 {
		for _, pattern := range p.cfg.Whitelist {
			if strings.Contains(name, pattern) {
				return true
			}
		}
		return false
	}

	if len(p.cfg.Blacklist) > 0 {
		for _, pattern := range p.cfg.Blacklist {
			if strings.Contains(name, pattern) {
				return false
			}
		}
	}

	return true
}
