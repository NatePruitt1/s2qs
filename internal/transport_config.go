package internal

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/goccy/go-yaml"
)

type TransportConfig struct {
	Queues         []QueueTransportConfig `yaml:"queues"`
	ListenLocation string                 `yaml:"listen"`
}

type QueueTransportConfig struct {
	Id                int           `yaml:"queue_id"`
	VisibilityTimeout time.Duration `yaml:"in_flight_time"`
	DelayTimeout      time.Duration `yaml:"delay_time"`
	RetainTime        time.Duration `yaml:"retention_time"`
	PollTime          time.Duration `yaml:"poll_time"`

	DLQRetries int  `yaml:"dlq_retries"`
	UseDLQ     bool `yaml:"use_dlq"`
	DLQId      int  `yaml:"dlq_id"`
}

func TransportFromConfigFile(filename string) *HTTPTransport {
	return FromConfig(LoadConfig(filename))
}

func LoadConfig(filename string) TransportConfig {
	data, err := os.ReadFile(filename)
	if err != nil {
		panic(err)
	}

	var cfg TransportConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		panic(err)
	}

	if err = CheckConfig(cfg); err != nil {
		panic(err)
	}
	return cfg
}

func FromConfig(cfg TransportConfig) *HTTPTransport {
	var transport HTTPTransport
	queues := make(map[int]*QueueCore)
	for q := range cfg.Queues {
		dlqid := -1
		if cfg.Queues[q].UseDLQ {
			dlqid = cfg.Queues[q].DLQId
		}
		qcfg := QueueConfig{
			VisibilityTimeout: cfg.Queues[q].VisibilityTimeout,
			RetainTime:        cfg.Queues[q].RetainTime,
			MessageDelay:      cfg.Queues[q].DelayTimeout,
			DLQRetries:        cfg.Queues[q].DLQRetries,
			PollTime:          cfg.Queues[q].PollTime,
			DLQConfig:         dlqid,
			UseDLQ:            cfg.Queues[q].UseDLQ,
		}
		queues[cfg.Queues[q].Id] = qcfg.ToQueue(&transport)
	}

	transport.Queues = queues
	transport.Listen = cfg.ListenLocation

	return &transport
}

var ErrDuplicateQueueIds = errors.New("duplicate queue ids in config.")
var ErrDLQIdNotFound = errors.New("dlq id not found in config.")

func CheckConfig(cfg TransportConfig) error {
	//Get a map of all of the ids.
	ids := make(map[int]bool)
	for q := range cfg.Queues {
		id := cfg.Queues[q].Id
		if _, ok := ids[id]; ok {
			return fmt.Errorf("ID %d is duplicate in check config: %w", id, ErrDuplicateQueueIds)
		} else {
			ids[id] = true
		}
	}

	for q := range cfg.Queues {
		use_dlq := cfg.Queues[q].UseDLQ
		if use_dlq {
			dlqid := cfg.Queues[q].DLQId
			if _, ok := ids[dlqid]; !ok {
				return ErrDLQIdNotFound
			}
		}
	}

	return nil
}
