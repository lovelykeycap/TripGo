package config

import (
	"errors"
	"strings"
)

func (cfg *Config) loadBrokerConfig() error {
	brokers, err := requiredEnv("BROKER_BROKERS")
	if err != nil {
		return err
	}
	cfg.BrokerBrokers = strings.Split(brokers, ",")
	for i, broker := range cfg.BrokerBrokers {
		cfg.BrokerBrokers[i] = strings.TrimSpace(broker)
		if cfg.BrokerBrokers[i] == "" {
			return errors.New("BROKER_BROKERS must contain non-empty addresses")
		}
	}
	cfg.TripEventsTopic, err = requiredEnv("TRIP_EVENTS_TOPIC")
	if err != nil {
		return err
	}
	cfg.TripCommandsTopic, err = requiredEnv("TRIP_COMMANDS_TOPIC")
	if err != nil {
		return err
	}
	cfg.TripCommandsDLQTopic, err = requiredEnv("TRIP_COMMANDS_DLQ_TOPIC")
	if err != nil {
		return err
	}
	if cfg.TripCommandsTopic == cfg.TripCommandsDLQTopic {
		return errors.New("TRIP_COMMANDS_TOPIC and TRIP_COMMANDS_DLQ_TOPIC must be different")
	}
	cfg.ConsumerGroup, err = requiredEnv("CONSUMER_GROUP")
	if err != nil {
		return err
	}
	cfg.ConsumerWorkers, err = int32Env("CONSUMER_WORKERS")
	if err != nil {
		return err
	}
	if cfg.ConsumerWorkers <= 0 {
		return errors.New("CONSUMER_WORKERS must be greater than zero")
	}
	cfg.BrokerPublishTimeout, err = durationEnv("BROKER_PUBLISH_TIMEOUT")
	if err != nil {
		return err
	}
	cfg.BrokerCommitTimeout, err = durationEnv("BROKER_COMMIT_TIMEOUT")
	if err != nil {
		return err
	}
	cfg.BrokerFetchMaxWait, err = durationEnv("BROKER_FETCH_MAX_WAIT")
	if err != nil {
		return err
	}
	cfg.BrokerLagTimeout, err = durationEnv("BROKER_LAG_TIMEOUT")
	return err
}
