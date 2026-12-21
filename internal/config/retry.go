package config

import (
	"errors"
	"fmt"
	"math"
	"strconv"
)

func (cfg *Config) loadRetryConfig() error {
	var err error
	cfg.PushRetryMaxAttempts, err = positiveInt32Env("PUSH_RETRY_MAX_ATTEMPTS")
	if err != nil {
		return err
	}
	cfg.PushBackoffInitial, err = durationEnv("PUSH_BACKOFF_INITIAL")
	if err != nil {
		return err
	}
	cfg.PushBackoffMax, err = durationEnv("PUSH_BACKOFF_MAX")
	if err != nil {
		return err
	}
	if cfg.PushBackoffMax < cfg.PushBackoffInitial {
		return errors.New("PUSH_BACKOFF_MAX must be at least PUSH_BACKOFF_INITIAL")
	}
	cfg.PushBackoffMultiplier, err = float64Env("PUSH_BACKOFF_MULTIPLIER")
	if err != nil {
		return err
	}
	if cfg.PushBackoffMultiplier <= 1 {
		return errors.New("PUSH_BACKOFF_MULTIPLIER must be greater than 1")
	}
	cfg.PushBackoffJitter, err = float64Env("PUSH_BACKOFF_JITTER")
	if err != nil {
		return err
	}
	if cfg.PushBackoffJitter <= 0 || cfg.PushBackoffJitter > 1 {
		return errors.New("PUSH_BACKOFF_JITTER must be in (0, 1]")
	}
	return nil
}

func float64Env(name string) (float64, error) {
	value, err := requiredEnv(name)
	if err != nil {
		return 0, err
	}
	number, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if math.IsNaN(number) || math.IsInf(number, 0) {
		return 0, fmt.Errorf("%s must be finite", name)
	}
	return number, nil
}
