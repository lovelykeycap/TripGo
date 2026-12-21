package container

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres/telemetry"
)

func shutdownTelemetry(rootCtx context.Context, providers *telemetry.Providers, timeout time.Duration) error {
	shutdownCtx, cancel := context.WithTimeout(
		context.WithoutCancel(rootCtx),
		timeout,
	)
	defer cancel()

	return providers.Shutdown(shutdownCtx)
}

func shutdownPostgresAndTelemetry(rootCtx context.Context, pool *pgxpool.Pool, providers *telemetry.Providers, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(rootCtx), timeout)
	defer cancel()

	return errors.Join(providers.Shutdown(ctx), postgres.ClosePool(ctx, pool))
}
