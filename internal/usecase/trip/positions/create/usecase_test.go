package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/create"
)

func TestCreatePositionPublishesOnlyAfterCommit(t *testing.T) {
	commitFailed := errors.New("commit failed")
	for _, tt := range []struct {
		name      string
		commitErr error
	}{
		{name: "commit"},
		{name: "rollback", commitErr: commitFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			trips := NewMocktripRepository(ctrl)
			positions := NewMockpositionRepository(ctrl)
			tx := NewMocktxManager(ctrl)
			metrics := NewMockpositionMetrics(ctrl)
			canceler := NewMockpositionRequestCanceler(ctrl)
			stream := NewMockpositionStream(ctrl)
			at := time.Date(2026, time.August, 24, 12, 0, 0, 0, time.UTC)
			input := create.Input{TripID: uuid.New(), Coordinates: domaintrip.Coordinates{Latitude: 55, Longitude: 36}, RecordedAt: at}
			position := domaintrip.Position{TripID: input.TripID, Coordinates: input.Coordinates, RecordedAt: at, CreatedAt: at}
			saved := position
			saved.ID = 42
			locked, committed := false, false
			stream.EXPECT().Lock(gomock.Any(), input.TripID).DoAndReturn(func(context.Context, uuid.UUID) (func(), error) {
				locked = true
				return func() { locked = false }, nil
			})
			txCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if !locked {
					t.Fatal("position write started without the trip lock")
				}
				if err := fn(txCtx); err != nil {
					return err
				}
				committed = tt.commitErr == nil
				return tt.commitErr
			})
			update := trips.EXPECT().UpdateLastPosition(txCtx, input.TripID, at, at).Return(nil)
			positions.EXPECT().Create(txCtx, position).After(update).Return(saved, nil)
			if tt.commitErr == nil {
				stream.EXPECT().Publish(saved).Do(func(domaintrip.Position) {
					if !committed || !locked {
						t.Error("position must be published after commit while the trip is locked")
					}
				})
				metrics.EXPECT().RecordSaved(gomock.Any())
				canceler.EXPECT().Cancel(input.TripID)
			}

			uc := create.New(trips, positions, tx, noop.NewTracerProvider().Tracer("test"), metrics, canceler, stream, func() time.Time { return at })
			got, err := uc.Create(t.Context(), input)
			if !errors.Is(err, tt.commitErr) || locked {
				t.Fatalf("Create() error = %v, want %v; trip locked = %t", err, tt.commitErr, locked)
			}
			if tt.commitErr != nil {
				saved = domaintrip.Position{}
			}
			if got != saved {
				t.Errorf("Create() = %+v, want %+v", got, saved)
			}
		})
	}
}
