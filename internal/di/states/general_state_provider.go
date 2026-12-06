package di_states

import (
	"errors"

	"github.com/JaKoSTaWiND/polymarket_bot/internal"
	actors_market "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/market"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
	"go.uber.org/fx"
)

func CreateGeneralState(settings *internal.BootstrapSettings) (*states.GeneralState, error) {
	var limit int
	if settings != nil {
		limit = settings.MaxTrackingMarkets
	}
	if limit < 0 {
		return nil, errors.New("MaxTrackingMarkets должен быть неотрицательным")
	}
	return &states.GeneralState{
		MarketActorsByConditionID: make(map[string]*actors_market.MarketActor, limit),
		MaxTrackingMarkets:        limit,
	}, nil
}

func GeneralStateProvider() fx.Option {
	return fx.Provide(CreateGeneralState)
}
