package di_states

import (
	"errors"

	"github.com/JaKoSTaWiND/polymarket_bot/internal"
	actors_general "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/general"
	actors_market "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/market"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
	"go.uber.org/fx"
)

func CreateGeneralActorState(settings *internal.BootstrapSettings) (*states.GeneralActorState, error) {
	var limit int
	if settings != nil {
		limit = settings.MaxTrackingMarkets
	}
	if limit < 0 {
		return nil, errors.New("MaxTrackingMarkets должен быть неотрицательным")
	}
	return &states.GeneralActorState{
		TradingStatus: actors_general.STOPPED,
		MarketActorsByConditionID: make(map[string]*actors_market.MarketActor, limit),
		MaxTrackingMarkets:        limit,
	}, nil
}

func GeneralActorStateProvider() fx.Option {
	return fx.Provide(CreateGeneralActorState)
}
