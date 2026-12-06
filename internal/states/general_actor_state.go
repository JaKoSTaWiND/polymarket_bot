package states

import (
	actors_market "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/market"
)

// GeneralActorState хранит общее состояние одного запущенного бота.
type GeneralActorState struct {
	TradingStatus             string
	Balance                   int64                                 // Последний полученный баланс в миллионных долях pUSD. Для конкурентного чтения используйте atomic.Loadint64. | 1pUSD -> 1_000_000
	MarketActorsByConditionID map[string]*actors_market.MarketActor // Акторы рынков по ConditionID.
	MaxTrackingMarkets        int                                   // Максимальное число разных рынков в реестре.
}
