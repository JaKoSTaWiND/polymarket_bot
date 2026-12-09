package states

// GeneralActorState хранит общее состояние одного запущенного бота.
type GeneralActorState struct {
	TradingStatus      string
	Balance            int64 // Последний полученный баланс в миллионных долях pUSD. Для конкурентного чтения используйте atomic.Loadint64. | 1pUSD -> 1_000_000
	MaxTrackingMarkets int   // Максимальное число разных рынков в реестре.
}
