package actors_budgetactor

import (
	"log/slog"

	"github.com/JaKoSTaWiND/polymarket_bot/internal"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/entities"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
)

type BudgetActor struct {
	Logger *slog.Logger
	sdk_engines.SDKEngineI
	internal.ApiKeys
	Balance entities.PUSD
}
