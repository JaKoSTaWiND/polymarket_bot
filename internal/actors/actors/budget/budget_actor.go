package actors_budgetactor

import (
	"log/slog"
	"sync"

	"github.com/JaKoSTaWiND/polymarket_bot/internal"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/actors"
	actors_config "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/config"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/entities"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
)

type BudgetActor struct {
	Logger *slog.Logger
	sdk_engines.SDKEngineI
	internal.ApiKeys
	Config  *actors_config.BudgetConfig
	Balance entities.PUSD

	ReserveMutex    sync.RWMutex
	ReservedBalance entities.PUSD
	Reserve         map[actors.AID]entities.PUSD
}
