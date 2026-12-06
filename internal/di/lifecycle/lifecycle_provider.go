package di_lifecycle

import (
	"log/slog"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/lifecycle"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
)

func LifecycleProvider(LifecycleState *states.LifecycleState, Logger *slog.Logger) *lifecycle.Lifecycle {
	return &lifecycle.Lifecycle{
		LifecycleState: LifecycleState,
		Logger: Logger.With(
			"component", "lifecycle",
			"bot_id", LifecycleState.BotID,
		)}
}
