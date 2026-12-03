package lifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
)

type Lifecycle struct {
	Logger       *slog.Logger
	GeneralState *states.GeneralState
}

func (Lifecycle *Lifecycle) EnsureStatus(ctx context.Context, Allowed ...string) error {
	CurrentStatus := Lifecycle.GeneralState.BotStatus

	if len(Allowed) == 0 {
		return nil
	}

	for _, Status := range Allowed {
		if CurrentStatus == Status {
			Lifecycle.Logger.DebugContext(
				ctx, "Проверка статуса",
				"current_bot_status", CurrentStatus,
				"allowed_statuses", Allowed,
			)
			return nil
		}
	}
	AllowedNames := make([]string, 0, len(Allowed))
	for _, Status := range Allowed {
		AllowedNames = append(AllowedNames, Status)
	}
	return fmt.Errorf("Не удалось изменить статус с %s; Доступные статусы: %s", CurrentStatus, strings.Join(AllowedNames, ", "))
}

func (Lifecycle *Lifecycle) ChangeStatus(
	ctx context.Context,
	RequestStatus string,
	Allowed ...string,
) error {
	err := Lifecycle.EnsureStatus(ctx, Allowed...)
	if err != nil {
		Lifecycle.Logger.ErrorContext(
			ctx, "Неподходящий LifecycleStatus",
			"allowed_statuses", Allowed,
		)
		return err
	}

	PreviousStatus := Lifecycle.GeneralState.BotStatus
	Lifecycle.GeneralState.BotStatus = RequestStatus
	Lifecycle.Logger.InfoContext(
		ctx, "Статус бота изменен",
		"previous_status", PreviousStatus,
		"new_status", RequestStatus,
	)
	return nil
}

func (Lifecycle *Lifecycle) StartBot(ctx context.Context) error {
	// поменять статус
	err := Lifecycle.ChangeStatus(
		ctx,
		STARTED,
	)
	if err != nil {
		Lifecycle.Logger.ErrorContext(
			ctx, "Не удалось поменять статус",
			"error", err,
		)
		return fmt.Errorf("Не удалось поменять статус")
	}
	return nil
}