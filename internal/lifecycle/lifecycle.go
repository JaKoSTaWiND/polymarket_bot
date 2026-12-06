package lifecycle

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math/big"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
)

var (
	ENSURE_STATUS_NOT_ALLOWED = errors.New("Текущий статус не подходит, чтобы изменит его.")
)

type Lifecycle struct {
	Logger       *slog.Logger
	LifecycleState *states.LifecycleState
}

func (Lifecycle *Lifecycle) EnsureStatus(ctx context.Context, Allowed ...string) error {
	CurrentStatus := Lifecycle.LifecycleState.LifecycleStatus

	if len(Allowed) == 0 {
		return nil
	}

	for _, Status := range Allowed {
		if CurrentStatus == Status {
			Lifecycle.Logger.DebugContext(
				ctx, "Текущий статус подходит",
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

	Lifecycle.Logger.ErrorContext(
		ctx, "Неподходящий статус",
		"current_bot_status", CurrentStatus,
		"allowed_statuses", Allowed,
		"error", ENSURE_STATUS_NOT_ALLOWED,
	)

	return fmt.Errorf(
		"%w: текущий статус: %s; допустимые статусы: %v",
		ENSURE_STATUS_NOT_ALLOWED,
		CurrentStatus,
		Allowed,
	)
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
			"error", err,
		)
		return err
	}

	PreviousStatus := Lifecycle.LifecycleState.LifecycleStatus
	Lifecycle.LifecycleState.LifecycleStatus = RequestStatus
	Lifecycle.Logger.InfoContext(
		ctx, "Статус бота изменен",
		"previous_status", PreviousStatus,
		"new_status", RequestStatus,
	)
	return nil
}

func (Lifecycle * Lifecycle) GenerateBotID() (string, error) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	var id [16]byte
	limit := big.NewInt(int64(len(alphabet)))

	for i := range id {
		index, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return "", err
		}
		id[i] = alphabet[index.Int64()]
	}
	return string(id[:]), nil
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
		return err
	}
	return nil
}
