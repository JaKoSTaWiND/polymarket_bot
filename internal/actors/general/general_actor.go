package actors_general

import (
	"context"
	"log/slog"

	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
)

type GeneralActor struct {
	Logger                  *slog.Logger
	GeneralState            *states.GeneralState
	Apis                    *states.ApisState
	SDKEngine               sdk_engines.SDKEngineI
	UserChannelStreamCancel context.CancelFunc
	UserChannelStreamDone   <-chan struct{}
}

func (GeneralActor *GeneralActor) StartBot(ctx context.Context) error {
	Logger := GeneralActor.Logger.With("operation", "GeneralActor.StartBot")

	// получение баланса
	err := GeneralActor.GetBotBalance(ctx)
	if err != nil {
		return err
	}
	Logger.InfoContext(
		ctx, "GeneralActor запустил функцию StartBot",
	)

	// подписка на User Channel
	Conn, err := GeneralActor.ConnectUserChannel(ctx)
	if err != nil {
		return err
	}

	StreamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	Done := make(chan struct{})
	GeneralActor.UserChannelStreamCancel = cancel
	GeneralActor.UserChannelStreamDone = Done

	go func() {
		defer close(Done)
		defer cancel()

		err := GeneralActor.SDKEngine.ReadUserChannel(StreamCtx, Conn)
		if err != nil && StreamCtx.Err() == nil {
			Logger.ErrorContext(StreamCtx, "Чтение User Channel завершилось с ошибкой", "error", err)
		}
	}()

	return nil
}

func (a *GeneralActor) StopBot(ctx context.Context) error {
	a.UserChannelStreamCancel()

	select {
	case <-a.UserChannelStreamDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// func CreateMarketActor
