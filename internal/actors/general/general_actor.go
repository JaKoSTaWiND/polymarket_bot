package actors_general

import (
	"context"
	"log/slog"

	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
)

type GeneralActor struct {
	Logger            *slog.Logger
	GeneralActorState *states.GeneralActorState
	Apis              *states.ApisState
	SDKEngine         sdk_engines.SDKEngineI

	/*---- WS CHANNELS ----*/
}

func (GeneralActor *GeneralActor) StartTrading(ctx context.Context) error {
	// ! при запуске статус Preparing
	// ! если ошибка то Stopped
	// ! если успех то Running

	// 1) получение баланса
	err := GeneralActor.GetBotBalance(ctx)
	if err != nil {
		return err
	}
	GeneralActor.Logger.InfoContext(
		ctx, "GeneralActor запустил функцию StartBot",
	)

	// 2) подписка на User Channel
	Conn, err := GeneralActor.ConnectUserChannel(ctx)
	if err != nil {
		return err
	}

	StreamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	Done := make(chan struct{})
	GeneralActor.UserChannelConn = Conn // Хранит Conn для User Channel
	GeneralActor.UserChannelStreamCancel = cancel
	GeneralActor.UserChannelStreamDone = Done

	go func() {
		defer close(Done)
		defer cancel()

		err := GeneralActor.SDKEngine.ReadUserChannel(StreamCtx, Conn)
		if err != nil && StreamCtx.Err() == nil {
			GeneralActor.Logger.ErrorContext(StreamCtx, "Чтение User Channel завершилось с ошибкой", "error", err)
		}
	}()

	return nil
}

func (GeneralActor *GeneralActor) StopTrading(ctx context.Context) error {
	GeneralActor.UserChannelStreamCancel()

	select {
	case <-GeneralActor.UserChannelStreamDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

/*
func TrackMarket()
	1) GetMarketByID
	2) market channle suscribe / update
	3) create market actor
*/

// // !
// func (GeneralActor *GeneralActor) TrackMarket(
// 	ctx context.Context,
// 	MarketID string,
// ) (*actors_market.MarketActor, error) {
// 	// 1) получаем информацию о маркете
// 	Market, err := GeneralActor.GetMarketByID(ctx, MarketID)
// 	if err != nil {
// 		return &actors_market.MarketActor{}, err
// 	}

// 	// 2) CreateMarketActor()

// 	// 3) subscribe / update на Market Channel
// 	if GeneralActor.MarketChannelStreamDone == nil { // Соединения с Market Channel нет
// 		// если сабскрайба нет, ConnectMarketChannel()
// 		AssetIDS := Market.GetAssetIDS(ctx)

// 		Conn, err := GeneralActor.ConnectMarketChannel(ctx, AssetIDS, true, true)
// 		if err != nil {
// 			return &actors_market.MarketActor{}, err
// 		}

// 		GeneralActor.MarketChannelConn = Conn // Хранит Conn для MarketActor

// 	} else {
// 		// если уже отслеживается рынок то UpdateMarketChannel()
// 	}

// 	// ) CreateMarketActor()
// }
