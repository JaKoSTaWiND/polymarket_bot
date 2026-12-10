package actors_general

// import (
// 	"context"
// 	"errors"
// 	"log/slog"

// 	actors_general_channel_sessions "github.com/JaKoSTaWiND/polymarket_bot/internal/actors/actors/general/channel_sessions"
// 	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
// 	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
// 	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
// )

// type GeneralActor struct {
// 	Logger            *slog.Logger
// 	GeneralActorState *states.GeneralActorState
// 	Apis              *states.ApisState
// 	SDKEngine         sdk_engines.SDKEngineI

// 	UserChannelSession *actors_general_channel_sessions.UserChannelSession
// 	// MarketChannelSession

// 	// MarketActorManager *acto.MarketActorManager
// }

// func (GeneralActor *GeneralActor) StartTrading(ctx context.Context) error {
// 	// ! при запуске статус Preparing
// 	// ! если ошибка то Stopped
// 	// ! если успех то Running

// 	/*--------------- Получение баланса --------------*/
// 	err := GeneralActor.GetBotBalance(ctx)
// 	if err != nil {
// 		return err
// 	}

// 	/*--------------- Подписка на User Channel и сохранение их в UserChannelSession.UserChannelEvents --------------*/
// 	/*
// 		Возвращщает заполненные структуры
// 	*/
// 	StreamCtx, err := GeneralActor.UserChannelSession.Connect(
// 		ctx,
// 		GeneralActor.Apis.PolyApiKey,
// 		GeneralActor.Apis.PolySecret,
// 		GeneralActor.Apis.PolyPassphrase,
// 	)
// 	if err != nil {
// 		return err
// 	}

// 	/*--------------- Чтение из UserChannelSession.UserChannelEvents и передачи в нужные места --------------*/
// 	go func() {
// 		if err := GeneralActor.UserChannelReader(StreamCtx); err != nil {
// 			GeneralActor.Logger.ErrorContext(StreamCtx,
// 				"Обработка событий User Channel завершилась с ошибкой",
// 				"error", err,
// 			)
// 		}
// 	}()

// 	return nil
// }

// /*---------------------------------------------------- USER CHANNEL ----------------------------------------------------*/

// /*---- SEND USER CHANNEL EVENT ----*/
// /*
//  Отправляет dk_api_websocket.UserChannelEvent в выбранный канал
// */
// func (GeneralActor *GeneralActor) SendUserChannelEvent(
// 	ctx context.Context,
// 	Event sdk_api_websocket.UserChannelEvent,
// 	Chan chan sdk_api_websocket.UserChannelEvent,
// ) error {
// 	select {
// 	case Chan <- Event:
// 		return nil
// 	case <-ctx.Done():
// 		return ctx.Err()
// 	}
// }

// /*---- USER CHANNEL READER ----*/
// /*
// Читает сообщения и передает их в MarketActorManager
// */
// func (GeneralActor *GeneralActor) UserChannelReader(
// 	ctx context.Context,
// ) error {
// 	for {
// 		select {
// 		case Event, ok := <-GeneralActor.UserChannelSession.UserChannelEvents: // Получает User Channel Event
// 			if !ok {
// 				return CANNOT_GET_EVENT_FROM_CHAN
// 			}
// 			err := GeneralActor.SendUserChannelEvent(ctx, Event, GeneralActor.MarketActorManager.UserChannelEvents) // Отправляе User Channel Event в MarketActorManager
// 			if err != nil {
// 				if ctx.Err() != nil {
// 					return nil
// 				}
// 				return errors.Join(CANNOT_SEND_EVENT_TO_CHAN, err)
// 			}

// 		case <-ctx.Done():
// 			return nil
// 		}
// 	}
// }
