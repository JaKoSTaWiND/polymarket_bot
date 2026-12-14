package actors_general_channel_sessions

import (
	"context"
	"sync"

	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	transport_ws "github.com/JaKoSTaWiND/polymarket_bot/internal/transport/ws"
	"github.com/gorilla/websocket"
)


type UserChannelSession struct {
	SDKEngine               sdk_engines.SDKEngineI
	UserChannelConn         *websocket.Conn
	UserChannelEvents       chan sdk_api_websocket.UserChannelEvent
	UserChannelStreamCancel context.CancelFunc
	UserChannelStreamDone   <-chan struct{}
	WriteMutex              sync.Mutex
}

func (UserChannelSession *UserChannelSession) UserChannelEventsWriter(
	ctx context.Context,
	Event sdk_api_websocket.UserChannelEvent,
) error {
	select {
	case UserChannelSession.UserChannelEvents <- Event:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// func (UserChannelSession *UserChannelSession) UserChannelEventsReader(
// 	ctx context.Context,
// ) sdk_api_websocket.UserChannelEvent {
// 	for {
// 		select {
// 		case Event, ok := <- UserChannelSession.UserChannelEvents:
// 			if !ok {
// 				return nil
// 			}
// 			return Event
// 		case <- ctx.Done():
// 			return nil
// 		}
// 	}
// }

func (UserChannelSession *UserChannelSession) Connect(
	ctx context.Context,
	ApiKey string,
	Secret string,
	Passphrase string,
) (context.Context, error) {
	Conn, err := UserChannelSession.SDKEngine.ConnectUserChannel(
		ctx, ApiKey, Secret, Passphrase,
	)
	if err != nil {
		return nil, err
	}

	StreamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	Done := make(chan struct{})

	UserChannelSession.UserChannelConn = Conn
	UserChannelSession.UserChannelStreamCancel = cancel
	UserChannelSession.UserChannelStreamDone = Done

	// Если горутина ReadUserChannel завершается, то главная горутина вызывает cancel
	// После Ждет завершения горутины Ping и вызывает Conn.Close()
	go func() {
		// При ошибке WebSocket пропускается очистка. Если чтение или ping возвращает ошибку, сессия закрывает Done, пропуская cancel(), Conn.Close() и ожидание второй горутины. Ошибка до GeneralActor тоже не доходит
		defer close(Done)

		Results := make(chan error, 2)

		go func() {
			Results <- UserChannelSession.ReadUserChannel(StreamCtx, Conn)
		}()

		go func() {
			Results <- transport_ws.Ping(StreamCtx, Conn, &UserChannelSession.WriteMutex, "PING")
		}()

		err := <- Results
		if err != nil && StreamCtx.Err() == nil {
			return
		}

		cancel()
		Conn.Close()
		<-Results
	}()
	return StreamCtx, nil
}

func (UserChannelSession *UserChannelSession) ReadUserChannel(
	ctx context.Context,
	Conn *websocket.Conn,
) error {
	for {
		Event, err := UserChannelSession.SDKEngine.ReadUserChannel(ctx, Conn)
		if err != nil {
			return err
		}

		if err := UserChannelSession.UserChannelEventsWriter(ctx, Event); err != nil {
			return err
		}
	}
}
