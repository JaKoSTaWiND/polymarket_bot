package actors_general

import (
	"context"

	sdk_api_websocket "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api/websocket"
	sdk_engines "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/engines"
	transport_ws "github.com/JaKoSTaWiND/polymarket_bot/internal/transport/ws"
	"github.com/gorilla/websocket"
)

// Я бы в твоём случае положил UserChannelEvents в UserChannelSession. Сессия выдаёт поток событий User Channel, а GeneralActor его читает. Для этого у сессии можно сделать метод Events() <-chan UserChannelEvent. Тогда сессия может писать в канал, а актору доступно только чтение.

// Поток получается такой:

// 1. GeneralActor вызывает userSession.Connect(...).
// 2. Сессия открывает соединение и запускает одну горутину с SDKEngine.ReadUserChannel.
// 3. SDK декодирует сообщение. SDKPaperEngine.OnUserChannelMessage обрабатывает его по правилам движка и через переданную функцию publish передаёт результат в канал сессии.
// 4. GeneralActor читает из userSession.Events() и направляет событие нужному MarketActor. Перекладывать его во второй канал GeneralActor.UserChannelEvents уже незачем.

// С MarketChannelSession можно поступить так же. Тогда у GeneralActor один цикл с select, который слушает userSession.Events() и marketSession.Events().

type UserChannelSession struct {
	SDKEngine               sdk_engines.SDKEngineI
	UserChannelConn         *websocket.Conn
	UserChannelEvents       chan sdk_api_websocket.UserChannelEvent
	UserChannelStreamCancel context.CancelFunc
	UserChannelStreamDone   <-chan struct{}
}

/*---- UserChannelEvents funcs ----*/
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

func (UserChannelSession *UserChannelSession) Connect(
	ctx context.Context,
	ApiKey string,
	Secret string,
	Passphrase string,
) error {
	Conn, err := UserChannelSession.SDKEngine.ConnectUserChannel(
		ctx, ApiKey, Secret, Passphrase,
	)
	if err != nil {
		return err
	}
	UserChannelSession.UserChannelConn = Conn

	go UserChannelSession.SDKEngine.ReadUserChannel(ctx, Conn)
	go transport_ws.KeepSubscription(ctx, Conn, "PING")
	return nil
}

func (UserChannelSession *UserChannelSession) ReadUserChannel(
	ctx context.Context,
	Conn *websocket.Conn,
) {
	UserChannelSession.SDKEngine.ReadUserChannel(ctx, Conn)
	
}
