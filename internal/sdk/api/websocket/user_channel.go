package sdk_api_websocket

import (
	"context"
	"encoding/json"
	"errors"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
	transport_ws "github.com/JaKoSTaWiND/polymarket_bot/internal/transport/ws"
	"github.com/gorilla/websocket"
)

func UserChannelSubscribe(
	ctx context.Context,
	Dialer *websocket.Dialer,
	Req UserChannelSubscriptionRequest,
) (*websocket.Conn, error) {
	Conn, _, err := Dialer.DialContext(ctx, sdk_api.USER_CHANNEL_WS_URL, nil)
	if err != nil {
		return nil, err
	}

	err = Conn.WriteJSON(Req)
	if err != nil {
		_ = Conn.Close()
		return nil, err
	}

	return Conn, nil
}

// читает сообщения из UserChannel
//
// при отмене ctx, PING, чтения или DecodeUserChannelEvent функция закрывает Conn
func ReadUserChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	OnMessage func(context.Context, UserChannelEvent) error,
) error {
	StreamCtx, cancel := context.WithCancelCause(ctx)
	Done := make(chan struct{})

	go func() {
		defer close(Done)
		defer Conn.Close()
		err := transport_ws.KeepSubscription(StreamCtx, Conn, "PING")
		cancel(err)
	}()
	defer func() {
		cancel(nil)
		<-Done
	}()

	for {
		_, Payload, err := Conn.ReadMessage()
		Cause := context.Cause(StreamCtx)
		if Cause != nil {
			return Cause
		}
		if err != nil {
			return nil
		}
		if string(Payload) == "PONG" {
			continue
		}

		Event, err := DecodeUserChannelEvent(StreamCtx, Payload)
		if err != nil {
			return err
		}
		err = OnMessage(StreamCtx,Event)
		if err != nil {
			return err
		}
	}
}

// в зависимости от event_type в сообщении возвращает нужный UserChannelEvent struct
func DecodeUserChannelEvent(ctx context.Context, RawMessage []byte) (UserChannelEvent, error) {
	var Msg UserChannelEventType

	err := json.Unmarshal(RawMessage, &Msg)
	if err != nil {
		return nil, err
	}

	switch Msg.EventType {
	case "order":
		var UserChannelOrderEvent UserChannelOrderEvent
		err := json.Unmarshal(RawMessage, &UserChannelOrderEvent)
		if err != nil {
			return nil, err
		}
		return &UserChannelOrderEvent, nil
	case "trade":
		var UserChannelTradeEvent UserChannelTradeEvent
		err := json.Unmarshal(RawMessage, &UserChannelTradeEvent)
		if err != nil {
			return nil, err
		}
		return &UserChannelTradeEvent, nil
	default:
		return nil, errors.Join(UNKNOWN_EVENT_TYPE_ERR, err)
	}
}
