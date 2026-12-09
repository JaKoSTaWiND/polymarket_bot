package sdk_api_websocket

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/gorilla/websocket"
)

func UserChannelSubscribe(
	ctx context.Context,
	Dialer *websocket.Dialer,
	Url string,
	Req UserChannelSubscriptionRequest,
) (*websocket.Conn, error) {
	Conn, _, err := Dialer.DialContext(ctx, Url, nil)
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
) (UserChannelEvent, error) {
	for {
		_, Payload, err := Conn.ReadMessage()
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		if err != nil {
			return nil, err
		}
		if string(Payload) == "PONG" {
			continue
		}

		return DecodeUserChannelEvent(ctx, Payload)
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
