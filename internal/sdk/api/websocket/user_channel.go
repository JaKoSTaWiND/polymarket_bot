package sdk_api_websocket

import (
	"context"
	"encoding/json"
	"errors"

	sdk_api "github.com/JaKoSTaWiND/polymarket_bot/internal/sdk/api"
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
		return nil, err
	}

	return Conn, nil
}

func ReadUserChannel()

func DecodeUserChannelEvents(RawMessage []byte) (UserChannelEvent, error) {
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
