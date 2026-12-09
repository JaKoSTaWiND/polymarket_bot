package sdk_api_websocket

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gorilla/websocket"
)

func MarketChannelSubscribe(
	ctx context.Context,
	Dialer *websocket.Dialer,
	Url string,
	Req MarketChannelSubscriptionRequest,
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

func MarketChannelUpdate(
	ctx context.Context,
	Conn *websocket.Conn,
	Req MarketChannelSubscribtionUpdate,
) error {
	if Conn == nil {
		return NO_CONN_ERR
	}
	if err := Conn.WriteJSON(Req); err != nil {
		return errors.Join(UPDATE_SUBSCRIPTION_ERR, err)
	}
	return nil
}

func ReadMarketChannel(
	ctx context.Context,
	Conn *websocket.Conn,
	OnMessage func(context.Context, []MarketChannelEvent) error,
) error {
	// StreamCtx, cancel := context.WithCancelCause(ctx)
	// Done := make(chan struct{})

	// go func() {
	// 	defer close(Done)
	// 	defer Conn.Close()
	// 	// err := transport_ws.KeepSubscription(StreamCtx, Conn, "PING")
	// 	cancel()
	// }()
	// defer func() {
	// 	cancel(nil)
	// 	<-Done
	// }()

	// for {
	// 	_, Payload, err := Conn.ReadMessage()
	// 	Cause := context.Cause(StreamCtx)
	// 	if Cause != nil {
	// 		return Cause
	// 	}
	// 	if err != nil {
	// 		return nil
	// 	}
	// 	if string(Payload) == "PONG" {
	// 		continue
	// 	}

	// 	Events, err := DecodeMarketChannelMessage(StreamCtx, Payload)
	// 	if err != nil {
	// 		return err
	// 	}
	// 	err = OnMessage(StreamCtx, Events)
	// 	if err != nil {
	// 		return err
	// 	}
	// }
	return nil
}

func DecodeMarketChannelMessage(
	ctx context.Context,
	Payload []byte,
) ([]MarketChannelEvent, error) {
	var Objects []json.RawMessage

	if bytes.HasPrefix(bytes.TrimSpace(Payload), []byte("[")) {
		if err := json.Unmarshal(Payload, &Objects); err != nil {
			return nil, err
		}
	} else {
		Objects = []json.RawMessage{Payload}
	}

	Events := make([]MarketChannelEvent, 0, len(Objects))
	for i, Object := range Objects {
		Event, err := DecodeMarketChannelEvent(ctx, Object)
		if err != nil {
			return nil, fmt.Errorf("событие [%d]: %w", i, err)
		}
		Events = append(Events, Event)
	}

	return Events, nil
}

// в зависимости от event_type в сообщении возвращает нужный MarketChannelEvent struct
func DecodeMarketChannelEvent(ctx context.Context, RawMessage []byte) (MarketChannelEvent, error) {
	var Event MarketChannelEvent
	var Msg MarketChannelEventType

	err := json.Unmarshal(RawMessage, &Msg)
	if err != nil {
		return nil, err
	}

	switch Msg.EventType {
	case "book":
		Event = &MarketChannelOrderbookSnapshotEvent{}
	case "price_change":
		Event = &MarketChannelPriceChangeEvent{}
	default:
		return nil, errors.Join(UNKNOWN_EVENT_TYPE_ERR, err)
	}

	if err := json.Unmarshal(RawMessage, Event); err != nil {
		return nil, err
	}
	return Event, nil
}
