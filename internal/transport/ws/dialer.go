package transport_ws

import (
	"context"
	"time"

	"github.com/gorilla/websocket"
)

func WSDialer() *websocket.Dialer {
	Dialer := *websocket.DefaultDialer
	return &Dialer
}

func KeepSubscription(ctx context.Context, Conn *websocket.Conn, Text string) error {
	Ticker := time.NewTicker(5 * time.Second)
	defer Ticker.Stop()

	Payload := []byte(Text)
	for {
		select {
		case <- ctx.Done():
			return ctx.Err()
		case <- Ticker.C:
			err := Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err != nil {
				return err
			}

			err = Conn.WriteMessage(websocket.TextMessage, Payload)
			if err != nil {
				return err
			}
		}
	}
}