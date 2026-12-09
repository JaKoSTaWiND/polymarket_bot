package transport_ws

import (
	"context"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

func WSDialer() *websocket.Dialer {
	Dialer := *websocket.DefaultDialer
	return &Dialer
}

func Ping(
	ctx context.Context,
	Conn *websocket.Conn,
	WriteMutex *sync.Mutex,
	Message string,
) error {
	Ticker := time.NewTicker(5 * time.Second)
	defer Ticker.Stop()

	Payload := []byte(Message)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-Ticker.C:
			WriteMutex.Lock()
			err := Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err == nil {
				err = Conn.WriteMessage(websocket.TextMessage, Payload)
			}
			WriteMutex.Unlock()

			if err != nil {
				return err
			}
		}
	}

}
