package actors

import "uuid"

type ActorMessage interface { // Интерфейс ActorMessage который обьединяет все сообщения в виде struct
	IsActorMessage()
}

// При истечения Timeout от Timeout или RequestCtx
type TimeoutResponse struct {
	RequestID uuid.UUID
}

func (TimeoutResponse) IsActorMessage() {}
