package actors_messages

import "uuid"

type TimeoutResponse struct {
	RequestID uuid.UUID
}

func (TimeoutResponse *TimeoutResponse) IsActorMessage() {}

