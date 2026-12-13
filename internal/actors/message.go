package actors

type ActorMessage interface { // Интерфейс ActorMessage который обьединяет все сообщения в виде struct
	IsActorMessage()
}

