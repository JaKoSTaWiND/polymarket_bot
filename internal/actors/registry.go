package actors

import (
	"errors"
	"sync"
)

var (
	AID_ALREADY_TAKEN = errors.New("Актор с таким AID уже есть")
)

type ActorRegistry struct { // Хранит всех акторов
	Mutex  sync.RWMutex
	Actors map[AID]*ActorCell
}

/*
	Добавляет Актора в Registry.Actors

Errors:
  - AID_ALREADY_TAKEN
*/
func (ActorRegistry *ActorRegistry) Register(
	ActorCell *ActorCell,
) error {
	ActorRegistry.Mutex.Lock()

	_, Exists := ActorRegistry.Actors[ActorCell.AID]
	if Exists { // Если Actor с таким AID уже есть
		ActorRegistry.Mutex.Unlock()
		return AID_ALREADY_TAKEN
	}

	ActorRegistry.Mutex.Unlock()
	ActorRegistry.Actors[ActorCell.AID] = ActorCell
	return nil
}
