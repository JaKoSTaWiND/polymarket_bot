package actors

import (
	"errors"
	"sync"
)

var (
	AID_ALREADY_TAKEN = errors.New("Актор с таким AID уже есть")
	AID_NOT_FOUND = errors.New("AID не найден")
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

	_, exists := ActorRegistry.Actors[ActorCell.AID]
	if exists { // Если Actor с таким AID уже есть
		ActorRegistry.Mutex.Unlock()
		return AID_ALREADY_TAKEN
	}

	ActorRegistry.Mutex.Unlock()
	ActorRegistry.Actors[ActorCell.AID] = ActorCell
	return nil
}


/*
Получение ActorCell по AID

Errors:
 - AID_NOT_FOUND
*/
func (ActorRegistry *ActorRegistry) FindActor(
	AID AID,
) (*ActorCell, error) {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	ActorCell, exists := ActorRegistry.Actors[AID]
	if !exists {
		return nil, AID_NOT_FOUND
	}

	return ActorCell, nil
}
