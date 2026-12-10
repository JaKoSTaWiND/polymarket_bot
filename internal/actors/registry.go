package actors

import (
	"context"
	"errors"
	"sync"
)

var (
	AID_ALREADY_TAKEN = errors.New("Актор с таким AID уже есть")
	AID_NOT_FOUND     = errors.New("AID не найден")
)

type ActorRegistry struct { // Хранит всех акторов
	Mutex  sync.RWMutex
	Actors map[AID]*ActorCell
}

/*
Добавляет Актора в Registry.Actors

Errors:
  - [AID_ALREADY_TAKEN]
*/
func (ActorRegistry *ActorRegistry) Register(
	ctx context.Context,
	ActorCell *ActorCell,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	_, exists := ActorRegistry.Actors[ActorCell.AID]
	if exists { // Если Actor с таким AID уже есть
		return AID_ALREADY_TAKEN
	}

	ActorRegistry.Actors[ActorCell.AID] = ActorCell
	return nil
}

func (ActorRegistry *ActorRegistry) Unregister(
	ctx context.Context,
	AID AID,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	if _, exists := ActorRegistry.Actors[AID]; !exists {
	return AID_NOT_FOUND
}

	delete(ActorRegistry.Actors, AID) // Удаление Актора из ActorRegistry.Actors по AID
	return nil
}

/*
Получение ActorCell по AID

Errors:
  - [AID_NOT_FOUND]
*/
func (ActorRegistry *ActorRegistry) FindActor(
	ctx context.Context,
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


