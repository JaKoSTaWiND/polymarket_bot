package actors

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
)

var (
	AID_ALREADY_TAKEN = errors.New("Актор с таким AID уже есть")
	AID_NOT_FOUND     = errors.New("AID не найден")
	ACTOR_SYSTEM_SHUTDOWNING = errors.New("Actor System завершается")
)

type ActorRegistry struct { // Хранит всех акторов
	Mutex      sync.RWMutex
	Actors     map[AID]*ActorCell
	IsShutdown bool
}

/*
Добавляет Актора в ActorRegistry.Actors

Errors:
  - [AID_ALREADY_TAKEN]
  - [ACTOR_SYSTEM_SHUTDOWNING]
*/
func (ActorRegistry *ActorRegistry) Register(
	ctx context.Context,
	ActorCell *ActorCell,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	if ActorRegistry.IsShutdown { // Если ActorEngine начал ActorEngine.Shutdown{}
		return ACTOR_SYSTEM_SHUTDOWNING
	}

	_, exists := ActorRegistry.Actors[ActorCell.AID]
	if exists { // Если Actor с таким AID уже есть
		return AID_ALREADY_TAKEN
	}

	ActorRegistry.Actors[ActorCell.AID] = ActorCell
	return nil
}

/*
Удаляет Актора из ActorRegistry.Actors

Errors:
  - [AID_NOT_FOUND]
*/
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

// Возвращает все ActorCell
func (ActorRegistry *ActorRegistry) GetAllActors(
	ctx context.Context,
) []*ActorCell {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()
	return ActorRegistry.GetAllActorsLocked()
}

func (ActorRegistry *ActorRegistry) GetAllActorsLocked() []*ActorCell {
    return slices.Collect(maps.Values(ActorRegistry.Actors))
}

// Подготавливает ActorRegistry к завершения Actor System
func (ActorRegistry *ActorRegistry) RegistryShutdown(
	ctx context.Context,
) []*ActorCell {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	ActorRegistry.IsShutdown = true

	return ActorRegistry.GetAllActorsLocked()
}

