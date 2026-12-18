package actors

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
)

var (
	AID_ALREADY_TAKEN        = errors.New("Актор с таким AID уже есть")
	AID_NOT_FOUND            = errors.New("AID не найден")
	ACTOR_SYSTEM_SHUTDOWNING = errors.New("Actor System завершается")
)

type ActorRegistry struct { // Хранит всех акторов
	Mutex      sync.RWMutex
	Actors     map[AID]*ActorCell
	Groups     map[Kind]*ActorGroup
	IsShutdown bool
}

type ActorGroup struct {
	Members      []*ActorCell
	RouterMethod RouterMethod
	LastID       int64
}

// Если при создании Актора ID не задан вручную, то он будет 1 2 3 и тд
//
// Применяется когда Mutex УЖЕ ЗАБЛОКАН
func (ActorRegistry *ActorRegistry) NextIDLocked(
	Kind Kind,
) ID {
	Group := ActorRegistry.Groups[Kind]

	for {
		Group.LastID++

		NextID := ID(strconv.FormatInt(Group.LastID, 10))
		AID := SetAID(Kind, NextID)

		if _, exists := ActorRegistry.Actors[AID]; !exists {
			return NextID
		}
	}
}

/*
Добавляет ActorCell в ActorRegistry.Actors

Errors:
  - [AID_ALREADY_TAKEN]
  - [ACTOR_SYSTEM_SHUTDOWNING]
*/
func (ActorRegistry *ActorRegistry) Register(
	ctx context.Context,
	ActorCell *ActorCell,
	ID ID,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	if ActorRegistry.IsShutdown { // Если ActorEngine начал ActorEngine.Shutdown{}
		return ACTOR_SYSTEM_SHUTDOWNING
	}

	Group := ActorRegistry.Groups[ActorCell.Kind]
	if Group == nil {
		Group = &ActorGroup{}
		ActorRegistry.Groups[ActorCell.Kind] = Group
	}

	if ID == "" {
		ID = ActorRegistry.NextIDLocked(ActorCell.Kind)
	}

	AID := SetAID(ActorCell.Kind, ID)

	_, exists := ActorRegistry.Actors[AID]
	if exists { // Если Actor с таким AID уже есть
		return AID_ALREADY_TAKEN
	}

	ActorCell.AID = AID
	ActorCell.Api.Self = AID

	ActorRegistry.Actors[AID] = ActorCell
	Group.Members = append(Group.Members, ActorCell)
	return nil
}

/*
Удаляет Актора из ActorRegistry.Actors
При удалении всех Акторов с одним Kind останвляет группу чтобы не сбивать LastID

Errors:
  - [AID_NOT_FOUND]
*/
func (ActorRegistry *ActorRegistry) Unregister(
	ctx context.Context,
	AID AID,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	ActorCell, exists := ActorRegistry.Actors[AID]
	if !exists {
		return AID_NOT_FOUND
	}

	Group := ActorRegistry.Groups[ActorCell.Kind]
	if Group != nil {
		Index := slices.Index(Group.Members, ActorCell)
		if Index >= 0 {
			Group.Members = slices.Delete(
				Group.Members, Index, Index+1,
			)
		}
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

func (ActorRegistry *ActorRegistry) GetActorCellFromGroup(
	ctx context.Context,
	Kind Kind,
)
