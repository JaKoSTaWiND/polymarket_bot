package actors

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"

	"golang.org/x/tools/go/analysis/passes/defers"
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

	if Group.RouterMethod == nil {
		Group.RouterMethod = MinMailbox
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
	// todo мьютекс GroupsMutex

	ActorRegistry.IsShutdown = true

	return ActorRegistry.GetAllActorsLocked()
}

func (ActorRegistry *ActorRegistry) Route(
	ctx context.Context,
	Kind Kind,
) (*ActorCell, error) {
	ActorRegistry.Mutex.RLock()

	Group, err := ActorRegistry.GetGroupByKindLocked(ctx, Kind)
	if err != nil {
		ActorRegistry.Mutex.Unlock()
		return nil, err
	}

	RouterMethod := Group.RouterMethod
	if RouterMethod == nil {
		RouterMethod = MinMailbox
	}

	ActorCells := slices.Clone(Group.Members) // Ссылки на ActorCell а не полное копирование

	ActorRegistry.Mutex.Unlock()

	ActorCells = slices.DeleteFunc(ActorCells, func(ActorCell *ActorCell) bool {
		ActorCell.AcceptMails.Lock()
		defer ActorCell.AcceptMails.Unlock()

		return ActorCell.Stopping
	})

	return RouterMethod(ActorCells)
}

func (ActorRegistry *ActorRegistry) GetGroupByKindLocked(
	ctx context.Context,
	Kind Kind,
) (*ActorGroup, error) {
	Group, exists := ActorRegistry.Groups[Kind]
	if !exists {
		return nil, GROUP_NOT_FOUND
	}

	return Group, nil
}
