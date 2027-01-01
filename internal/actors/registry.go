package actors

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"sync"
)

type ActorRegistry struct { // Хранит всех акторов
	Mutex      sync.RWMutex
	Actors     map[AID]*ActorCell
	KindGroups map[Kind]*KindGroup
	IsShutdown bool
}

type KindGroup struct {
	Members []*ActorCell
	Config  KindConfig
}

func createRegistry() *ActorRegistry {
	return &ActorRegistry{
		Actors: make(map[AID]*ActorCell),
		KindGroups: make(map[Kind]*KindGroup),
		IsShutdown: false,
	}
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

  - Проверяет на уникальный AID

Errors:
  - [AID_ALREADY_TAKEN]
  - [ACTOR_SYSTEM_SHUTDOWNING]
*/
func (ActorRegistry *ActorRegistry) Register(
	ctx context.Context,
	ActorCell *ActorCell,
	ID ID,
	ExpectedParent *ActorCell,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	// Проверяет состояние Actor System
	if ActorRegistry.IsShutdown {
		return ACTOR_SYSTEM_SHUTDOWNING
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	/*--------------- PARENT ---------------*/

	Parent := ActorRegistry.Actors[ActorCell.ParentAID]

	if ActorCell.ParentAID != "" {

		if Parent == nil || Parent != ExpectedParent { // проверка тот же экземпляр Актора по адресу в памяти а не по AID
			return PARENT_NOT_FOUND
		}

		Parent.AcceptMails.Lock()
		defer Parent.AcceptMails.Unlock()

		if Parent.Stopping {
			return PARENT_STOPPING
		}
	}

	/*--------------- GROUP ---------------*/

	Group := ActorRegistry.Groups[ActorCell.Kind]

	if Group == nil {
		Group = &ActorGroup{}
		ActorRegistry.Groups[ActorCell.Kind] = Group
	}

	if Group.RouterMethod == nil {
		Group.RouterMethod = MinMailbox
	}

	/*--------------- AID ---------------*/

	// Генерирует ID, если он не задан вручную
	if ID == "" {
		ID = ActorRegistry.NextIDLocked(ActorCell.Kind)
	}

	AID := SetAID(ActorCell.Kind, ID)

	// Проверяет уникальность AID
	_, exists := ActorRegistry.Actors[AID]
	if exists {
		return AID_ALREADY_TAKEN
	}

	/*--------------- REGISTER ---------------*/

	ActorCell.AID = AID
	ActorCell.Api.Self = AID

	// Добавляет актора в глобальный Registry
	ActorRegistry.Actors[AID] = ActorCell

	// Добавляет актора в группу
	Group.Members = append(Group.Members, ActorCell)

	// Добавляет AID ребёнка родителю
	if Parent != nil {
		Parent.Children = append(Parent.Children, AID)
	}

	return nil
}

/*
Удаляет Актора из ActorRegistry.Actors
При удалении всех Акторов с одним Kind останвляет группу чтобы не сбивать LastID

Errors:
  - [AID_NOT_FOUND]
*/
func (ActorRegistry *ActorRegistry) unregister(
	ctx context.Context,
	ActorCell *ActorCell,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	AID := ActorCell.AID

	if ActorRegistry.Actors[AID] != ActorCell {
		return AID_NOT_FOUND
	}

	/*--------------- PARENT ---------------*/

	// Удаляет AID актора из Children родителя
	if ActorCell.ParentAID != "" {
		Parent := ActorRegistry.Actors[ActorCell.ParentAID]

		if Parent != nil {
			Index := slices.Index(Parent.Children, AID)

			if Index >= 0 {
				Parent.Children = slices.Delete(
					Parent.Children,
					Index,
					Index+1,
				)
			}
		}
	}

	/*--------------- GROUP ---------------*/

	// Удаляет актора из группы
	Group := ActorRegistry.Groups[ActorCell.Kind]

	if Group != nil {
		Index := slices.Index(Group.Members, ActorCell)

		if Index >= 0 {
			Group.Members = slices.Delete(
				Group.Members,
				Index,
				Index+1,
			)
		}
	}

	/*--------------- UNREGISTER ---------------*/

	delete(ActorRegistry.Actors, AID)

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
func (ActorRegistry *ActorRegistry) GetAllCells(
	ctx context.Context,
) []*ActorCell {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()
	return ActorRegistry.GetAllCellsLocked()
}

/*
Возвращает все ActorCell

Требует закрытого мьютекса
*/
func (ActorRegistry *ActorRegistry) GetAllCellsLocked() []*ActorCell {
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

	return ActorRegistry.GetAllCellsLocked()
}

/*
Errors:
  - [GROUP_NOT_FOUND]
*/
func (ActorRegistry *ActorRegistry) RouteByKind(
	ctx context.Context,
	Kind Kind,
) (*ActorCell, error) {
	ActorRegistry.Mutex.RLock()

	Group, err := ActorRegistry.GetGroupByKindLocked(ctx, Kind)
	if err != nil {
		ActorRegistry.Mutex.RUnlock()
		return nil, GROUP_NOT_FOUND
	}

	RouterMethod := Group.RouterMethod
	if RouterMethod == nil {
		RouterMethod = MinMailbox
	}

	ActorCells := slices.Clone(Group.Members) // Ссылки на ActorCell а не полное копирование

	ActorRegistry.Mutex.RUnlock()

	ActorCells = slices.DeleteFunc(ActorCells, func(ActorCell *ActorCell) bool {
		ActorCell.AcceptMails.Lock()
		defer ActorCell.AcceptMails.Unlock()

		return ActorCell.Stopping
	})

	return RouterMethod(ActorCells)
}

//========================================================================
//===                           Kind Group                                ===
//========================================================================

func (ActorRegistry *ActorRegistry) isKindGroupExistsLocked(Kind Kind) (*KindGroup, bool) {
	KindGroup, exists := ActorRegistry.KindGroups[Kind]
	return KindGroup, exists
}

//==============================Create KindGroup==============================

func (ActorRegistry *ActorRegistry) createKindGroup(Kind Kind) (*KindGroup, error) {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	_, exists := ActorRegistry.isKindGroupExistsLocked(Kind)
	if exists {
		return nil, GROUP_ALREADY_EXISTS
	}

	KindGroup := &KindGroup{
		Config: defaultKindConfig(),
	}
	ActorRegistry.KindGroups[Kind] = KindGroup

	return KindGroup, nil
}

func (ActorRegistry *ActorRegistry) createKindGroupLocked(Kind Kind) *KindGroup {
	Group := &KindGroup{
		Config: defaultKindConfig(),
	}
	ActorRegistry.KindGroups[Kind] = Group
	return Group
}

//==============================Get KindGroup==============================

func (ActorRegistry *ActorRegistry) getGroupByKind(
	Kind Kind,
) (*KindGroup, error) {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	return ActorRegistry.getGroupByKindLocked(Kind)
}

/*
Ищет ActorGroup по Kind
*/
func (ActorRegistry *ActorRegistry) getGroupByKindLocked(
	Kind Kind,
) (*KindGroup, error) {
	Group, exists := ActorRegistry.KindGroups[Kind]
	if !exists {
		return nil, GROUP_NOT_FOUND
	}

	return Group, nil
}

//========================================================================
//===                           Parent and Children                                ===
//========================================================================

//============================== Get Children AIDS by Parent AID ==============================

func (ActorRegistry *ActorRegistry) GetChildrenAIDSByParentAID(
	ctx context.Context,
	ParentAID AID,
) []AID {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	return ActorRegistry.GetChildrenAIDSByParentAIDLocked(ctx, ParentAID)
}

func (ActorRegistry *ActorRegistry) GetChildrenAIDSByParentAIDLocked(
	ctx context.Context,
	ParentAID AID,
) []AID {
	Parent, exists := ActorRegistry.Actors[ParentAID]
	if !exists {
		return nil
	}

	return slices.Clone(Parent.Children)
}

func (ActorRegistry *ActorRegistry) ChildrenByKind(
	ParentAID AID,
	Kind Kind, // Kind Child по которому идет фильтрация
) []AID {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	Parent, exists := ActorRegistry.Actors[ParentAID]
	if !exists {
		return nil
	}

	Children := make([]AID, 0, len(Parent.Children))

	for _, ChildAID := range Parent.Children {
		Child, exists := ActorRegistry.Actors[ChildAID]

		if exists && Child.Kind == Kind {
			Children = append(Children, ChildAID)
		}
	}

	return Children
}

//============================== Get Cells by AID ==============================

/*
Получает массив ActorCell по массиву AID
*/
func (ActorRegistry *ActorRegistry) GetCellsByAID(
	ctx context.Context,
	AIDS []AID,
) []*ActorCell {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	return ActorRegistry.GetCellsByAIDLocked(ctx, AIDS)
}

func (ActorRegistry *ActorRegistry) GetCellsByAIDLocked(
	ctx context.Context,
	AIDS []AID,
) []*ActorCell {
	ActorCells := make([]*ActorCell, 0, len(AIDS))

	for _, AID := range AIDS {
		ActorCell, exists := ActorRegistry.Actors[AID]
		if !exists {
			continue
		}

		ActorCells = append(ActorCells, ActorCell)
	}

	return ActorCells
}

/*
Проверяет является ли ChildAID дочерним Актором к ParentAID
*/
func (ActorRegistry *ActorRegistry) GetChildAIDByParentCell(
	ParentAID AID,
	ChildAID AID,
) (AID, bool) {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	if ParentAID == "" {
		return "", false
	}

	Child, exists := ActorRegistry.Actors[ChildAID]
	if !exists {
		return "", false
	}

	// Проверяет принадлежность ребёнка родителю
	if Child.ParentAID != ParentAID {
		return "", false
	}

	return Child.AID, true
}

// GetChildrenAIDSByParentCell возвращает копию списка AID непосредственных детей ParentCell.
// Для nil или уже снятого с регистрации экземпляра возвращает nil.
func (ActorRegistry *ActorRegistry) GetChildrenAIDSByParentCell(
	ParentCell *ActorCell,
) []AID {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	if ParentCell == nil || ActorRegistry.Actors[ParentCell.AID] != ParentCell {
		return nil
	}

	return slices.Clone(ParentCell.Children)
}

// IsChildAIDByParentCell проверяет, входит ли ChildAID в список непосредственных детей ParentCell.
// Для nil или уже снятого с регистрации экземпляра возвращает false.
func (ActorRegistry *ActorRegistry) IsChildAIDByParentCell(
	ParentCell *ActorCell,
	ChildAID AID,
) bool {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	if ParentCell == nil || ActorRegistry.Actors[ParentCell.AID] != ParentCell {
		return false
	}

	return slices.Contains(ParentCell.Children, ChildAID)
}

/*
Получает массив ActorCell дочерних Акторов по ActorCell родителя
*/
func (ActorRegistry *ActorRegistry) GetChildrenCellsByParentCell(
	ctx context.Context,
	ParentCell *ActorCell,
) []*ActorCell {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	ChildrenAIDS := ParentCell.Children

	ChildrenCells := ActorRegistry.GetCellsByAIDLocked(ctx, ChildrenAIDS)

	return ChildrenCells
}

//========================================================================
//===                           Config                                 ===
//========================================================================

func (ActorRegistry *ActorRegistry) getKindConfig(Kind Kind) KindConfig {
	ActorRegistry.Mutex.RLock()
	defer ActorRegistry.Mutex.RUnlock()

	Group, err := ActorRegistry.getGroupByKindLocked(Kind)
	if err != nil {
		return defaultKindConfig()
	}

	return Group.Config
}

func (ActorRegistry *ActorRegistry) addKindConfig(
	Kind Kind,
	Cfg KindConfig,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	if _, err := ActorRegistry.getGroupByKindLocked(Kind); err == nil {
		return GROUP_ALREADY_EXISTS
	}

	Group := ActorRegistry.createKindGroupLocked(Kind)
	Group.Config = Cfg
	return nil
}

func (ActorRegistry *ActorRegistry) updateKindConfig(
	Kind Kind,
	Opts ...KindConfigOpt,
) error {
	ActorRegistry.Mutex.Lock()
	defer ActorRegistry.Mutex.Unlock()

	Group, err := ActorRegistry.getGroupByKindLocked(Kind)
	if err != nil {
		return err
	}

	for _, Opt := range Opts {
		if Opt != nil {
			Opt(&Group.Config)
		}
	}

	return nil
}
