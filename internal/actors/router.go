package actors

import (
	"errors"
)

var (
	NO_AVAILABLE_ACTORS = errors.New("Нет доступных акторов")
	GROUP_NOT_FOUND     = errors.New("ActorGroup не найдена")
)

type RouterMethod func(ActorCells []*ActorCell) (*ActorCell, error)

type ActorRouter struct {
	ActorRegistry *ActorRegistry
}

func MinMailbox(
	ActorCells []*ActorCell,
) (*ActorCell, error) {
	if len(ActorCells) == 0 {
		return nil, NO_AVAILABLE_ACTORS
	}

	Selected := ActorCells[0]
	MinLoad := len(Selected.Mailbox.Mails)

	for _, ActorCell := range ActorCells[1:] {
		Load := len(ActorCell.Mailbox.Mails)

		if Load < MinLoad {
			Selected = ActorCell
			MinLoad = Load
		}

		if MinLoad == 0 {
			break
		}
	}

	return Selected, nil
}
