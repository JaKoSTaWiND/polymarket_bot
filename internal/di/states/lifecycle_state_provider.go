package di_states

import (
	"crypto/rand"
	"math/big"

	"github.com/JaKoSTaWiND/polymarket_bot/internal/lifecycle"
	"github.com/JaKoSTaWiND/polymarket_bot/internal/states"
	"go.uber.org/fx"
)

func GenerateBotID() (string, error) {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	var id [16]byte
	limit := big.NewInt(int64(len(alphabet)))

	for i := range id {
		index, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return "", err
		}
		id[i] = alphabet[index.Int64()]
	}
	return string(id[:]), nil
}

func CreateLifecycleState() (*states.LifecycleState, error) {
	botID, err := GenerateBotID()
	if err != nil {
		return nil, err
	}

	return &states.LifecycleState{
		BotID:           botID,
		LifecycleStatus: lifecycle.STARTING,
	}, nil
}

func LifecycleStateProvider() fx.Option {
	return fx.Provide(CreateLifecycleState)
}
