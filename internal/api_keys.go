package internal

import "os"

type ApiKeys struct {
	PolyWalletAddress        string
	PolyRelayerApiKey        string
	PolyRelayerApiKeyAddress string
	PolyApiKey               string
	PolySecret               string
	PolyPassphrase           string
}

func LoadApiKeys() (ApiKeys, error) {
	return ApiKeys{
		PolyWalletAddress:        os.Getenv("POLY_WALLET_ADDRESS"),
		PolyRelayerApiKey:        os.Getenv("POLY_RELAYER_API_KEY"),
		PolyRelayerApiKeyAddress: os.Getenv("POLY_RELAYER_API_KEY_ADDRESS"),
		PolyApiKey:               os.Getenv("POLY_API_KEY"),
		PolySecret:               os.Getenv("POLY_SECRET"),
		PolyPassphrase:           os.Getenv("POLY_PASSPHRASE"),
	}, nil
}
