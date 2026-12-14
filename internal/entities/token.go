package entities

type PUSD int64

type Token struct {
	AssetID string
	Outcome string
	Price   PUSD
}
