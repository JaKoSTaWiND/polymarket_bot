package sdk_api_markets

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
)

/*
Errors:
  - [INVALID_REQUEST]
  - [INVALID_STATUS_CODE]
  - [DECODE_ERR]
*/
func GetMarketByID(
	ctx context.Context,
	Logger *slog.Logger,
	HttpClient *http.Client,
	Url string,
	Req GetMarketByIDReq,
) (GetMarketByIDRes, error) {

	Resp, err := HttpClient.Get(Url)
	if err != nil {
		Logger.ErrorContext(
			ctx, "Неверный запрос на получения Market по market_id",
		)
		return GetMarketByIDRes{}, errors.Join(INVALID_REQUEST, err)
	}
	defer Resp.Body.Close()

	if Resp.StatusCode != http.StatusOK {
		Logger.ErrorContext(
			ctx, "Неверный http статус код",
		)
		return GetMarketByIDRes{}, errors.Join(INVALID_STATUS_CODE, err)
	}

	var Reply struct {
		MarketID      string `json:"id"`
		Question      string `json:"question"`
		ConditionID   string `json:"conditionId"`
		Slug          string `json:"slug"`
		EndDate       string `json:"endDate"`   //"2023-11-07T05:31:56Z"
		StartDate     string `json:"startDate"` // "2023-11-07T05:31:56Z"
		Fee           string `json:"fee"`
		Outcomes      string `json:"outcomes"`      // "[\"Yes\", \"No\"]"
		OutcomePrices string `json:"outcomePrices"` // "[\"0.1525\", \"0.8475\"]"
		Active        bool   `json:"active"`
		Closed        bool   `json:"closed"`
		CreatedAt     string `json:"createdAt"`    // "2026-11-23T15:02:00.989896Z"
		UpdatedAt     string `json:"updatedAt"`    // "2026-11-23T15:02:00.989896Z"
		ClobTokensIds string `json:"clobTokenIds"` // "[\"104615288227641223664925298123106338941144556766166776051999421272793374618107\", \"31974660829317869547552665064188378890255329823905672028246249390064124452340\"]"
	}
	if err := json.NewDecoder(Resp.Body).Decode(&Reply); err != nil {
		Logger.ErrorContext(
			ctx, "Ошибка декодирования",
		)
		return GetMarketByIDRes{}, errors.Join(DECODE_ERR, err)
	}

	return GetMarketByIDRes{
		MarketID:      Reply.MarketID,
		Question:      Reply.Question,
		ConditionID:   Reply.ConditionID,
		Slug:          Reply.Slug,
		EndDate:       Reply.EndDate,
		StartDate:     Reply.StartDate,
		Fee:           Reply.Fee,
		Outcomes:      Reply.Outcomes,
		OutcomePrices: Reply.OutcomePrices,
		Active:        Reply.Active,
		Closed:        Reply.Closed,
		CreatedAt:     Reply.CreatedAt,
		UpdatedAt:     Reply.UpdatedAt,
		ClobTokensIds: Reply.ClobTokensIds,
	}, nil

}
