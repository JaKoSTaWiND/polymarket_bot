package sdk_api_other

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
)

const (
	POLYGON_RPC_URL = "https://polygon-bor-rpc.publicnode.com"
	pUSDContract    = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
)

func GetBalance(
	ctx context.Context,
	Logger *slog.Logger,
	Req GetBalanceReq,
	HttpClient *http.Client,
) (GetBalanceRes, error) {
	const payload = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":%q,"data":%q},"latest"]}`
	callData := "0x70a08231" + "000000000000000000000000" + Req.WalletAddress[2:]
	body := fmt.Sprintf(payload, pUSDContract, callData)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, POLYGON_RPC_URL, strings.NewReader(body))
	if err != nil {
		return GetBalanceRes{}, errors.Join(CREATE_POLYGON_REQUEST_ERR, err)
	}

	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := HttpClient.Do(httpReq)
	Logger.DebugContext(
		ctx, "Запрос для получения баланса pUSD",
		"request", httpReq,
	)
	if err != nil {
		Logger.ErrorContext(
			ctx, "Ошибка получения баланса от Polygon",
			"error", err,
		)
		return GetBalanceRes{}, fmt.Errorf("Ошибка получения баланса от Polygon: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		Logger.ErrorContext(
			ctx, "Неверный HTTP-статус Polygon RPC",
			"http_status", resp.StatusCode,
		)
		return GetBalanceRes{}, fmt.Errorf("Неверный HTTP-статус Polygon RPC: %w", err)
	}

	var reply struct {
		Version string `json:"jsonrpc"` // Версия протокола ответа.
		ID      int    `json:"id"`      // Идентификатор запроса.
		Result  string `json:"result"`  // Исходное шестнадцатеричное значение balanceOf.
		Error   *struct {
			Code    int    `json:"code"`    // Код ошибки RPC.
			Message string `json:"message"` // Описание ошибки RPC.
		} `json:"error"` // Заполняется при ошибке RPC.
	}
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		Logger.ErrorContext(
			ctx, "Ошибка декодирования JSON ответа от Polygon RPC",
		)
		return GetBalanceRes{}, fmt.Errorf("Ошибка декодирования JSON ответа от Polygon RPC: %w", err)
	}
	if reply.Error != nil {
		Logger.ErrorContext(
			ctx, "Ошибка декодирования JSON ответа от Polygon RPC",
		)
		return GetBalanceRes{}, errors.Join(ETH_CALL_ERR, fmt.Errorf("код %d: %s", reply.Error.Code, reply.Error.Message))
	}
	if reply.Version != "2.0" {
		Logger.ErrorContext(
			ctx, "Ошибка декодирования JSON ответа от Polygon RPC",
		)
		return GetBalanceRes{}, errors.Join(JSON_RPC_VERSION_ERR, fmt.Errorf("получена версия %q", reply.Version))
	}
	if reply.ID != 1 || reply.Result == "" {
		Logger.ErrorContext(
			ctx, "Ошибка декодирования JSON ответа от Polygon RPC",
		)
		return GetBalanceRes{}, JSON_RPC_RESPONSE_ERR
	}

	return GetBalanceRes{Balance: reply.Result}, nil
}
