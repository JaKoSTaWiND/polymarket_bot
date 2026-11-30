package sdk_api_other

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

)

const (
	POLYGON_RPC_URL = "https://polygon-bor-rpc.publicnode.com"
	pUSDContract = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
)

var (
	POLYGON_REQUEST_ERR = "GetBalance: "
)

func GetBalance(ctx context.Context, Req GetBalanceReq, HttpClient *http.Client) (GetBalanceRes, error) {
	const payload = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":%q,"data":%q},"latest"]}`
	callData := "0x70a08231" + "000000000000000000000000" + Req.WalletAddress[2:]
	body := fmt.Sprintf(payload, pUSDContract, callData)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, POLYGON_RPC_URL, strings.NewReader(body))
	if err != nil {
		return GetBalanceRes{}, fmt.Errorf("создание запроса Polygon RPC: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := HttpClient.Do(httpReq)
	if err != nil {
		return GetBalanceRes{}, fmt.Errorf("запрос balanceOf: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return GetBalanceRes{}, fmt.Errorf("Polygon RPC: HTTP %d", resp.StatusCode)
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
		return GetBalanceRes{}, fmt.Errorf("ответ Polygon RPC: %w", err)
	}
	if reply.Error != nil {
		return GetBalanceRes{}, fmt.Errorf("Polygon RPC (%d): %s", reply.Error.Code, reply.Error.Message)
	}
	if reply.Version != "2.0" || reply.ID != 1 || reply.Result == "" {
		return GetBalanceRes{}, fmt.Errorf("некорректный ответ Polygon RPC на eth_call")
	}

	return GetBalanceRes{Balance: reply.Result}, nil
}
