package main

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"gopkg.in/yaml.v3"
)

var (
	userDataConn *websocket.Conn
	userDataMu   sync.Mutex
	execConn     *websocket.Conn
	execMu       sync.Mutex
	privKey      ed25519.PrivateKey
)

const (
	ModeUserData = "user_data"
	ModeWsAPI    = "ws_api"
)

type AccountConfig struct {
	Binance struct {
		APIKey               string `yaml:"api_key"`
		PrivateKeyPath       string `yaml:"private_key_path"`
		PrivateKeyPassphrase string `yaml:"private_key_passphrase"`
		WsAPIURL             string `yaml:"ws_api_url"`
		RecvWindow           int64  `yaml:"recv_window"`
	} `yaml:"binance"`
	Execution struct {
		OrderType        string `yaml:"type"`
		TimeInForce      string `yaml:"time_in_force"`
		MaxSignalDelayMs int64  `yaml:"max_signal_delay_ms"`
	} `yaml:"execution"`
	Logging struct {
		Level  string `yaml:"level"`
		Format string `yaml:"format"`
	} `yaml:"logging"`
}

func LoadAccountConfig(path string) (*AccountConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read binance config: %w", err)
	}
	var cfg AccountConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse binance config: %w", err)
	}
	if cfg.Binance.APIKey == "" {
		return nil, errors.New("binance.api_key must not be empty")
	}
	if cfg.Binance.PrivateKeyPath == "" {
		return nil, errors.New("binance.private_key_path must not be empty")
	}
	if err := checkScheme(cfg.Binance.WsAPIURL, "wss"); err != nil {
		return nil, fmt.Errorf("invalid ws_api_url: %w", err)
	}
	if cfg.Execution.OrderType != "LIMIT" && cfg.Execution.OrderType != "MARKET" {
		return nil, fmt.Errorf("execution.type must be LIMIT or MARKET, got %q", cfg.Execution.OrderType)
	}
	if cfg.Execution.MaxSignalDelayMs <= 0 {
		return nil, errors.New("execution.max_signal_delay_ms must be > 0")
	}
	key, err := loadEd25519PrivateKey(cfg.Binance.PrivateKeyPath, cfg.Binance.PrivateKeyPassphrase)
	if err != nil {
		return nil, fmt.Errorf("failed to parse Ed25519 private key: %w", err)
	}
	privKey = key
	return &cfg, nil
}

func loadEd25519PrivateKey(path, passphrase string) (ed25519.PrivateKey, error) {
	pemData, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read private key file: %w", err)
	}
	block, _ := pem.Decode(pemData)
	if block == nil {
		return nil, errors.New("PEM decode failed: no valid block found")
	}
	der := block.Bytes
	if x509.IsEncryptedPEMBlock(block) {
		if passphrase == "" {
			return nil, errors.New("private key encrypted but no private_key_passphrase provided")
		}
		der, err = x509.DecryptPEMBlock(block, []byte(passphrase))
		if err != nil {
			return nil, fmt.Errorf("failed to decrypt private key: %w", err)
		}
	}
	parsed, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, fmt.Errorf("failed to parse PKCS#8 private key: %w", err)
	}
	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("private key type is not Ed25519, got %T", parsed)
	}
	return key, nil
}

func checkScheme(raw, want string) error {
	if raw == "" {
		return errors.New("URL is empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Scheme != want {
		return fmt.Errorf("scheme must be %s, got %s", want, u.Scheme)
	}
	return nil
}

func NewAccountStream(cfg *AccountConfig, mode string) (*websocket.Conn, error) {
	if mode != ModeUserData && mode != ModeWsAPI {
		return nil, fmt.Errorf("unknown connection mode: %s", mode)
	}
	conn, _, err := websocket.DefaultDialer.Dial(cfg.Binance.WsAPIURL, nil)
	if err != nil {
		return nil, fmt.Errorf("WebSocket connect failed (%s): %w", mode, err)
	}

	logonParams := map[string]string{
		"apiKey":     cfg.Binance.APIKey,
		"recvWindow": fmt.Sprintf("%d", cfg.Binance.RecvWindow),
		"timestamp":  fmt.Sprintf("%d", time.Now().UnixMilli()),
	}
	logonParams["signature"] = signParams(privKey, logonParams)
	if err := wsRequestOK(conn, "session.logon", map[string]any{
		"id": "session_logon", "method": "session.logon", "params": logonParams,
	}); err != nil {
		conn.Close()
		return nil, fmt.Errorf("session logon failed: %w", err)
	}

	if mode == ModeUserData {
		if err := wsRequestOK(conn, "userDataStream.subscribe", map[string]any{
			"id": "userDataStream_subscribe", "method": "userDataStream.subscribe",
		}); err != nil {
			conn.Close()
			return nil, fmt.Errorf("user data stream subscribe failed: %w", err)
		}
	}

	if err := conn.SetReadDeadline(time.Now().Add(70 * time.Second)); err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to set initial read deadline: %w", err)
	}
	conn.SetPingHandler(func(payload string) error {
		_ = conn.SetReadDeadline(time.Now().Add(70 * time.Second))
		if err := conn.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(5*time.Second)); err != nil && err != websocket.ErrCloseSent {
			return err
		}
		return nil
	})
	return conn, nil
}

func wsRequestOK(conn *websocket.Conn, method string, req map[string]any) error {
	payload, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("failed to serialize %s request: %w", method, err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
		return fmt.Errorf("failed to send %s request: %w", method, err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return fmt.Errorf("failed to set %s read deadline: %w", method, err)
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("failed to read %s response: %w", method, err)
	}
	var resp struct {
		Status int `json:"status"`
		Error  struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("failed to parse %s response: %w", method, err)
	}
	if resp.Status != 200 {
		return fmt.Errorf("%s rejected: code=%d msg=%s", method, resp.Error.Code, resp.Error.Msg)
	}
	return nil
}

func AccountShot(cfg *AccountConfig) (*AccountSnapshot, error) {
	userDataMu.Lock()
	conn := userDataConn
	userDataMu.Unlock()
	if conn == nil {
		newConn, err := NewAccountStream(cfg, ModeUserData)
		if err != nil {
			return nil, fmt.Errorf("failed to establish user data stream: %w", err)
		}
		userDataMu.Lock()
		userDataConn = newConn
		userDataMu.Unlock()
		conn = newConn
	}

	for {
		if err := conn.SetReadDeadline(time.Now().Add(70 * time.Second)); err != nil {
			ResetStream(ModeUserData)
			return nil, fmt.Errorf("failed to set read deadline: %w", err)
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			ResetStream(ModeUserData)
			return nil, fmt.Errorf("failed to read user data stream: %w", err)
		}

		var env struct {
			Event json.RawMessage `json:"event"`
		}
		if err := json.Unmarshal(data, &env); err != nil || len(env.Event) == 0 {
			slog.Debug("non-account event, skipping", "raw", string(data))
			continue
		}
		var head struct {
			Event string `json:"e"`
		}
		if err := json.Unmarshal(env.Event, &head); err != nil {
			slog.Debug("cannot parse event type, skipping", "err", err)
			continue
		}

		switch head.Event {
		case "outboundAccountPosition":
			var ev struct {
				EventTime int64 `json:"E"`
				Balances  []struct {
					Asset  string `json:"a"`
					Free   string `json:"f"`
					Locked string `json:"l"`
				} `json:"B"`
			}
			if err := json.Unmarshal(env.Event, &ev); err != nil {
				slog.Warn("failed to parse outboundAccountPosition", "err", err)
				continue
			}
			balances := make([]AssetBalance, 0, len(ev.Balances))
			for _, b := range ev.Balances {
				balances = append(balances, AssetBalance{Asset: b.Asset, Free: b.Free, Locked: b.Locked})
			}
			return &AccountSnapshot{EventType: "outboundAccountPosition", UpdateTime: ev.EventTime, Balances: balances}, nil
		case "balanceUpdate":
			return &AccountSnapshot{EventType: "balanceUpdate", UpdateTime: time.Now().UnixMilli(), Balances: nil}, nil
		case "executionReport":
			var ev struct {
				Symbol  string `json:"s"`
				Side    string `json:"S"`
				Status  string `json:"X"`
				OrderID int64  `json:"i"`
			}
			if err := json.Unmarshal(env.Event, &ev); err != nil {
				slog.Debug("failed to parse executionReport", "err", err)
				continue
			}
			slog.Info("order report", "symbol", ev.Symbol, "side", ev.Side, "status", ev.Status, "order_id", ev.OrderID)
			continue
		default:
			slog.Debug("ignoring unknown account event", "event", head.Event)
			continue
		}
	}
}

func RunExecutor(cfg *AccountConfig, sig *OrderSignal) error {
	orderType := sig.Type
	if orderType == "" {
		orderType = cfg.Execution.OrderType
	}
	tif := sig.TimeInForce
	if tif == "" {
		tif = cfg.Execution.TimeInForce
	}
	if orderType == "LIMIT" && sig.Price == "" {
		return fmt.Errorf("LIMIT order missing price: signal_id=%s", sig.SignalID)
	}

	params := map[string]string{
		"symbol":           sig.Symbol,
		"side":             sig.Side,
		"type":             orderType,
		"quantity":         sig.Quantity,
		"newClientOrderId": sig.SignalID,
		"recvWindow":       fmt.Sprintf("%d", cfg.Binance.RecvWindow),
		"timestamp":        fmt.Sprintf("%d", time.Now().UnixMilli()),
	}
	if orderType == "LIMIT" {
		params["price"] = sig.Price
		params["timeInForce"] = tif
	}

	payload, err := json.Marshal(map[string]any{
		"id":     sig.SignalID,
		"method": "order.place",
		"params": params,
	})
	if err != nil {
		return fmt.Errorf("failed to serialize order request: %w", err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		execMu.Lock()
		conn := execConn
		execMu.Unlock()
		if conn == nil {
			newConn, e := NewAccountStream(cfg, ModeWsAPI)
			if e != nil {
				if attempt == 0 {
					continue
				}
				return fmt.Errorf("failed to establish execution connection: %w", e)
			}
			execMu.Lock()
			execConn = newConn
			execMu.Unlock()
			conn = newConn
		}

		if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			ResetStream(ModeWsAPI)
			if attempt == 0 {
				continue
			}
			return fmt.Errorf("failed to send order request: %w", err)
		}

		if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			ResetStream(ModeWsAPI)
			return fmt.Errorf("failed to set order read deadline: %w", err)
		}
		_, data, err := conn.ReadMessage()
		if err != nil {
			slog.Error("CRITICAL order response timeout, status unknown, verify with executionReport", "signal_id", sig.SignalID, "err", err)
			ResetStream(ModeWsAPI)
			return fmt.Errorf("order response timeout: %w", err)
		}

		var resp struct {
			Status int `json:"status"`
			Result struct {
				OrderID int64 `json:"orderId"`
			} `json:"result"`
			Error struct {
				Code int    `json:"code"`
				Msg  string `json:"msg"`
			} `json:"error"`
		}
		if err := json.Unmarshal(data, &resp); err != nil {
			return fmt.Errorf("failed to parse order response: %w", err)
		}
		if resp.Status == 200 {
			slog.Info("order placed", "signal_id", sig.SignalID, "order_id", resp.Result.OrderID, "status", resp.Status)
			return nil
		}
		slog.Error("order rejected by exchange", "signal_id", sig.SignalID, "status", resp.Status, "code", resp.Error.Code, "msg", resp.Error.Msg)
		return fmt.Errorf("order rejected: code=%d msg=%s", resp.Error.Code, resp.Error.Msg)
	}
	return fmt.Errorf("order failed: write retries exhausted signal_id=%s", sig.SignalID)
}

func signParams(key ed25519.PrivateKey, params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		if k == "signature" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(params[k])
	}
	return base64.StdEncoding.EncodeToString(ed25519.Sign(key, []byte(b.String())))
}

func ResetStream(mode string) {
	switch mode {
	case ModeUserData:
		userDataMu.Lock()
		if userDataConn != nil {
			if err := userDataConn.Close(); err != nil {
				slog.Debug("closing user data stream connection", "err", err)
			}
			userDataConn = nil
		}
		userDataMu.Unlock()
	case ModeWsAPI:
		execMu.Lock()
		if execConn != nil {
			if err := execConn.Close(); err != nil {
				slog.Debug("closing execution connection", "err", err)
			}
			execConn = nil
		}
		execMu.Unlock()
	}
}
