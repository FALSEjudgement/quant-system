package main


import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"gopkg.in/yaml.v3"
)

type WebsocketConfig struct {
	Binance struct {
		BaseURL             string `yaml:"base_url"`
		StreamPath          string `yaml:"stream_path"`
		KlineInterval       string `yaml:"kline_interval"`
		ReadTimeoutSec      int    `yaml:"read_timeout_sec"`
		HandshakeTimeoutSec int    `yaml:"handshake_timeout_sec"`
	} `yaml:"binance"`
	Symbols []string `yaml:"symbols"`
	Stream  struct {
		KeyPrefix string `yaml:"key_prefix"`
		Maxlen    int64  `yaml:"maxlen"`
	} `yaml:"stream"`
	Log struct {
		ErrorOnly bool   `yaml:"error_only"`
		Output    string `yaml:"output"`
	} `yaml:"log"`
}

const maxStreamsPerConn = 1024

var wsReadTimeout time.Duration

func LoadWebsocketConfig(path string) (*WebsocketConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := &WebsocketConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func Websocket(cfg *WebsocketConfig) (*websocket.Conn, error) {
	if len(cfg.Symbols) > maxStreamsPerConn {
		return nil, fmt.Errorf("symbols count %d exceeds single connection limit %d", len(cfg.Symbols), maxStreamsPerConn)
	}
	streams := make([]string, len(cfg.Symbols))
	for i, s := range cfg.Symbols {
		streams[i] = s + "@kline_" + cfg.Binance.KlineInterval
	}
	url := cfg.Binance.BaseURL + cfg.Binance.StreamPath + strings.Join(streams, "/")
	dialer := websocket.Dialer{
		HandshakeTimeout: time.Duration(cfg.Binance.HandshakeTimeoutSec) * time.Second,
	}
	conn, _, err := dialer.Dial(url, nil)
	if err != nil {
		return nil, err
	}
	wsReadTimeout = time.Duration(cfg.Binance.ReadTimeoutSec) * time.Second
	return conn, nil
}

func DataGet(conn *websocket.Conn, msg *RawKlineMsg) (msgType int, err error) {
	if err = conn.SetReadDeadline(time.Now().Add(wsReadTimeout)); err != nil {
		return 0, err
	}
	msgType, data, err := conn.ReadMessage()
	if err != nil {
		return msgType, err
	}
	if err = json.Unmarshal(data, msg); err != nil {
		return msgType, err
	}
	return msgType, nil
}
