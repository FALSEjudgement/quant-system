package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"
)

var (
	redisClient *redis.Client
	redisOnce   sync.Once
	signalSub   *redis.PubSub
	signalSubMu sync.Mutex
)

var ErrInvalidSignal = errors.New("invalid signal")

type RedisConfig struct {
	Redis struct {
		Network        string `yaml:"network"`
		SocketPath     string `yaml:"socket_path"`
		Password       string `yaml:"password"`
		DB             int    `yaml:"db"`
		PoolSize       int    `yaml:"pool_size"`
		MinIdleConns   int    `yaml:"min_idle_conns"`
		DialTimeoutMs  int    `yaml:"dial_timeout_ms"`
		ReadTimeoutMs  int    `yaml:"read_timeout_ms"`
		WriteTimeoutMs int    `yaml:"write_timeout_ms"`
	} `yaml:"redis"`
	Keys struct {
		SignalStreamKey string `yaml:"signal_stream_key"`
		AccountHashKey  string `yaml:"account_hash_key"`
		SignalChannel   string `yaml:"signal_channel"`
	} `yaml:"keys"`
}

func LoadRedisConfig(path string) (*RedisConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read redis config: %w", err)
	}
	var cfg RedisConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse redis config: %w", err)
	}
	if cfg.Redis.Network != "unix" {
		return nil, fmt.Errorf("redis.network must be unix, got %q", cfg.Redis.Network)
	}
	if cfg.Redis.SocketPath == "" {
		return nil, errors.New("redis.socket_path must not be empty")
	}
	k := cfg.Keys
	if k.SignalStreamKey == "" || k.AccountHashKey == "" || k.SignalChannel == "" {
		return nil, errors.New("signal_stream_key / account_hash_key / signal_channel must not be empty")
	}
	if k.SignalStreamKey == k.AccountHashKey || k.AccountHashKey == k.SignalChannel || k.SignalStreamKey == k.SignalChannel {
		return nil, errors.New("the three key/channel names must be distinct")
	}
	return &cfg, nil
}

func NewRedisClient(cfg *RedisConfig) (*redis.Client, error) {
	var initErr error
	redisOnce.Do(func() {
		client := redis.NewClient(&redis.Options{
			Network:      cfg.Redis.Network,
			Addr:         cfg.Redis.SocketPath,
			Password:     cfg.Redis.Password,
			DB:           cfg.Redis.DB,
			PoolSize:     cfg.Redis.PoolSize,
			MinIdleConns: cfg.Redis.MinIdleConns,
			DialTimeout:  time.Duration(cfg.Redis.DialTimeoutMs) * time.Millisecond,
			ReadTimeout:  time.Duration(cfg.Redis.ReadTimeoutMs) * time.Millisecond,
			WriteTimeout: time.Duration(cfg.Redis.WriteTimeoutMs) * time.Millisecond,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := client.Ping(ctx).Err(); err != nil {
			initErr = fmt.Errorf("Redis PING failed: %w", err)
			return
		}
		redisClient = client
	})
	if initErr != nil {
		return nil, initErr
	}
	if redisClient == nil {
		return nil, errors.New("Redis client not initialized")
	}
	return redisClient, nil
}

func WriteAccount(cfg *RedisConfig, snap *AccountSnapshot) error {
	client, err := NewRedisClient(cfg)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	key := cfg.Keys.AccountHashKey

	switch snap.EventType {
	case "init":
		pipe := client.TxPipeline()
		pipe.Del(ctx, key)
		for _, b := range snap.Balances {
			val, err := marshalBalance(b)
			if err != nil {
				return err
			}
			pipe.HSet(ctx, key, b.Asset, val)
		}
		pipe.HSet(ctx, key, "update_time", fmt.Sprintf("%d", snap.UpdateTime))
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("failed to write account full baseline: %w", err)
		}
	case "outboundAccountPosition":
		pipe := client.Pipeline()
		for _, b := range snap.Balances {
			val, err := marshalBalance(b)
			if err != nil {
				return err
			}
			pipe.HSet(ctx, key, b.Asset, val)
		}
		pipe.HSet(ctx, key, "update_time", fmt.Sprintf("%d", snap.UpdateTime))
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("failed to write account incremental: %w", err)
		}
	case "balanceUpdate":
		return errors.New("balanceUpdate not accepted directly, trigger InitHash full sync")
	default:
		return fmt.Errorf("unknown snapshot type: %s", snap.EventType)
	}
	return nil
}

func marshalBalance(b AssetBalance) (string, error) {
	val, err := json.Marshal(struct {
		Free   string `json:"free"`
		Locked string `json:"locked"`
	}{b.Free, b.Locked})
	if err != nil {
		return "", fmt.Errorf("failed to serialize balance: %w", err)
	}
	return string(val), nil
}

func SubSignal(ctx context.Context, cfg *RedisConfig) (*OrderSignal, error) {
	signalSubMu.Lock()
	if signalSub == nil {
		client, err := NewRedisClient(cfg)
		if err != nil {
			signalSubMu.Unlock()
			return nil, err
		}
		sub := client.Subscribe(ctx, cfg.Keys.SignalChannel)
		if _, err := sub.Receive(ctx); err != nil {
			signalSubMu.Unlock()
			return nil, fmt.Errorf("failed to subscribe to signal channel: %w", err)
		}
		signalSub = sub
	}
	sub := signalSub
	signalSubMu.Unlock()

	msg, err := sub.ReceiveMessage(ctx)
	if err != nil {
		return nil, err
	}

	var sig OrderSignal
	if err := json.Unmarshal([]byte(msg.Payload), &sig); err != nil {
		slog.Error("signal deserialization failed", "payload", msg.Payload, "err", err)
		return nil, ErrInvalidSignal
	}
	if sig.SignalID == "" || sig.Symbol == "" || sig.Quantity == "" || sig.Timestamp == 0 {
		slog.Error("signal missing required fields", "payload", msg.Payload)
		return nil, ErrInvalidSignal
	}
	if sig.Side != "BUY" && sig.Side != "SELL" {
		slog.Error("invalid signal side", "side", sig.Side, "signal_id", sig.SignalID)
		return nil, ErrInvalidSignal
	}
	if sig.Type != "" && sig.Type != "LIMIT" && sig.Type != "MARKET" {
		slog.Error("invalid signal type", "type", sig.Type, "signal_id", sig.SignalID)
		return nil, ErrInvalidSignal
	}
	if sig.Type == "LIMIT" && sig.Price == "" {
		slog.Error("LIMIT signal missing price", "signal_id", sig.SignalID)
		return nil, ErrInvalidSignal
	}
	return &sig, nil
}
