package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type OrderSignal struct {
	SignalID    string `json:"signal_id"`
	Symbol      string `json:"symbol"`
	Side        string `json:"side"`
	Type        string `json:"type"`
	Price       string `json:"price"`
	Quantity    string `json:"quantity"`
	TimeInForce string `json:"time_in_force,omitempty"`
	Timestamp   int64  `json:"timestamp"`
}

type AssetBalance struct {
	Asset  string `json:"asset"`
	Free   string `json:"free"`
	Locked string `json:"locked"`
}

type AccountSnapshot struct {
	EventType  string
	UpdateTime int64
	Balances   []AssetBalance
}

func InitLogger(cfg *AccountConfig) {
	var level slog.Level
	switch strings.ToLower(cfg.Logging.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if strings.ToLower(cfg.Logging.Format) == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	slog.SetDefault(slog.New(handler))
}

func InitHash(acfg *AccountConfig, rcfg *RedisConfig) error {
	conn, err := NewAccountStream(acfg, ModeWsAPI)
	if err != nil {
		return fmt.Errorf("failed to establish account query connection: %w", err)
	}
	defer conn.Close()

	params := map[string]string{
		"recvWindow": fmt.Sprintf("%d", acfg.Binance.RecvWindow),
		"timestamp":  fmt.Sprintf("%d", time.Now().UnixMilli()),
	}
	payload, err := json.Marshal(map[string]any{
		"id":     fmt.Sprintf("account-status-%d", time.Now().UnixNano()),
		"method": "account.status",
		"params": params,
	})
	if err != nil {
		return fmt.Errorf("failed to serialize account query: %w", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
		return fmt.Errorf("failed to send account query: %w", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return fmt.Errorf("failed to set account query read deadline: %w", err)
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		return fmt.Errorf("failed to read account query response: %w", err)
	}

	var resp struct {
		Status int `json:"status"`
		Result struct {
			Balances []struct {
				Asset  string `json:"asset"`
				Free   string `json:"free"`
				Locked string `json:"locked"`
			} `json:"balances"`
		} `json:"result"`
		Error struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("failed to parse account query response: %w", err)
	}
	if resp.Status != 200 {
		return fmt.Errorf("account query rejected: code=%d msg=%s", resp.Error.Code, resp.Error.Msg)
	}

	balances := make([]AssetBalance, 0, len(resp.Result.Balances))
	for _, b := range resp.Result.Balances {
		balances = append(balances, AssetBalance{Asset: b.Asset, Free: b.Free, Locked: b.Locked})
	}
	snap := &AccountSnapshot{EventType: "init", UpdateTime: time.Now().UnixMilli(), Balances: balances}
	if err := WriteAccount(rcfg, snap); err != nil {
		return fmt.Errorf("failed to write account baseline: %w", err)
	}
	return nil
}

func Account(ctx context.Context, acfg *AccountConfig, rcfg *RedisConfig, wg *sync.WaitGroup) {
	defer wg.Done()

	if !retryInitHash(ctx, acfg, rcfg) {
		return
	}

	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		snap, err := AccountShot(acfg)
		if err != nil {
			slog.Warn("failed to read account event, backoff reconnect", "err", err, "backoff", backoff.String())
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = time.Second

		if snap.EventType == "balanceUpdate" {
			slog.Info("received balanceUpdate, triggering full sync")
			if !retryInitHash(ctx, acfg, rcfg) {
				return
			}
			continue
		}
		if err := WriteAccount(rcfg, snap); err != nil {
			slog.Error("write account incremental failed, triggering full sync", "err", err)
			if !retryInitHash(ctx, acfg, rcfg) {
				return
			}
		}
	}
}

func Signal(ctx context.Context, acfg *AccountConfig, rcfg *RedisConfig, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		sig, err := SubSignal(ctx, rcfg)
		if errors.Is(err, context.Canceled) {
			return
		}
		if err != nil {
			slog.Warn("failed to receive signal, skipping", "err", err)
			if !sleepCtx(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		delay := time.Now().UnixMilli() - sig.Timestamp
		if delay > acfg.Execution.MaxSignalDelayMs {
			slog.Warn("signal expired, discarding and triggering full sync", "signal_id", sig.SignalID, "delay_ms", delay)
			if err := InitHash(acfg, rcfg); err != nil {
				slog.Error("expired signal triggered account sync failed", "signal_id", sig.SignalID, "err", err)
			}
			continue
		}
		if err := RunExecutor(acfg, sig); err != nil {
			slog.Error("signal execution failed", "signal_id", sig.SignalID, "err", err)
		}
	}
}

func Watchdog(ctx context.Context, acfg *AccountConfig, rcfg *RedisConfig, wg *sync.WaitGroup) {
	defer wg.Done()

	liveness := time.NewTicker(10 * time.Second)
	defer liveness.Stop()
	reconnect := time.NewTicker(23 * time.Hour)
	defer reconnect.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-liveness.C:
			if client, err := NewRedisClient(rcfg); err == nil {
				pctx, cancel := context.WithTimeout(ctx, time.Second)
				if err := client.Ping(pctx).Err(); err != nil {
					slog.Warn("Redis PING failed (pool will self-heal)", "err", err)
				}
				cancel()
			}
		case <-reconnect.C:
			slog.Info("23h proactive reconnect to avoid exchange forced disconnect")
			ResetStream(ModeUserData)
			ResetStream(ModeWsAPI)
		}
	}
}

func retryInitHash(ctx context.Context, acfg *AccountConfig, rcfg *RedisConfig) bool {
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return false
		default:
		}
		if err := InitHash(acfg, rcfg); err != nil {
			slog.Warn("account baseline sync failed, backoff retry", "err", err, "backoff", backoff.String())
			if !sleepCtx(ctx, backoff) {
				return false
			}
			backoff = nextBackoff(backoff)
			continue
		}
		slog.Info("account baseline sync complete")
		return true
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > 30*time.Second {
		return 30 * time.Second
	}
	return d
}

func main() {
	binPath := flag.String("binance", "binance.yaml", "Binance config file path")
	redisPath := flag.String("redis", "redis.yaml", "Redis config file path")
	flag.Parse()

	acfg, err := LoadAccountConfig(*binPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to load binance config:", err)
		os.Exit(1)
	}
	rcfg, err := LoadRedisConfig(*redisPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to load redis config:", err)
		os.Exit(1)
	}

	InitLogger(acfg)

	if _, err := NewRedisClient(rcfg); err != nil {
		slog.Error("Redis warmup failed, exiting", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)

	var wg sync.WaitGroup
	wg.Add(3)
	go Account(ctx, acfg, rcfg, &wg)
	go Signal(ctx, acfg, rcfg, &wg)
	go Watchdog(ctx, acfg, rcfg, &wg)

	slog.Info("execution layer started")
	<-ctx.Done()

	slog.Info("shutdown signal received, starting graceful shutdown")
	stop()
	ResetStream(ModeUserData)
	ResetStream(ModeWsAPI)
	signalSubMu.Lock()
	if signalSub != nil {
		if err := signalSub.Close(); err != nil {
			slog.Debug("closing signal subscription", "err", err)
		}
	}
	signalSubMu.Unlock()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		slog.Info("all goroutines exited")
	case <-time.After(10 * time.Second):
		slog.Warn("goroutine exit timeout, forcing shutdown")
	}

	if redisClient != nil {
		if err := redisClient.Close(); err != nil {
			slog.Warn("failed to close Redis client", "err", err)
		}
	}
	slog.Info("execution layer stopped")
}
