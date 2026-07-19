package main


import (
	"context"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"
)

type RedisConfig struct {
	Redis struct {
		Network        string `yaml:"network"`
		UnixSocket     string `yaml:"unix_socket"`
		Addr           string `yaml:"addr"`
		Password       string `yaml:"password"`
		DB             int    `yaml:"db"`
		PoolSize       int    `yaml:"pool_size"`
		WriteTimeoutMs int    `yaml:"write_timeout_ms"`
		PingTimeoutMs  int    `yaml:"ping_timeout_ms"`
	} `yaml:"redis"`
}

func LoadRedisConfig(path string) (*RedisConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := &RedisConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func RedisClient(cfg *RedisConfig) (*redis.Client, error) {
	opt := &redis.Options{
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		PoolSize:     cfg.Redis.PoolSize,
		WriteTimeout: time.Duration(cfg.Redis.WriteTimeoutMs) * time.Millisecond,
	}
	if cfg.Redis.Network == "unix" {
		opt.Network, opt.Addr = "unix", cfg.Redis.UnixSocket
	} else {
		opt.Network, opt.Addr = "tcp", cfg.Redis.Addr
	}
	rdb := redis.NewClient(opt)

	ctx, cancel := context.WithTimeout(context.Background(),
		time.Duration(cfg.Redis.PingTimeoutMs)*time.Millisecond)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		return nil, err
	}
	return rdb, nil
}

func Write(ctx context.Context, rdb *redis.Client, keyPrefix string, maxlen int64, rec *KlineRecord) error {
	key := keyPrefix + rec.Symbol
	pipe := rdb.Pipeline()
	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: key,
		ID:     "*",
		Values: map[string]interface{}{
			"symbol":     rec.Symbol,
			"start_time": rec.StartTime,
			"end_time":   rec.EndTime,
			"open":       rec.Open,
			"high":       rec.High,
			"low":        rec.Low,
			"close":      rec.Close,
			"volume":     rec.Volume,
			"quote_vol":  rec.QuoteVol,
			"trade_num":  rec.TradeNum,
			"is_closed":  rec.IsClosed,
			"event_time": rec.EventTime,
		},
	})
	pipe.XTrimMaxLenApprox(ctx, key, maxlen, 0)
	_, err := pipe.Exec(ctx)
	return err
}
