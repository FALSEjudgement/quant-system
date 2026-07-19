package main


import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"math"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type RawKline struct {
	StartTime int64  `json:"t"`
	EndTime   int64  `json:"T"`
	Symbol    string `json:"s"`
	Interval  string `json:"i"`
	Open      string `json:"o"`
	Close     string `json:"c"`
	High      string `json:"h"`
	Low       string `json:"l"`
	Volume    string `json:"v"`
	TradeNum  int64  `json:"n"`
	IsClosed  bool   `json:"x"`
	QuoteVol  string `json:"q"`

	LastTradeID   int64  `json:"L"`
	TakerVol      string `json:"V"`
	TakerQuoteVol string `json:"Q"`
}

type RawKlineMsg struct {
	Stream string `json:"stream"`
	Data   struct {
		EventType string   `json:"e"`
		EventTime int64    `json:"E"`
		Symbol    string   `json:"s"`
		Kline     RawKline `json:"k"`
	} `json:"data"`
}

type KlineRecord struct {
	Symbol    string
	StartTime int64
	EndTime   int64
	Open      float64
	High      float64
	Low       float64
	Close     float64
	Volume    float64
	QuoteVol  float64
	TradeNum  int64
	IsClosed  bool
	EventTime int64
}

const (
	backoffInit      = 1 * time.Second
	backoffMax       = 60 * time.Second
	reconnectPeriod  = 23 * time.Hour
	eventTimeSkewMs  = 60_000
	maxParseFailures = 5
)

func round8(x float64) float64 {
	return math.Round(x*1e8) / 1e8
}

func Clean(msg *RawKlineMsg, rec *KlineRecord, lastSeen map[string]int64) (ok bool, reason string) {
	k := &msg.Data.Kline

	if msg.Data.EventType != "kline" || k.Symbol == "" ||
		k.StartTime <= 0 || k.EndTime <= 0 ||
		k.Open == "" || k.High == "" || k.Low == "" || k.Close == "" ||
		k.Volume == "" || k.QuoteVol == "" ||
		k.Interval == "" || !strings.HasSuffix(msg.Stream, "@kline_"+k.Interval) {
		return false, "incomplete_fields"
	}

	open, err1 := strconv.ParseFloat(k.Open, 64)
	high, err2 := strconv.ParseFloat(k.High, 64)
	low, err3 := strconv.ParseFloat(k.Low, 64)
	close_, err4 := strconv.ParseFloat(k.Close, 64)
	volume, err5 := strconv.ParseFloat(k.Volume, 64)
	quoteVol, err6 := strconv.ParseFloat(k.QuoteVol, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || err6 != nil {
		return false, "invalid_number"
	}

	if low <= 0 || high <= 0 || open <= 0 || close_ <= 0 ||
		low > high || open < low || open > high || close_ < low || close_ > high {
		return false, "invalid_price_logic"
	}

	if volume < 0 || quoteVol < 0 || k.TradeNum < 0 {
		return false, "negative_volume"
	}

	if k.StartTime < lastSeen[k.Symbol] {
		return false, "stale_or_duplicate"
	}
	if skew := time.Now().UnixMilli() - msg.Data.EventTime; skew > eventTimeSkewMs || skew < -eventTimeSkewMs {
		log.Printf("[WARN] time_skew symbol=%s skew_ms=%d", k.Symbol, skew)
	}

	rec.Symbol = k.Symbol
	rec.StartTime = k.StartTime
	rec.EndTime = k.EndTime
	rec.Open = round8(open)
	rec.High = round8(high)
	rec.Low = round8(low)
	rec.Close = round8(close_)
	rec.Volume = round8(volume)
	rec.QuoteVol = round8(quoteVol)
	rec.TradeNum = k.TradeNum
	rec.IsClosed = k.IsClosed
	rec.EventTime = msg.Data.EventTime

	if k.IsClosed {
		lastSeen[k.Symbol] = k.StartTime + 1
	} else {
		lastSeen[k.Symbol] = k.StartTime
	}
	return true, ""
}

func PingLoop(conn *websocket.Conn) {
	conn.SetPingHandler(func(appData string) error {
		return conn.WriteControl(websocket.PongMessage, []byte(appData),
			time.Now().Add(5*time.Second))
	})
}

func Reconnect(reconnectCh chan struct{}, stopCh chan struct{}) {
	ticker := time.NewTicker(reconnectPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			select {
			case reconnectCh <- struct{}{}:
			default:
			}
		case <-stopCh:
			return
		}
	}
}

func Connect(wsConfPath, redisConfPath string, reconnectCh chan struct{}, stopCh chan struct{}) {
	redisCfg, err := LoadRedisConfig(redisConfPath)
	if err != nil {
		log.Fatalf("[ERROR] redis_conf err=%v", err)
	}
	rdb, err := RedisClient(redisCfg)
	if err != nil {
		log.Fatalf("[ERROR] redis_ping err=%v", err)
	}
	defer rdb.Close()

	ctx := context.Background()
	backoff := backoffInit
	logReady := false

	for {
		wsCfg, err := LoadWebsocketConfig(wsConfPath)
		if err != nil {
			log.Fatalf("[ERROR] ws_conf err=%v", err)
		}
		if !logReady {
			if out := wsCfg.Log.Output; out != "" && out != "stderr" {
				f, ferr := os.OpenFile(out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
				if ferr != nil {
					log.Printf("[ERROR] log_output err=%v", ferr)
				} else {
					log.SetOutput(f)
				}
			}
			logReady = true
		}

		conn, err := Websocket(wsCfg)
		if err != nil {
			log.Printf("[ERROR] ws_dial err=%v", err)
			select {
			case <-stopCh:
				return
			case <-time.After(backoff):
			}
			if backoff *= 2; backoff > backoffMax {
				backoff = backoffMax
			}
			continue
		}
		backoff = backoffInit
		PingLoop(conn)
		lastSeen := make(map[string]int64)
		parseFails := 0

	inner:
		for {
			var msg RawKlineMsg
			if _, err := DataGet(conn, &msg); err != nil {
				var se *json.SyntaxError
				var te *json.UnmarshalTypeError
				if errors.As(err, &se) || errors.As(err, &te) {
					log.Printf("[ERROR] json_parse err=%v", err)
					if parseFails++; parseFails < maxParseFailures {
						continue
					}
				} else {
					log.Printf("[ERROR] ws_read err=%v", err)
				}
				break inner
			}
			parseFails = 0

			select {
			case <-reconnectCh:
				break inner
			case <-stopCh:
				conn.Close()
				return
			default:
			}

			var rec KlineRecord
			if ok, reason := Clean(&msg, &rec, lastSeen); !ok {
				log.Printf("[ERROR] clean_reject symbol=%s err=%s", msg.Data.Symbol, reason)
				continue
			}
			if err := Write(ctx, rdb, wsCfg.Stream.KeyPrefix, wsCfg.Stream.Maxlen, &rec); err != nil {
				log.Printf("[ERROR] redis_write symbol=%s err=%v", rec.Symbol, err)
			}
		}
		conn.Close()

		select {
		case <-stopCh:
			return
		default:
		}
	}
}

func main() {
	wsConfPath := flag.String("wsconf", "./config/websocket.yaml", "websocket config file path")
	redisConfPath := flag.String("redisconf", "./config/redis.yaml", "redis config file path")
	flag.Parse()

	reconnectCh := make(chan struct{}, 1)
	stopCh := make(chan struct{})

	go Connect(*wsConfPath, *redisConfPath, reconnectCh, stopCh)
	go Reconnect(reconnectCh, stopCh)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	close(stopCh)
	time.Sleep(time.Second)
}
