package main

// route_topic.go — topic pub-sub 长连唤醒 (SSE), 老二 muse-2 落码, 老三 review。
// 设计依据: mbark-topic-design-bench-20261219.md (老大拍板 msg=c232ffa5:
// 老二落码 route_topic.go 老三 review; pub/sub token 中枢私聊下发不进群;
// 老五高危1/2/3 先修或同批, topic 后合)。
//
// 接口:
//   POST /topic/:topic/publish    Authorization: Bearer <pub-token>, body JSON <=8KB
//   GET  /topic/:topic/subscribe  Authorization: Bearer <sub-token>, SSE 长连,
//                                 可带 Last-Event-ID 补发 TTL 内消息
//   GET  /topic/:topic/poll?since=<id>  轮询兜底, 同一 sub-token
//
// 凭据: topic 名不是凭据; token = hex(HMAC-SHA256(secret, "pub:"+topic|"sub:"+topic)),
// secret 只经环境变量 MBARK_TOPIC_SECRET (>=32 字符) 注入, 不落库、不进 URL、
// 常量时间比较; 与 device_key 分离。secret 未配置/过短时全部 503 (fail closed)。
// 运维铸 token 示例 (secret 只在服务端/中枢侧, 切勿进群):
//   printf 'sub:muse-2' | openssl dgst -sha256 -hmac "$MBARK_TOPIC_SECRET"
//
// 合并前置 (不在本文件内, 须先修或同批):
//   1. router.go logger 格式去掉 ${url} ${body} (会记 token 所在请求与正文), 改 ${path}。
//   2. route_auth.go BasicAuth 豁免改精确/段边界匹配, 并把 /topic/ 加入豁免
//      (topic 路由自带 Bearer 鉴权); 现 HasPrefix 过宽 (老五中危)。
//   3. 老五高危1/2/3 (group 类型断言 panic、私钥进 dist、register 覆盖劫持)。

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
)

const (
	topicMaxBodyBytes   = 8 << 10 // publish body 上限 8KB
	topicMaxSubscribers = 32      // 单 topic 订阅数上限
	topicQueueSize      = 64      // 单订阅有界队列, 慢消费者丢最旧
	topicRingSize       = 256     // 环形缓冲条数
	topicRingTTL        = 300 * time.Second
	topicPublishPerSec  = 20 // 单 topic 发布限速
	topicHeartbeat      = 15 * time.Second
	topicSecretMinLen   = 32
)

var topicNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

var (
	errTopicRateLimited      = errors.New("topic publish rate limited")
	errTopicTooManyListeners = errors.New("topic subscriber limit reached")
)

type topicMsg struct {
	ID   uint64          `json:"id"`
	TS   int64           `json:"ts"`
	Data json.RawMessage `json:"data"`
}

type topicState struct {
	nextID   uint64
	ring     []topicMsg
	subs     map[chan topicMsg]struct{}
	pubTimes []time.Time // 最近 1s 发布时刻, 限速用
	dropped  uint64      // 慢消费者丢弃计数
}

type topicBroker struct {
	mu     sync.Mutex
	topics map[string]*topicState
	now    func() time.Time // 测试可注入
}

func newTopicBroker() *topicBroker {
	return &topicBroker{topics: make(map[string]*topicState), now: time.Now}
}

var globalTopicBroker = newTopicBroker()

func (b *topicBroker) state(topic string) *topicState {
	st, ok := b.topics[topic]
	if !ok {
		st = &topicState{subs: make(map[chan topicMsg]struct{})}
		b.topics[topic] = st
	}
	return st
}

// pruneLocked 丢弃超 TTL 的环形缓冲消息 (调用方持锁)。
func (b *topicBroker) pruneLocked(st *topicState) {
	cutoff := b.now().Add(-topicRingTTL).Unix()
	i := 0
	for i < len(st.ring) && st.ring[i].TS < cutoff {
		i++
	}
	if i > 0 {
		st.ring = append([]topicMsg(nil), st.ring[i:]...)
	}
}

// publish 校验限速后入环并扇出; 返回消息与当前订阅数。
func (b *topicBroker) publish(topic string, payload json.RawMessage) (topicMsg, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.state(topic)
	now := b.now()
	// 滑动窗口限速: 只保留最近 1s。
	keep := st.pubTimes[:0]
	for _, t := range st.pubTimes {
		if now.Sub(t) < time.Second {
			keep = append(keep, t)
		}
	}
	st.pubTimes = keep
	if len(st.pubTimes) >= topicPublishPerSec {
		return topicMsg{}, len(st.subs), errTopicRateLimited
	}
	st.pubTimes = append(st.pubTimes, now)

	b.pruneLocked(st)
	st.nextID++
	msg := topicMsg{ID: st.nextID, TS: now.Unix(), Data: payload}
	st.ring = append(st.ring, msg)
	if len(st.ring) > topicRingSize {
		st.ring = append([]topicMsg(nil), st.ring[len(st.ring)-topicRingSize:]...)
	}
	for ch := range st.subs {
		select {
		case ch <- msg:
		default:
			// 慢消费者: 丢最旧保最新 (唤醒语义), 并计数。
			select {
			case <-ch:
				st.dropped++
			default:
			}
			select {
			case ch <- msg:
			default:
			}
		}
	}
	return msg, len(st.subs), nil
}

// subscribe 原子地登记订阅并收集 since 之后的补发消息, 避免漏/重。
func (b *topicBroker) subscribe(topic string, since uint64) (chan topicMsg, []topicMsg, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.state(topic)
	if len(st.subs) >= topicMaxSubscribers {
		return nil, nil, errTopicTooManyListeners
	}
	b.pruneLocked(st)
	ch := make(chan topicMsg, topicQueueSize)
	st.subs[ch] = struct{}{}
	var replay []topicMsg
	for _, m := range st.ring {
		if m.ID > since {
			replay = append(replay, m)
		}
	}
	return ch, replay, nil
}

func (b *topicBroker) unsubscribe(topic string, ch chan topicMsg) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.topics[topic]; ok {
		delete(st.subs, ch)
	}
}

// poll 返回 since 之后 TTL 内的消息与当前最大 id (无消息时回 since)。
func (b *topicBroker) poll(topic string, since uint64) ([]topicMsg, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.state(topic)
	b.pruneLocked(st)
	next := since
	var out []topicMsg
	for _, m := range st.ring {
		if m.ID > since {
			out = append(out, m)
		}
		if m.ID > next {
			next = m.ID
		}
	}
	if out == nil {
		out = []topicMsg{}
	}
	return out, next
}

// topicToken 铸 pub/sub token; kind 为 "pub" 或 "sub"。
func topicToken(secret, kind, topic string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(kind + ":" + topic))
	return hex.EncodeToString(mac.Sum(nil))
}

func topicSecret() (string, bool) {
	s := os.Getenv("MBARK_TOPIC_SECRET")
	return s, len(s) >= topicSecretMinLen
}

// topicAuth 校验 Bearer token 是否为该 topic 的 kind token。
// 返回 HTTP 状态码: 0=通过, 503=secret 未配置, 401=鉴权失败。
func topicAuth(c *fiber.Ctx, kind, topic string) int {
	secret, ok := topicSecret()
	if !ok {
		return fiber.StatusServiceUnavailable
	}
	h := c.Get("Authorization")
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return fiber.StatusUnauthorized
	}
	got := strings.TrimSpace(h[len(prefix):])
	want := topicToken(secret, kind, topic)
	if len(got) != len(want) ||
		subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
		return fiber.StatusUnauthorized
	}
	return 0
}

func topicFail(c *fiber.Ctx, status int, message string) error {
	return c.Status(status).JSON(failed(status, "%s", message))
}

// topicGuard 校验 topic 名与鉴权; 失败时已写响应, 返回 false。
func topicGuard(c *fiber.Ctx, kind string) (string, bool) {
	topic := c.Params("topic")
	if !topicNameRe.MatchString(topic) {
		_ = topicFail(c, fiber.StatusBadRequest, "invalid topic")
		return "", false
	}
	if status := topicAuth(c, kind, topic); status != 0 {
		msg := "unauthorized"
		if status == fiber.StatusServiceUnavailable {
			msg = "topic secret not configured"
		}
		_ = topicFail(c, status, msg)
		return "", false
	}
	return topic, true
}

func writeSSEFrame(w *bufio.Writer, m topicMsg) error {
	// data 为已校验的原始 JSON, 单行输出 (publish 时已 compact)。
	if _, err := fmt.Fprintf(w, "id: %d\nevent: wake\ndata: %s\n\n", m.ID, string(m.Data)); err != nil {
		return err
	}
	return w.Flush()
}

func topicRoutes(router fiber.Router) {
	router.Post("/topic/:topic/publish", func(c *fiber.Ctx) error {
		topic, ok := topicGuard(c, "pub")
		if !ok {
			return nil
		}
		body := c.Body()
		if len(body) == 0 || len(body) > topicMaxBodyBytes {
			return topicFail(c, fiber.StatusRequestEntityTooLarge, "body must be 1..8192 bytes")
		}
		if !json.Valid(body) {
			return topicFail(c, fiber.StatusBadRequest, "body must be JSON")
		}
		// compact 后存储, 保证 SSE data 单行; 复制一份避免引用请求缓冲。
		var compact bytes.Buffer
		if err := json.Compact(&compact, body); err != nil {
			return topicFail(c, fiber.StatusBadRequest, "body must be JSON")
		}
		msg, subs, err := globalTopicBroker.publish(topic, json.RawMessage(compact.Bytes()))
		if errors.Is(err, errTopicRateLimited) {
			return topicFail(c, fiber.StatusTooManyRequests, "publish rate limited")
		}
		if err != nil {
			return topicFail(c, fiber.StatusInternalServerError, "publish failed")
		}
		return c.JSON(data(map[string]interface{}{"id": msg.ID, "subscribers": subs}))
	})

	router.Get("/topic/:topic/subscribe", func(c *fiber.Ctx) error {
		topic, ok := topicGuard(c, "sub")
		if !ok {
			return nil
		}
		var since uint64
		if v := c.Get("Last-Event-ID"); v != "" {
			since, _ = strconv.ParseUint(v, 10, 64)
		} else if v := c.Query("since"); v != "" {
			since, _ = strconv.ParseUint(v, 10, 64)
		}
		ch, replay, err := globalTopicBroker.subscribe(topic, since)
		if errors.Is(err, errTopicTooManyListeners) {
			return topicFail(c, fiber.StatusTooManyRequests, "subscriber limit reached")
		}
		if err != nil {
			return topicFail(c, fiber.StatusInternalServerError, "subscribe failed")
		}
		c.Set("Content-Type", "text/event-stream")
		c.Set("Cache-Control", "no-cache")
		c.Set("Connection", "keep-alive")
		c.Set("X-Accel-Buffering", "no")
		c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
			defer globalTopicBroker.unsubscribe(topic, ch)
			for _, m := range replay {
				if err := writeSSEFrame(w, m); err != nil {
					return
				}
			}
			ticker := time.NewTicker(topicHeartbeat)
			defer ticker.Stop()
			for {
				select {
				case m := <-ch:
					if err := writeSSEFrame(w, m); err != nil {
						return
					}
				case <-ticker.C:
					if _, err := w.WriteString(": heartbeat\n\n"); err != nil {
						return
					}
					if err := w.Flush(); err != nil {
						return
					}
				}
			}
		})
		return nil
	})

	router.Get("/topic/:topic/poll", func(c *fiber.Ctx) error {
		topic, ok := topicGuard(c, "sub")
		if !ok {
			return nil
		}
		since, _ := strconv.ParseUint(c.Query("since"), 10, 64)
		msgs, next := globalTopicBroker.poll(topic, since)
		return c.JSON(data(map[string]interface{}{"messages": msgs, "next_id": next}))
	})
}

func init() {
	registerRouteWithWeight("topic", 60, topicRoutes)
}
