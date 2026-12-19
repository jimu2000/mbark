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
	"crypto/rand"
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
	"sync/atomic"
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
	topicMaxTopics      = 1024         // 全局 topic 数上限, 防状态无限增长
	topicMaxGlobalSubs  = 512          // 全局 SSE 连接上限
	topicMaxSSEDuration = time.Hour    // 单 SSE 连接最长寿命, 到期客户端带 Last-Event-ID 重连
	topicIdleGC         = topicRingTTL // 空 topic 超过此闲置即回收
)

var topicNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

var (
	errTopicRateLimited      = errors.New("topic publish rate limited")
	errTopicTooManyListeners = errors.New("topic subscriber limit reached")
	errTopicTooManyTopics    = errors.New("topic limit reached")
	errTopicBadCursor        = errors.New("invalid cursor")
	errTopicCursorExpired    = errors.New("cursor expired")
	errTopicIDExhausted      = errors.New("topic message ID exhausted")
)

// 槽位与 acquire/release 计数归 broker 实例所有 (双审 v2.5.9 共识):
// 测试构造独立 broker 断言自己的计数, 不受全局并发活动污染。

type topicMsg struct {
	ID   uint64          `json:"id"`
	Gen  string          `json:"generation"`
	TS   int64           `json:"ts"`
	Data json.RawMessage `json:"data"`
}

type topicState struct {
	gen      string // 生命周期标识, topic 重建后变化, 防游标跨生命周期复用
	nextID   uint64
	ring     []topicMsg
	subs     map[chan topicMsg]struct{}
	pubTimes []time.Time // 最近 1s 发布时刻, 限速用
	dropped  uint64      // 慢消费者丢弃计数
	lastSeen time.Time   // 最近活动, 空 topic 回收用
}

type topicBroker struct {
	mu       sync.Mutex
	topics   map[string]*topicState
	now      func() time.Time          // 测试可注入
	randRead func([]byte) (int, error) // 实例注入, 故障测试只改本 broker (双审 v2.5.4 GPT)
	slots    chan struct{}             // SSE 全局槽位 (实例级)
	acquired atomic.Int64
	released atomic.Int64
}

// topicCursor 游标 = generation:id; present=false 表示无游标(新订阅)。
type topicCursor struct {
	gen     string
	id      uint64
	present bool
}

func (cur topicCursor) String() string {
	if !cur.present {
		return ""
	}
	return cur.gen + ":" + strconv.FormatUint(cur.id, 10)
}

// newTopicGeneration 生成 128-bit 随机 generation; rand 失败直接报错拒绝建
// topic (fail closed), 不降级时间戳 (可预测且长度不定, 双审 v2.5.2 共识)。
func newTopicGeneration(randRead func([]byte) (int, error)) (string, error) {
	if randRead == nil {
		randRead = rand.Read
	}
	var buf [16]byte
	if n, err := randRead(buf[:]); err != nil || n != len(buf) {
		if err == nil {
			err = fmt.Errorf("short read %d/%d", n, len(buf))
		}
		return "", fmt.Errorf("generate topic generation: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}

// topicStreamState CAS 三态: 0=PENDING 1=STARTED 2=TIMED_OUT。watchdog 与
// 流回调竞争启动权, 只有一个 CAS 成功; Load/Store 非状态转换, 存在 watchdog
// 已释放槽位而流仍启动的竞态, 可击穿全局上限 (双审 v2.5.2 共识)。
type topicStreamState int32

const (
	topicStreamPending  topicStreamState = 0
	topicStreamStarted  topicStreamState = 1
	topicStreamTimedOut topicStreamState = 2
)

func (s *topicStreamState) claimStart() bool {
	return atomic.CompareAndSwapInt32((*int32)(s), int32(topicStreamPending), int32(topicStreamStarted))
}

func (s *topicStreamState) claimTimeout() bool {
	return atomic.CompareAndSwapInt32((*int32)(s), int32(topicStreamPending), int32(topicStreamTimedOut))
}

// topicStreamLease 统一 SSE 生命周期: watchdog 超时与流回调竞争启动权,
// cleanup (退订+释放槽位) 经 sync.Once 恰好执行一次 (双审 v2.5.4 共识)。
type topicStreamLease struct {
	state   topicStreamState
	once    sync.Once
	cleanup func()
}

func (l *topicStreamLease) claimStart() bool { return l.state.claimStart() }

func (l *topicStreamLease) timeout() bool {
	if !l.state.claimTimeout() {
		return false
	}
	l.finish()
	return true
}

func (l *topicStreamLease) finish() {
	l.once.Do(func() {
		if l.cleanup != nil {
			l.cleanup()
		}
	})
}

func newTopicBroker() *topicBroker {
	return &topicBroker{topics: make(map[string]*topicState), now: time.Now, randRead: rand.Read, slots: make(chan struct{}, topicMaxGlobalSubs)}
}

var globalTopicBroker = newTopicBroker()

// gcLocked 回收无订阅者且闲置超 TTL 的 topic 状态 (调用方持锁)。
func (b *topicBroker) gcLocked() {
	cutoff := b.now().Add(-topicIdleGC)
	for name, st := range b.topics {
		b.pruneLocked(st)
		if len(st.subs) == 0 && st.lastSeen.Before(cutoff) {
			delete(b.topics, name)
		}
	}
}

// state 取或建 topic 状态; 新建超全局上限返回 errTopicTooManyTopics。
func (b *topicBroker) state(topic string) (*topicState, error) {
	st, ok := b.topics[topic]
	if !ok {
		b.gcLocked()
		if len(b.topics) >= topicMaxTopics {
			return nil, errTopicTooManyTopics
		}
		gen, err := newTopicGeneration(b.randRead)
		if err != nil {
			return nil, err
		}
		st = &topicState{gen: gen, subs: make(map[chan topicMsg]struct{})}
		b.topics[topic] = st
	}
	st.lastSeen = b.now()
	return st, nil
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
	st, err := b.state(topic)
	if err != nil {
		return topicMsg{}, 0, err
	}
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
	if st.nextID == ^uint64(0) {
		// 同 generation 内 ID 回绕会重用, 拒绝发布 (双审 v2.5.2 GPT)。
		return topicMsg{}, len(st.subs), errTopicIDExhausted
	}
	st.nextID++
	msg := topicMsg{ID: st.nextID, Gen: st.gen, TS: now.Unix(), Data: payload}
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

// validateCursorLocked 校验游标属于当前生命周期且未过期 (调用方持锁, 已 prune)。
// 过期 = since 之后已有消息被环形缓冲裁剪, 续传会静默漏消息, 须显式报错让客户端 resync。
func validateCursorLocked(st *topicState, cur topicCursor) error {
	if !cur.present {
		return nil
	}
	if cur.gen != st.gen || cur.id > st.nextID {
		return errTopicBadCursor
	}
	// gen:0 同样受过期检查 (id=0 表示一条没收到, ring 已裁剪即漏消息);
	// ring 空但 nextID 已推进 = 消息全被 TTL 清掉, 同样 410 (双审 v2.5.2 共识)。
	if len(st.ring) > 0 {
		oldest := st.ring[0].ID
		if oldest > 0 && cur.id < oldest-1 {
			return errTopicCursorExpired
		}
	} else if cur.id < st.nextID {
		return errTopicCursorExpired
	}
	return nil
}

// subscribe 原子地登记订阅并收集 since 之后的补发消息, 避免漏/重。
func (b *topicBroker) subscribe(topic string, cur topicCursor) (chan topicMsg, []topicMsg, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.topics[topic]; ok {
		b.pruneLocked(st)
		if err := validateCursorLocked(st, cur); err != nil {
			return nil, nil, err
		}
	} else if cur.present {
		return nil, nil, errTopicBadCursor
	}
	st, err := b.state(topic)
	if err != nil {
		return nil, nil, err
	}
	if len(st.subs) >= topicMaxSubscribers {
		return nil, nil, errTopicTooManyListeners
	}
	ch := make(chan topicMsg, topicQueueSize)
	st.subs[ch] = struct{}{}
	var replay []topicMsg
	for _, m := range st.ring {
		if m.ID > cur.id {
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
		st.lastSeen = b.now()
		b.pruneLocked(st)
		if len(st.subs) == 0 && len(st.ring) == 0 {
			delete(b.topics, topic)
		}
	}
}

// poll 返回游标之后 TTL 内的消息与新游标 (无消息时回原游标; 无游标且无消息回空)。
func (b *topicBroker) poll(topic string, cur topicCursor) ([]topicMsg, topicCursor, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st, ok := b.topics[topic]
	if !ok {
		if cur.present {
			return nil, cur, errTopicBadCursor
		}
		return []topicMsg{}, topicCursor{}, nil
	}
	b.pruneLocked(st)
	if err := validateCursorLocked(st, cur); err != nil {
		return nil, cur, err
	}
	st.lastSeen = b.now()
	next := topicCursor{gen: st.gen, id: cur.id, present: true}
	var out []topicMsg
	for _, m := range st.ring {
		if m.ID > cur.id {
			out = append(out, m)
		}
		if m.ID > next.id {
			next.id = m.ID
		}
	}
	if out == nil {
		out = []topicMsg{}
	}
	return out, next, nil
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
	if _, err := fmt.Fprintf(w, "id: %s:%d\nevent: wake\ndata: %s\n\n", m.Gen, m.ID, string(m.Data)); err != nil {
		return err
	}
	return w.Flush()
}

// parseCursor 严格解析游标 generation:id: 空=无游标; 纯数字旧游标拒绝
// (无法区分生命周期); generation 须 32 位小写 hex (128-bit), id 须纯 ASCII 数字
// (拒 +1/负数/空格/溢出, 不静默回退全量重放)。
func parseCursor(v string) (topicCursor, error) {
	if v == "" {
		return topicCursor{}, nil
	}
	gen, idStr, ok := strings.Cut(v, ":")
	if !ok || len(gen) != 32 || idStr == "" || len(idStr) > 20 {
		return topicCursor{}, errTopicBadCursor
	}
	for i := 0; i < len(gen); i++ {
		c := gen[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return topicCursor{}, errTopicBadCursor
		}
	}
	for i := 0; i < len(idStr); i++ {
		if idStr[i] < '0' || idStr[i] > '9' {
			return topicCursor{}, errTopicBadCursor
		}
	}
	n, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		return topicCursor{}, errTopicBadCursor
	}
	return topicCursor{gen: gen, id: n, present: true}, nil
}

func topicRoutes(router fiber.Router) { topicRoutesWithBroker(router, globalTopicBroker) }

// topicRoutesWithBroker 路由绑定指定 broker 实例 (生产用全局单例, 测试注入独立实例)。
func topicRoutesWithBroker(router fiber.Router, broker *topicBroker) {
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
		msg, subs, err := broker.publish(topic, json.RawMessage(compact.Bytes()))
		if errors.Is(err, errTopicTooManyTopics) {
			return topicFail(c, fiber.StatusTooManyRequests, "topic limit reached")
		}
		if errors.Is(err, errTopicIDExhausted) {
			return topicFail(c, fiber.StatusInsufficientStorage, "topic message ID exhausted")
		}
		if errors.Is(err, errTopicRateLimited) {
			return topicFail(c, fiber.StatusTooManyRequests, "publish rate limited")
		}
		if err != nil {
			return topicFail(c, fiber.StatusInternalServerError, "publish failed")
		}
		return c.JSON(data(map[string]interface{}{"id": msg.ID, "cursor": msg.Gen + ":" + strconv.FormatUint(msg.ID, 10), "subscribers": subs}))
	})

	router.Get("/topic/:topic/subscribe", func(c *fiber.Ctx) error {
		topic, ok := topicGuard(c, "sub")
		if !ok {
			return nil
		}
		cursor := c.Get("Last-Event-ID")
		fromHeader := cursor != ""
		if cursor == "" {
			cursor = c.Query("since")
		}
		since, err := parseCursor(cursor)
		if err != nil {
			if fromHeader {
				return topicFail(c, fiber.StatusBadRequest, "invalid Last-Event-ID")
			}
			return topicFail(c, fiber.StatusBadRequest, "invalid since")
		}
		select {
		case broker.slots <- struct{}{}:
			broker.acquired.Add(1)
		default:
			return topicFail(c, fiber.StatusTooManyRequests, "global subscriber limit reached")
		}
		// 槽位释放必须恰好一次且不依赖流回调一定执行: sync.Once 防重复释放
		// (Gemini 补丁的 bool 非原子), 看门狗在回调迟迟未启动时回收槽位+订阅,
		// 防全局槽位永久泄漏打满 512 后全站 429。
		var slotOnce sync.Once
		releaseSlot := func() {
			slotOnce.Do(func() { <-broker.slots; broker.released.Add(1) })
		}
		ch, replay, err := broker.subscribe(topic, since)
		if err != nil {
			// 失败必须在此 return, 不得带 nil ch 继续挂 watchdog/流回调
			// (双审 v2.5.2 Gemini; 旧结构各分支虽都 return 但脆弱易漏)。
			releaseSlot()
			switch {
			case errors.Is(err, errTopicCursorExpired):
				return topicFail(c, fiber.StatusGone, "cursor expired, resync without Last-Event-ID")
			case errors.Is(err, errTopicBadCursor):
				return topicFail(c, fiber.StatusBadRequest, "invalid Last-Event-ID")
			case errors.Is(err, errTopicTooManyTopics), errors.Is(err, errTopicTooManyListeners):
				return topicFail(c, fiber.StatusTooManyRequests, "subscriber limit reached")
			default:
				return topicFail(c, fiber.StatusInternalServerError, "subscribe failed")
			}
		}
		c.Set("Content-Type", "text/event-stream")
		c.Set("Cache-Control", "no-cache")
		c.Set("Connection", "keep-alive")
		c.Set("X-Accel-Buffering", "no")
		lease := &topicStreamLease{cleanup: func() {
			broker.unsubscribe(topic, ch)
			releaseSlot()
		}}
		watchdog := time.AfterFunc(30*time.Second, func() { lease.timeout() })
		c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
			if !lease.claimStart() {
				return // watchdog 已回收, 不得再占用订阅/槽位
			}
			watchdog.Stop()
			defer lease.finish()
			for _, m := range replay {
				if err := writeSSEFrame(w, m); err != nil {
					return
				}
			}
			ticker := time.NewTicker(topicHeartbeat)
			defer ticker.Stop()
			deadline := time.NewTimer(topicMaxSSEDuration)
			defer deadline.Stop()
			for {
				select {
				case <-deadline.C:
					return // 到期断开, 客户端带 Last-Event-ID 重连补发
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
		since, err := parseCursor(c.Query("since"))
		if err != nil {
			return topicFail(c, fiber.StatusBadRequest, "invalid since")
		}
		msgs, next, err := broker.poll(topic, since)
		if errors.Is(err, errTopicCursorExpired) {
			return topicFail(c, fiber.StatusGone, "cursor expired, resync without since")
		}
		if errors.Is(err, errTopicBadCursor) {
			return topicFail(c, fiber.StatusBadRequest, "invalid since")
		}
		if err != nil {
			return topicFail(c, fiber.StatusInternalServerError, "poll failed")
		}
		return c.JSON(data(map[string]interface{}{"messages": msgs, "next_id": next.id, "cursor": next.String()}))
	})
}

func init() {
	registerRouteWithWeight("topic", 60, topicRoutes)
}
