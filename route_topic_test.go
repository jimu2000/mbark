package main

// route_topic_test.go — 老二 muse-2 随 route_topic.go 交付, 老三 review / CI 运行。
// 本机无 Go 工具链且克隆未过执行风险检查, 未在此运行; 逻辑与已实测的
// Python 原型 (topic-prototype) 一一对应。

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
)

func TestTopicTokenSeparation(t *testing.T) {
	secret := strings.Repeat("s", 32)
	pub := topicToken(secret, "pub", "muse-2")
	sub := topicToken(secret, "sub", "muse-2")
	if pub == sub {
		t.Fatal("pub/sub token must differ")
	}
	if pub == topicToken(secret, "pub", "muse-3") {
		t.Fatal("token must be bound to topic")
	}
	if len(pub) != 64 {
		t.Fatalf("want hex sha256, got %d chars", len(pub))
	}
}

func TestBrokerPublishReplayPoll(t *testing.T) {
	b := newTopicBroker()
	for i := 1; i <= 3; i++ {
		msg, _, err := b.publish("muse-2", json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)))
		if err != nil || msg.ID != uint64(i) {
			t.Fatalf("publish %d: id=%d err=%v", i, msg.ID, err)
		}
	}
	gen := b.topics["muse-2"].gen
	_, replay, err := b.subscribe("muse-2", topicCursor{gen: gen, id: 1, present: true})
	if err != nil || len(replay) != 2 || replay[0].ID != 2 || replay[1].ID != 3 {
		t.Fatalf("replay since=1: %+v err=%v", replay, err)
	}
	msgs, next, _ := b.poll("muse-2", topicCursor{})
	if len(msgs) != 3 || next.id != 3 || next.gen != gen {
		t.Fatalf("poll: %d msgs next=%+v", len(msgs), next)
	}
}

func TestBrokerRateLimitAndSubscriberLimit(t *testing.T) {
	b := newTopicBroker()
	for i := 0; i < topicPublishPerSec; i++ {
		if _, _, err := b.publish("t", json.RawMessage(`{}`)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if _, _, err := b.publish("t", json.RawMessage(`{}`)); err != errTopicRateLimited {
		t.Fatalf("want rate limited, got %v", err)
	}
	for i := 0; i < topicMaxSubscribers; i++ {
		if _, _, err := b.subscribe("t", topicCursor{}); err != nil {
			t.Fatalf("subscribe %d: %v", i, err)
		}
	}
	if _, _, err := b.subscribe("t", topicCursor{}); err != errTopicTooManyListeners {
		t.Fatalf("want subscriber limit, got %v", err)
	}
}

func TestBrokerSlowConsumerDropsOldest(t *testing.T) {
	b := newTopicBroker()
	// 放宽限速干扰: 直接推进假时钟。
	base := time.Now()
	b.now = func() time.Time { return base }
	ch, _, err := b.subscribe("t", topicCursor{})
	if err != nil {
		t.Fatal(err)
	}
	total := topicQueueSize + 5
	for i := 0; i < total; i++ {
		base = base.Add(100 * time.Millisecond) // 每条间隔 100ms, 不触发 20/s
		if _, _, err := b.publish("t", json.RawMessage(`{}`)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if got := len(ch); got != topicQueueSize {
		t.Fatalf("queue len=%d want %d", got, topicQueueSize)
	}
	first := <-ch
	if first.ID != uint64(total-topicQueueSize+1) {
		t.Fatalf("oldest kept id=%d want %d", first.ID, total-topicQueueSize+1)
	}
}

func TestTopicHandlersAuthSeparation(t *testing.T) {
	secret := strings.Repeat("k", 32)
	t.Setenv("MBARK_TOPIC_SECRET", secret)
	globalTopicBroker = newTopicBroker()
	app := fiber.New()
	topicRoutes(app)
	pub := topicToken(secret, "pub", "muse-2")
	sub := topicToken(secret, "sub", "muse-2")

	do := func(method, path, token, body string) (int, string) {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}

	if code, _ := do("POST", "/topic/muse-2/publish", "", `{}`); code != 401 {
		t.Fatalf("no token publish: %d", code)
	}
	if code, _ := do("POST", "/topic/muse-2/publish", sub, `{}`); code != 401 {
		t.Fatalf("sub token publish: %d", code)
	}
	if code, _ := do("GET", "/topic/muse-2/poll", pub, ""); code != 401 {
		t.Fatalf("pub token poll: %d", code)
	}
	if code, body := do("POST", "/topic/muse-2/publish", pub, `{"task_id":"x"}`); code != 200 {
		t.Fatalf("pub publish: %d %s", code, body)
	}
	if code, body := do("GET", "/topic/muse-2/poll", sub, ""); code != 200 ||
		!strings.Contains(body, `"task_id":"x"`) {
		t.Fatalf("sub poll: %d %s", code, body)
	}
	if code, _ := do("POST", "/topic/bad%20name/publish", pub, `{}`); code != 400 {
		t.Fatalf("bad topic: %d", code)
	}
}

func TestTopicHandlersFailClosedWithoutSecret(t *testing.T) {
	t.Setenv("MBARK_TOPIC_SECRET", "short")
	app := fiber.New()
	topicRoutes(app)
	req := httptest.NewRequest("GET", "/topic/muse-2/poll", nil)
	req.Header.Set("Authorization", "Bearer whatever")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 503 {
		t.Fatalf("want 503 fail closed, got %d", resp.StatusCode)
	}
}

func TestTopicBadCursorRejected(t *testing.T) {
	for _, v := range []string{"invalid", "-1", "5", "+1", "0123456789abcdef0123456789abcdef:+1", "0123456789abcdef0123456789abcdef:-1", "0123456789abcdef0123456789abcdef:99999999999999999999999", "0123456789abcdef0123456789abcdef:1.5", "0123456789abcdef0123456789abcdef: 1", "XYZ:1", ":1", "0123456789abcdef:1", "0123456789abcdef0123456789abcdef:"} {
		if _, err := parseCursor(v); err == nil {
			t.Fatalf("parseCursor(%q) should fail", v)
		}
	}
	b := newTopicBroker()
	future := topicCursor{gen: "0123456789abcdef0123456789abcdef", id: 5, present: true}
	if _, _, err := b.subscribe("t1", future); err == nil {
		t.Fatal("future cursor subscribe should fail")
	}
	if _, _, err := b.poll("unknown", future); err == nil {
		t.Fatal("future cursor poll should fail")
	}
	if _, _, err := b.poll("unknown", topicCursor{}); err != nil {
		t.Fatal(err)
	}
	if len(b.topics) != 0 {
		t.Fatal("poll must not create topic state")
	}
}

func TestTopicStateGC(t *testing.T) {
	b := newTopicBroker()
	now := time.Unix(1000000, 0)
	b.now = func() time.Time { return now }
	ch, _, err := b.subscribe("idle", topicCursor{})
	if err != nil {
		t.Fatal(err)
	}
	b.unsubscribe("idle", ch)
	if len(b.topics) != 0 {
		t.Fatal("empty topic should be reclaimed on unsubscribe")
	}
	if _, _, err := b.publish("keep", json.RawMessage(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	now = now.Add(topicIdleGC + time.Second)
	b.mu.Lock()
	b.gcLocked()
	b.mu.Unlock()
	if len(b.topics) != 0 {
		t.Fatal("idle topic should be GC'd")
	}
}

// generation 防 ID 重用: topic 回收重建后旧游标必须被拒, 即使新 nextID 已超过旧 id。
func TestTopicGenerationPreventsCursorReuse(t *testing.T) {
	b := newTopicBroker()
	now := time.Unix(2000000, 0)
	b.now = func() time.Time { return now }
	m1, _, _ := b.publish("t", json.RawMessage(`{}`))
	old := topicCursor{gen: m1.Gen, id: m1.ID, present: true}
	now = now.Add(topicIdleGC + time.Second)
	b.mu.Lock()
	b.gcLocked()
	b.mu.Unlock()
	if len(b.topics) != 0 {
		t.Fatal("topic should be GC'd")
	}
	for i := 0; i < 3; i++ { // 新生命周期 nextID=3 > old.id=1, 纯数字游标会误续传
		now = now.Add(100 * time.Millisecond)
		b.publish("t", json.RawMessage(`{}`))
	}
	if b.topics["t"].gen == m1.Gen {
		t.Fatal("generation must change on recreate")
	}
	if _, _, err := b.subscribe("t", old); err != errTopicBadCursor {
		t.Fatalf("stale generation subscribe: %v", err)
	}
	if _, _, err := b.poll("t", old); err != errTopicBadCursor {
		t.Fatalf("stale generation poll: %v", err)
	}
}

// 过期游标: since 之后消息已被裁剪 -> errTopicCursorExpired, 不静默漏消息。
func TestTopicExpiredCursor(t *testing.T) {
	b := newTopicBroker()
	now := time.Unix(3000000, 0)
	b.now = func() time.Time { return now }
	m1, _, _ := b.publish("t", json.RawMessage(`{}`))
	now = now.Add(topicRingTTL + time.Second)
	b.publish("t", json.RawMessage(`{}`)) // prune 掉 id=1
	cur := topicCursor{gen: m1.Gen, id: 0, present: true}
	_ = cur
	stale := topicCursor{gen: m1.Gen, id: 1, present: true}
	// id=1 已收到, 下一条 id=2 在环内: 不过期
	if _, _, err := b.poll("t", stale); err != nil {
		t.Fatalf("not expired: %v", err)
	}
	now = now.Add(topicRingTTL + time.Second)
	b.publish("t", json.RawMessage(`{}`)) // prune 掉 id=2, stale 续传会漏 id=2
	if _, _, err := b.poll("t", stale); err != errTopicCursorExpired {
		t.Fatalf("want expired, got %v", err)
	}
	if _, _, err := b.subscribe("t", stale); err != errTopicCursorExpired {
		t.Fatalf("want expired subscribe, got %v", err)
	}
}

// gen:0 绕过回归 (双审 v2.5.2): id=0 一条没收到, ring 裁剪后必须 410。
func TestTopicExpiredZeroCursor(t *testing.T) {
	b := newTopicBroker()
	now := time.Unix(4000000, 0)
	b.now = func() time.Time { return now }
	first, _, err := b.publish("zero", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Gen) != 32 {
		t.Fatalf("generation must be 128-bit hex, got %q", first.Gen)
	}
	for i := 0; i < topicRingSize+1; i++ {
		now = now.Add(100 * time.Millisecond)
		if _, _, err := b.publish("zero", json.RawMessage(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	zero := topicCursor{gen: first.Gen, id: 0, present: true}
	if _, _, err := b.poll("zero", zero); err != errTopicCursorExpired {
		t.Fatalf("poll zero cursor: want expired, got %v", err)
	}
	if _, _, err := b.subscribe("zero", zero); err != errTopicCursorExpired {
		t.Fatalf("subscribe zero cursor: want expired, got %v", err)
	}
}

// ring 全被 TTL 清空但 nextID 已推进: 旧游标 410, 已追平游标正常。
func TestTopicEmptyRingExpiredCursor(t *testing.T) {
	b := newTopicBroker()
	now := time.Unix(5000000, 0)
	b.now = func() time.Time { return now }
	first, _, err := b.publish("empty", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(topicRingTTL + time.Second)
	b.mu.Lock()
	b.pruneLocked(b.topics["empty"])
	b.mu.Unlock()
	if _, _, err := b.poll("empty", topicCursor{gen: first.Gen, id: 0, present: true}); err != errTopicCursorExpired {
		t.Fatalf("want expired empty ring, got %v", err)
	}
	if _, _, err := b.poll("empty", topicCursor{gen: first.Gen, id: first.ID, present: true}); err != nil {
		t.Fatalf("caught-up cursor must pass: %v", err)
	}
}

func TestTopicIDExhaustion(t *testing.T) {
	b := newTopicBroker()
	if _, err := b.state("overflow"); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.topics["overflow"].nextID = ^uint64(0)
	b.mu.Unlock()
	if _, _, err := b.publish("overflow", json.RawMessage(`{}`)); err != errTopicIDExhausted {
		t.Fatalf("want ID exhaustion, got %v", err)
	}
}

// rand 故障注入: 全零失败与部分读都须拒绝建 topic 且不留状态 (双审 v2.5.4)。
func TestTopicGenerationFailsClosed(t *testing.T) {
	cases := []struct {
		name string
		fn   func([]byte) (int, error)
	}{
		{"error_zero", func([]byte) (int, error) { return 0, errors.New("rand unavailable") }},
		{"partial_read_err", func(p []byte) (int, error) { return len(p) / 2, io.ErrUnexpectedEOF }},
		{"partial_read_no_err", func(p []byte) (int, error) { return len(p) / 2, nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newTopicBroker()
			b.randRead = tc.fn
			if _, _, err := b.publish("t", json.RawMessage(`{}`)); err == nil {
				t.Fatalf("%s: publish must fail when rand fails", tc.name)
			}
			b.mu.Lock()
			n := len(b.topics)
			b.mu.Unlock()
			if n != 0 {
				t.Fatalf("%s: failed generation must not leave topic state, got %d", tc.name, n)
			}
		})
	}
}

// watchdog 与流回调 CAS 竞争: 每轮恰好一方取得启动权 (GPT v2.5.3 复审)。
func TestTopicStreamStateCASRace(t *testing.T) {
	for i := 0; i < 1000; i++ {
		var st topicStreamState
		var wins int32
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if st.claimStart() {
				atomic.AddInt32(&wins, 1)
			}
		}()
		go func() {
			defer wg.Done()
			if st.claimTimeout() {
				atomic.AddInt32(&wins, 1)
			}
		}()
		wg.Wait()
		if wins != 1 {
			t.Fatalf("round %d: exactly one CAS must win, got %d", i, wins)
		}
		if st.claimStart() || st.claimTimeout() {
			t.Fatalf("round %d: settled state must reject both claims", i)
		}
	}
}

// watchdog 超时与流回调并发: cleanup (退订+槽位) 恰好一次, 槽位不越界不泄漏。
func TestTopicStreamLeaseCleanupExactlyOnce(t *testing.T) {
	for i := 0; i < 500; i++ {
		b := newTopicBroker()
		ch, _, err := b.subscribe("t", topicCursor{})
		if err != nil {
			t.Fatal(err)
		}
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		var cleanups int32
		lease := &topicStreamLease{cleanup: func() {
			atomic.AddInt32(&cleanups, 1)
			b.unsubscribe("t", ch)
			<-slots
		}}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); lease.timeout() }()
		go func() {
			defer wg.Done()
			if lease.claimStart() {
				lease.finish()
			}
		}()
		wg.Wait()
		lease.finish() // 迟到 finish 也不得重复 cleanup
		if cleanups != 1 {
			t.Fatalf("round %d: cleanup must run exactly once, got %d", i, cleanups)
		}
		if len(slots) != 0 {
			t.Fatalf("round %d: slot leaked", i)
		}
		b.mu.Lock()
		subs := 0
		if st, ok := b.topics["t"]; ok {
			subs = len(st.subs)
		}
		b.mu.Unlock()
		if subs != 0 {
			t.Fatalf("round %d: subscription leaked", i)
		}
	}
}

// 确定性双路径 + 竞败分支: timeout 赢后 claimStart 输且 finish 不重复释放;
// start 赢后 timeout 输 (双审 v2.5.5 共识)。
func TestTopicStreamLeaseDeterministicPaths(t *testing.T) {
	// timeout 先赢
	var c1 int32
	l1 := &topicStreamLease{cleanup: func() { atomic.AddInt32(&c1, 1) }}
	if !l1.timeout() {
		t.Fatal("timeout must win first")
	}
	if l1.claimStart() {
		t.Fatal("late claimStart must lose")
	}
	l1.finish()
	if l1.timeout() || l1.claimStart() {
		t.Fatal("settled lease must reject reentry")
	}
	if c1 != 1 {
		t.Fatalf("cleanup exactly once, got %d", c1)
	}
	// start 先赢
	var c2 int32
	l2 := &topicStreamLease{cleanup: func() { atomic.AddInt32(&c2, 1) }}
	if !l2.claimStart() {
		t.Fatal("start must win first")
	}
	if l2.timeout() {
		t.Fatal("late timeout must lose")
	}
	l2.finish()
	l2.finish()
	if c2 != 1 {
		t.Fatalf("cleanup exactly once, got %d", c2)
	}
	// nil cleanup 不 panic
	(&topicStreamLease{}).finish()
}

// 起跑屏障并发 + 获胜计数: 两种竞争结果都须实际发生 (双审 v2.5.5 GPT)。
func TestTopicStreamLeaseRaceBothOutcomes(t *testing.T) {
	var startWins, timeoutWins int32
	const rounds = 1000
	for i := 0; i < rounds; i++ {
		var cleanups int32
		lease := &topicStreamLease{cleanup: func() { atomic.AddInt32(&cleanups, 1) }}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if lease.timeout() {
				atomic.AddInt32(&timeoutWins, 1)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			if lease.claimStart() {
				atomic.AddInt32(&startWins, 1)
				lease.finish()
			}
		}()
		close(start)
		wg.Wait()
		if cleanups != 1 {
			t.Fatalf("round %d cleanup=%d", i, cleanups)
		}
	}
	if startWins < 200 || timeoutWins < 200 || startWins+timeoutWins != rounds {
		t.Fatalf("both outcomes must occur substantially: start=%d timeout=%d rounds=%d", startWins, timeoutWins, rounds)
	}
	t.Logf("startWins=%d timeoutWins=%d", startWins, timeoutWins)
}

// 路由层集成: 真实 410 过期游标经真实 releaseSlot 归还全局槽位, 多次不泄漏。
// topicRouteTestMu 隔离全局槽位计数断言, 防并发路由活动污染增量 (双审 v2.5.8 GPT)。
var topicRouteTestMu sync.Mutex

func TestTopicSubscribeFailureReleasesSlot(t *testing.T) {
	topicRouteTestMu.Lock()
	defer topicRouteTestMu.Unlock()
	secret := strings.Repeat("s", 40)
	t.Setenv("MBARK_TOPIC_SECRET", secret)
	oldBroker := globalTopicBroker
	globalTopicBroker = newTopicBroker()
	t.Cleanup(func() { globalTopicBroker = oldBroker })
	now := time.Unix(6000000, 0)
	globalTopicBroker.now = func() time.Time { return now }
	first, _, err := globalTopicBroker.publish("muse-2", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(topicRingTTL + time.Second)
	if _, _, err := globalTopicBroker.publish("muse-2", json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	// gen:0 已过期 (id=1 被 prune), subscribe 必 410 且先占槽位后归还
	app := fiber.New()
	topicRoutes(app)
	sub := topicToken(secret, "sub", "muse-2")
	if len(globalTopicBroker.slots) != 0 {
		t.Fatalf("precondition: slots must start empty, got %d", len(globalTopicBroker.slots))
	}
	acq0 := atomic.LoadInt64(&globalTopicBroker.acquired)
	rel0 := atomic.LoadInt64(&globalTopicBroker.released)
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest("GET", "/topic/muse-2/subscribe?since="+first.Gen+":0", nil)
		req.Header.Set("Authorization", "Bearer "+sub)
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != fiber.StatusGone {
			t.Fatalf("want 410 expired cursor, got %d", resp.StatusCode)
		}
		if len(globalTopicBroker.slots) != 0 {
			t.Fatalf("slot leaked after 410: %d", len(globalTopicBroker.slots))
		}
	}
	// 证明 acquire→release 真实发生且各 5 次, 不是根本没占槽位
	if d := atomic.LoadInt64(&globalTopicBroker.acquired) - acq0; d != 5 {
		t.Fatalf("acquired delta=%d want 5", d)
	}
	if d := atomic.LoadInt64(&globalTopicBroker.released) - rel0; d != 5 {
		t.Fatalf("released delta=%d want 5", d)
	}
	acqDelta := atomic.LoadInt64(&globalTopicBroker.acquired) - acq0
	relDelta := atomic.LoadInt64(&globalTopicBroker.released) - rel0
	if acqDelta != relDelta {
		t.Fatalf("acquired/released delta must balance: acq=%d rel=%d", acqDelta, relDelta)
	}
}
