package main

// route_topic_test.go — 老二 muse-2 随 route_topic.go 交付, 老三 review / CI 运行。
// 本机无 Go 工具链且克隆未过执行风险检查, 未在此运行; 逻辑与已实测的
// Python 原型 (topic-prototype) 一一对应。

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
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
	_, replay, err := b.subscribe("muse-2", 1)
	if err != nil || len(replay) != 2 || replay[0].ID != 2 || replay[1].ID != 3 {
		t.Fatalf("replay since=1: %+v err=%v", replay, err)
	}
	msgs, next, _ := b.poll("muse-2", 0)
	if len(msgs) != 3 || next != 3 {
		t.Fatalf("poll: %d msgs next=%d", len(msgs), next)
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
		if _, _, err := b.subscribe("t", 0); err != nil {
			t.Fatalf("subscribe %d: %v", i, err)
		}
	}
	if _, _, err := b.subscribe("t", 0); err != errTopicTooManyListeners {
		t.Fatalf("want subscriber limit, got %v", err)
	}
}

func TestBrokerSlowConsumerDropsOldest(t *testing.T) {
	b := newTopicBroker()
	// 放宽限速干扰: 直接推进假时钟。
	base := time.Now()
	b.now = func() time.Time { return base }
	ch, _, err := b.subscribe("t", 0)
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
	if code, body := do("GET", "/topic/muse-2/poll?since=0", sub, ""); code != 200 ||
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
	for _, v := range []string{"invalid", "-1", "99999999999999999999999", "1.5", " 1"} {
		if _, err := parseCursor(v); err == nil {
			t.Fatalf("parseCursor(%q) should fail", v)
		}
	}
	b := newTopicBroker()
	if _, _, err := b.subscribe("t1", 5); err == nil {
		t.Fatal("future cursor subscribe should fail")
	}
	if _, _, err := b.poll("unknown", 5); err == nil {
		t.Fatal("future cursor poll should fail")
	}
	if _, _, err := b.poll("unknown", 0); err != nil {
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
	ch, _, err := b.subscribe("idle", 0)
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
