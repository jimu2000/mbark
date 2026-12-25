package main

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	fiberlogger "github.com/gofiber/fiber/v2/middleware/logger"
	fiberrecover "github.com/gofiber/fiber/v2/middleware/recover"

	"github.com/gofiber/fiber/v2"

	"github.com/mritd/logger"
)

type CommonResp struct {
	Code      int         `json:"code"`
	Message   string      `json:"message"`
	Data      interface{} `json:"data,omitempty"`
	Timestamp int64       `json:"timestamp"`
}

type routerFunc struct {
	Name   string
	Weight int
	Func   func(router fiber.Router)
}

type routeSlice []routerFunc

func (r routeSlice) Len() int { return len(r) }

func (r routeSlice) Less(i, j int) bool { return r[i].Weight > r[j].Weight }

func (r routeSlice) Swap(i, j int) { r[i], r[j] = r[j], r[i] }

var routerOnce sync.Once
var routes routeSlice

// register new route with key name
// key name is used to eliminate duplicate routes
// key name not case sensitive
func registerRoute(name string, f func(router fiber.Router)) {
	registerRouteWithWeight(name, 50, f)
}

// register new route with weight
func registerRouteWithWeight(name string, weight int, f func(router fiber.Router)) {
	if weight > 100 || weight < 0 {
		logger.Fatalf("route [%s] weight must be >= 0 and <=100", name)
	}

	for _, r := range routes {
		if strings.EqualFold(name, r.Name) {
			logger.Fatalf("route [%s] already registered", r.Name)
		}
	}

	routes = append(routes, routerFunc{
		Name:   name,
		Weight: weight,
		Func:   f,
	})
}

// mbark audit v2.5.14: per-IP fixed-window limiter for abuse-prone routes.
// Defaults: register 30/min, push/mcp/topic-publish 600/min; env override
// MBARK_RATE_REGISTER_PER_MIN / MBARK_RATE_PUSH_PER_MIN (0 disables).
type rateBucket struct {
	window time.Time
	count  int
}

var rateMu sync.Mutex
var rateBuckets = map[string]*rateBucket{}

func rateLimitPerMin(env string, def int) int {
	if v := os.Getenv(env); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return def
}
func rateLimited(key string, limit int) bool {
	if limit <= 0 {
		return false
	}
	now := time.Now().Truncate(time.Minute)
	rateMu.Lock()
	defer rateMu.Unlock()
	// opportunistic cleanup
	if len(rateBuckets) > 10000 {
		for k, b := range rateBuckets {
			if b.window.Before(now) {
				delete(rateBuckets, k)
			}
		}
	}
	b := rateBuckets[key]
	if b == nil || b.window.Before(now) {
		b = &rateBucket{window: now}
		rateBuckets[key] = b
	}
	b.count++
	return b.count > limit
}
func rateLimitMiddleware() fiber.Handler {
	return func(c *fiber.Ctx) error {
		path := c.Path()
		isRegister := strings.HasSuffix(path, "/register") || strings.Contains(path, "/register/")
		isPush := strings.HasSuffix(path, "/push") || strings.Contains(path, "/mcp") || strings.Contains(path, "/topic/")
		// compat push: /<device_key>[/...] single-segment-ish, treat non-register GET/POST as push
		if !isRegister && !isPush && c.Method() != fiber.MethodGet {
			isPush = true
		}
		if isRegister {
			if rateLimited("reg:"+c.IP(), rateLimitPerMin("MBARK_RATE_REGISTER_PER_MIN", 30)) {
				return c.Status(429).JSON(failed(429, "too many requests"))
			}
		} else if isPush {
			if rateLimited("push:"+c.IP(), rateLimitPerMin("MBARK_RATE_PUSH_PER_MIN", 600)) {
				return c.Status(429).JSON(failed(429, "too many requests"))
			}
		}
		return c.Next()
	}
}

func routerSetup(router fiber.Router) {
	routerOnce.Do(func() {
		router.Use(fiberlogger.New(fiberlogger.Config{
			Format:     "${time}     INFO    ${ip} -> [${status}] ${method} ${latency} ${route}\n",
			TimeFormat: "2006-01-02 15:04:05",
			Output:     os.Stdout,
		}))
		router.Use(fiberrecover.New())
		router.Use(rateLimitMiddleware())
		sort.Sort(routes)
		for _, r := range routes {
			r.Func(router)
			logger.Infof("load route [%s] success...", r.Name)
		}
	})
}

// for the fast return success result
func success() CommonResp {
	return CommonResp{
		Code:      200,
		Message:   "success",
		Timestamp: time.Now().Unix(),
	}
}

// for the fast return failed result
func failed(code int, message string, args ...interface{}) CommonResp {
	return CommonResp{
		Code:      code,
		Message:   fmt.Sprintf(message, args...),
		Timestamp: time.Now().Unix(),
	}
}

// for the fast return result with custom data
func data(data interface{}) CommonResp {
	return CommonResp{
		Code:      200,
		Message:   "success",
		Timestamp: time.Now().Unix(),
		Data:      data,
	}
}
