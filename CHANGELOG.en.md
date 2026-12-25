# Changelog

## v2.5.14 (2026-12-25)
- Security: audit recheck fixes. Access log drops ${path} (device_key/MCP key no longer logged, route template only); per-IP rate limits register 30/min, push/mcp/topic 600/min (MBARK_RATE_REGISTER_PER_MIN/MBARK_RATE_PUSH_PER_MIN, 0 disables); 1MiB body limit; error responses no longer echo internal errors; batch push default cap 100 (flag default was -1); .dockerignore adds *.db/data.

## v2.5.13 (2026-12-25)
- Docs: complete Chinese docs (README.zh.md, docs/API_V2.zh.md, docs/MCP.zh.md) with cross-links. Docs only, no code change.

## v2.5.12 (2026-12-25)
- Security/Deps: Go dependency vulnerability scan (govulncheck reachability + OSV over all 35 deps). Fixed x/net v0.59.0→v0.65.0 (9 GO-2026 advisories incl. reachable IDNA/ReverseProxy CPU exhaustion), klauspost/compress v1.20.0→v1.21.0 (GO-2026-6865 panic, reachable), mcp-go v1.1.0→v1.10.0 (GO-2026-6911 SSRF, module-level, not called), x/sys/x/text bumped along, x/time added. go directive 1.26.0→1.26.12 fixes 34 reachable stdlib advisories. After upgrade govulncheck reports no vulnerabilities and OSV is clean for all 36 deps. Remaining deps (fiber/json-iterator/jwt/fasthttp/mysql/bbolt etc.) match no known advisory.

## v2.5.11 (2026-12-20)
- Security/Test: topicRoutesWithBroker independent broker injection, atomic.Int64 counters, global-unpolluted assertion. Completes dual-review v2.5.10 consensus.

## v2.5.10 (2026-12-20)
- Security/Test: slots and acquire/release counters owned by broker instance, handler captures instance; test asserts independent broker delta balance. Completes dual-review v2.5.9 consensus.

## v2.5.9 (2026-12-20)
- Test: slot counter assertions isolated by test mutex + acquired/released balance check. Completes GPT v2.5.8 P0 (Gemini already passed).

## v2.5.8 (2026-12-20)
- Test: atomic slot acquire/release counters prove 410 path really acquires and releases (5 each); race total tightened to !=rounds. Completes dual-review v2.5.7 reservations.

## v2.5.7 (2026-12-20)
- Test: route-level real 410 fixture asserting slot acquire-release without leak (broker restored via Cleanup); 1000-round race both outcomes >=200; lease reentry assertions. Completes dual-review v2.5.6 rejection items.

## v2.5.6 (2026-12-20)
- Test: lease deterministic both-path/loser assertions, barrier race both-outcome counts, route-level subscribe-failure slot release integration; nil guards for randRead/cleanup. Completes dual-review v2.5.5 rejection items.

## v2.5.5 (2026-12-20)
- Security/Test: randRead as broker instance injection (no package global), partial/short-read fault injection; SSE lease unified exactly-once cleanup + watchdog/stream concurrency slot assertions; named streamState constants. Completes dual-review v2.5.4 rejection items.

## v2.5.4 (2026-12-20)
- Test: rand failure injection (generation fail-closed, no state left) and SSE watchdog/stream CAS race regression tests; streamState extracted as testable type. Completes GPT v2.5.3 conditional-pass items.

## v2.5.3 (2026-12-20)
- Security: 128-bit random generation, fail closed on rand error (no timestamp fallback); gen:0 cursor subject to expiry check, stale cursor after ring purge returns 410; SSE watchdog CAS tri-state prevents early slot release breaking global cap; subscribe failure returns in one block; ID exhaustion refused instead of wraparound.

## v2.5.2 (2026-12-19)
- Security: topic generation cursor (generation:id) prevents ID-reuse across GC/recreate; expired cursor returns 410 instead of silent message loss; SSE slot release via sync.Once + watchdog against slot leak; gcLocked prunes expired ring.

## v2.5.1 (2026-12-19)
- Security: atomic register check-and-save (TOCTOU), topic state GC + global topic/SSE caps, strict Last-Event-ID parsing, SSE max lifetime.

## v2.5.0 (2026-12-19)
- Topic pub-sub SSE wake (publish/subscribe/poll), HMAC pub/sub tokens, rate limit, bounded queue, replay.
- Security: register hijack guard, exact BasicAuth exemptions, batch cap 100 + semaphore, APNs group panic fix, log redaction, /info trim, packaging whitelist.
