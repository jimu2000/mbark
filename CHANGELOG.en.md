# Changelog

## v2.5.2 (2026-12-19)
- Security: topic generation cursor (generation:id) prevents ID-reuse across GC/recreate; expired cursor returns 410 instead of silent message loss; SSE slot release via sync.Once + watchdog against slot leak; gcLocked prunes expired ring.

## v2.5.1 (2026-12-19)
- Security: atomic register check-and-save (TOCTOU), topic state GC + global topic/SSE caps, strict Last-Event-ID parsing, SSE max lifetime.

## v2.5.0 (2026-12-19)
- Topic pub-sub SSE wake (publish/subscribe/poll), HMAC pub/sub tokens, rate limit, bounded queue, replay.
- Security: register hijack guard, exact BasicAuth exemptions, batch cap 100 + semaphore, APNs group panic fix, log redaction, /info trim, packaging whitelist.
