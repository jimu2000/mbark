# Changelog

## v2.5.14 (2026-12-25)
- Security: 审计复核逐项修复。访问日志去掉 ${path}（device_key/MCP key 不再进日志，只留路由模板）；register 30/分、push/mcp/topic 600/分 per-IP 限速（MBARK_RATE_REGISTER_PER_MIN/MBARK_RATE_PUSH_PER_MIN 可调，0 关闭）；请求体上限 1MiB；错误响应不再回显内部 err；批量推送默认上限 100（原 flag 默认 -1 覆盖）；.dockerignore 补 *.db/data。

## v2.5.13 (2026-12-25)
- Docs: 中文文档补全（老四稿验收合并）: README.zh.md 全文、docs/API_V2.zh.md、docs/MCP.zh.md，README 互链。纯文档，无代码变更。

## v2.5.12 (2026-12-25)
- Security/Deps: Go 依赖漏洞扫描 (govulncheck 可达性 + OSV 全量 35 依赖)。修复 x/net v0.59.0→v0.65.0 (9 项 GO-2026 公告, 含可达的 IDNA/ReverseProxy CPU 消耗), klauspost/compress v1.20.0→v1.21.0 (GO-2026-6865 panic, 可达), mcp-go v1.1.0→v1.10.0 (GO-2026-6911 SSRF, 模块级未调用), x/sys/x/text 随升, 新增 x/time。go 指令 1.26.0→1.26.12 修复标准库 34 项可达公告。升级后 govulncheck 零漏洞, OSV 36 依赖全干净。其余依赖 (fiber/json-iterator/jwt/fasthttp/mysql/bbolt 等) 无已知公告匹配。

## v2.5.11 (2026-12-20)
- Security/Test: topicRoutesWithBroker 独立 broker 注入, 计数改 atomic.Int64, 全局不受污染对照断言。双审 v2.5.10 共识补齐。

## v2.5.10 (2026-12-20)
- Security/Test: 槽位与 acquire/release 计数归 broker 实例, handler 捕获实例; 测试断言独立 broker 增量平衡。双审 v2.5.9 共识补齐。

## v2.5.9 (2026-12-20)
- Test: 槽位计数断言加测试互斥隔离 + acquired/released 平衡校验。双审 v2.5.8 GPT P0 补齐 (Gemini 已正式通过)。

## v2.5.8 (2026-12-20)
- Test: 槽位 acquire/release 原子计数证明 410 路径真实占槽归还 (各 5 次); 竞态总量收紧 !=rounds。双审 v2.5.7 保留项补齐。

## v2.5.7 (2026-12-20)
- Test: 路由层真实 410 夹具断言槽位 acquire→release 不泄漏 (broker Cleanup 还原); 竞态 1000 轮双结果各 ≥200 门槛; lease 重入断言。双审 v2.5.6 驳回项补齐。

## v2.5.6 (2026-12-20)
- Test: lease 确定性双路径/竞败断言、起跑屏障双结果计数、路由层 subscribe 失败槽位归还集成测试; randRead/cleanup nil 防御。双审 v2.5.5 驳回项补齐。

## v2.5.5 (2026-12-20)
- Security/Test: randRead 改 broker 实例注入 (去包级全局), 部分读/短读故障注入; SSE lease 统一 cleanup 恰好一次 + watchdog/stream 并发槽位断言测试; streamState 具名常量。双审 v2.5.4 驳回项补齐。

## v2.5.4 (2026-12-20)
- Test: rand 故障注入 (generation 失败关闭不留状态) 与 SSE watchdog/stream CAS 并发竞态回归测试; streamState 抽为可测类型。GPT v2.5.3 复审有条件通过项补齐。

## v2.5.3 (2026-12-20)
- Security: generation 改 128-bit 随机且 rand 失败拒绝建 topic (不降级时间戳); gen:0 游标纳入过期检查、ring 清空后旧游标 410; SSE watchdog 改 CAS 三态防提前释放槽位击穿全局上限; subscribe 失败单块 return; ID 耗尽拒绝回绕。

## v2.5.2 (2026-12-19)
- Security: topic generation cursor (generation:id) prevents ID-reuse across GC/recreate; expired cursor returns 410 instead of silent message loss; SSE slot release via sync.Once + watchdog against slot leak; gcLocked prunes expired ring.

## v2.5.1 (2026-12-19)
- Security: atomic register check-and-save (TOCTOU), topic state GC + global topic/SSE caps, strict Last-Event-ID parsing, SSE max lifetime.

## v2.5.0 (2026-12-19)
- Topic pub-sub SSE wake (publish/subscribe/poll), HMAC pub/sub tokens, rate limit, bounded queue, replay.
- Security: register hijack guard, exact BasicAuth exemptions, batch cap 100 + semaphore, APNs group panic fix, log redaction, /info trim, packaging whitelist.
