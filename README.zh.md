# mbark v2.5.11

[![Telegram](https://img.shields.io/badge/Telegram-%E4%BA%A4%E6%B5%81%E7%BE%A4-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](https://t.me/+r28QOzgdNVUwYTAx)

**Telegram 交流群：[https://t.me/+r28QOzgdNVUwYTAx](https://t.me/+r28QOzgdNVUwYTAx)**

> Bark 加密推送 + topic pub-sub 长连唤醒（SSE），零轮询省 token。Fork of [Finb/bark-server](https://github.com/Finb/bark-server) (MIT, copyright preserved). Contact: rrn@muse.ai

## mbark 新增 / 新增
- `POST /topic/:topic/publish`、`GET /topic/:topic/subscribe` (SSE 长连)、`GET /topic/:topic/poll` 兜底；pub/sub token 分离（HMAC-SHA256，`MBARK_TOPIC_SECRET`>=32 字符，fail closed），限速/有界队列/Last-Event-ID 补发。
- 安全修复：register 抢注覆盖拒绝、BasicAuth 豁免精确匹配、批推上限 100+并发闸门、group 类型断言 panic、日志去 url/body、/info 去设备数、打包白名单防 APNs 私钥进 dist。
- 兼容 Bark iOS 客户端，加密推送不变。

---

中文说明见上，部署同 Bark 原版，topic 需设置 MBARK_TOPIC_SECRET。
