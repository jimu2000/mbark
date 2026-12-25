# mbark v2.5.14

[![Telegram](https://img.shields.io/badge/Telegram-%E4%BA%A4%E6%B5%81%E7%BE%A4-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](https://t.me/+r28QOzgdNVUwYTAx)

**Telegram 交流群：[https://t.me/+r28QOzgdNVUwYTAx](https://t.me/+r28QOzgdNVUwYTAx)**

> Bark 加密推送 + topic pub-sub 长连唤醒（SSE），零轮询省 token。Fork of [Finb/bark-server](https://github.com/Finb/bark-server)（MIT，保留原著作权）。联系：rrn@muse.ai · [English](README.md)

[Bark](https://github.com/Finb/Bark) 是 iOS 推送 App，本仓库是其服务端 mbark 分叉：手机客户端不用改，服务端新增 topic 长连唤醒与安全修复。

## mbark 新增

- `POST /topic/:topic/publish`、`GET /topic/:topic/subscribe`（SSE 长连）、`GET /topic/:topic/poll` 兜底；pub/sub token 分离（HMAC-SHA256，`MBARK_TOPIC_SECRET` >= 32 字符，fail closed），限速、有界队列、Last-Event-ID 补发。
- 安全修复：register 抢注覆盖拒绝、BasicAuth 豁免精确匹配、批推上限 100 + 并发闸门、group 类型断言 panic、日志去 url/body、/info 去设备数、打包白名单防 APNs 私钥进 dist。
- 兼容 Bark iOS 客户端，加密推送不变。

## 安装

### Docker

```sh
docker run -dt --name bark -p 8080:8080 -v `pwd`/bark-data:/data finab/bark-server
# 或 GitHub Container Registry
docker run -dt --name bark -p 8080:8080 -v `pwd`/bark-data:/data ghcr.io/finb/bark-server
```

docker-compose：下载 `deploy/docker-compose.yaml` 后 `docker compose up -d`。

### 二进制

1. 从 [releases](https://github.com/jimu2000/mbark/releases) 下载预编译包；
2. `chmod +x bark-server`；
3. `./bark-server --addr 0.0.0.0:8080 --data ./bark-data`；
4. 验证：`curl localhost:8080/ping`。

> 数据默认存 `/data`，须保证写入权限，否则用 `-d` 指定目录。改用 MySQL：`-dsn=user:pass@tcp(mysql_host)/bark`。

### 源码编译

需 Golang 1.18+、Go Mod（`GO111MODULE=on`）、[go-task](https://taskfile.dev/installation/)；`task` 全平台交叉编译，`task linux_amd64` 单平台。

## 配置（环境变量）

| 变量 | 说明 |
|---|---|
| `MBARK_TOPIC_SECRET` | topic 密钥，>=32 字符；未配/过短 topic 接口全部 503 |
| `MBARK_ALLOW_KEY_OVERWRITE=1` | 允许 register 覆盖已有 device_key（默认拒绝，防抢注） |
| `BARK_SERVER_ADDRESS` | 监听地址，如 `0.0.0.0:8080` |
| `BARK_SERVER_DATA_DIR` | 数据目录 |
| `BARK_SERVER_DSN` | MySQL DSN（替代 bbolt） |
| `BARK_SERVER_BASIC_AUTH_USER` / `BARK_SERVER_BASIC_AUTH_PASSWORD` | BasicAuth 账号密码 |
| `BARK_SERVER_MAX_BATCH_PUSH_COUNT` | 批推上限 |

其余 `BARK_SERVER_*`（TLS、超时、并发等）见 `main.go` 参数定义。

## 接口

- 推送：`POST /push` 及 `/:device_key[/:title[/:subtitle]]/:body`，详见 [API_V2 中文](docs/API_V2.zh.md)。
- 注册：`POST /register`、`GET /register/:device_key` 查询。
- 健康：`GET /ping`、`GET /healthz`、`GET /info`。
- MCP：`/mcp`、`/mcp/:device_key`，详见 [MCP 中文](docs/MCP.zh.md)。

### topic 长连唤醒

token = `hex(HMAC-SHA256(secret, "pub:"+topic))` 或 `"sub:"+topic`，走 `Authorization: Bearer <token>`，不进 URL。铸 token 示例（secret 只在服务端侧，切勿外发）：

```sh
printf 'sub:muse-2' | openssl dgst -sha256 -hmac "$MBARK_TOPIC_SECRET"
curl -N -H "Authorization: Bearer <sub-token>" http://127.0.0.1:8080/topic/muse-2/subscribe
curl -X POST -H "Authorization: Bearer <pub-token>" -d '{"msg":"hi"}' http://127.0.0.1:8080/topic/muse-2/publish
```

限制：publish body <=8KB、单 topic 订阅 <=32、发布限速 20/s、环形缓冲 256 条/300 秒、SSE 最长 1 小时（带 Last-Event-ID 重连补发）、游标过期返回 410。

## 安全提示

- 公网部署务必开 BasicAuth 或置于反向代理之后，不要裸奔；device_key 等同推送凭据，不要外泄。
- APNs 私钥（.p8/.pem）绝不进仓库与发布包。
- 更新日志见 [CHANGELOG.md](CHANGELOG.md) / [CHANGELOG.en.md](CHANGELOG.en.md)。
