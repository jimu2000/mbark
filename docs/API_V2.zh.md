# API V2（中文）

V2 切换为标准 REST 请求，并兼容 V1 大部分用法；新接入请用 V2。English: [API_V2.md](API_V2.md)

## 推送 Push

`POST /push`，JSON 字段：

| 字段 | 类型 | 说明 |
|---|---|---|
| title（可选） | string | 通知标题（字号大于正文） |
| subtitle（可选） | string | 副标题 |
| body | string | 通知内容 |
| device_key | string | 设备 key |
| device_keys（可选） | array | 批量推送（上限 100） |
| level（可选） | string | `critical` / `active` / `timeSensitive` / `passive` |
| volume（可选） | string | critical 铃声音量 |
| badge（可选） | integer | App 图标角标数 |
| call（可选） | string | 须为 `1`，铃声持续 30 秒 |
| autoCopy（可选） | string | 须为 `1` |
| copy（可选） | string | 要复制的值 |
| sound（可选） | string | 铃声名，见 Bark Sounds，支持自定义 |
| icon（可选） | string | 图标 URL，iOS 15+ |
| group（可选） | string | 通知分组 |
| ciphertext（可选） | string | 加密推送密文 |
| isArchive（可选） | string | 须为 `1`，App 内归档 |
| ttl（可选） | integer | 归档保留秒数，过期自动删 |
| url（可选） | string | 点击跳转 URL |
| action（可选） | string | `none` 时点击无动作 |

```sh
curl -X POST "http://127.0.0.1:8080/push" \
  -H 'Content-Type: application/json; charset=utf-8' \
  -d '{"body":"Test Bark Server","device_key":"<your-device-key>","title":"bleem","badge":1,"group":"test"}'
```

各语言示例（Go/Python/Java/Node.js/PHP）见英文版 [API_V2.md](API_V2.md)。

## 其他 Misc

- `GET /ping`：存活探活。
- `GET /healthz`：健康检查。
- `GET /info`：服务信息（不含设备数）。
- `POST /register`：注册设备；已有 key 默认拒绝覆盖（防抢注），`MBARK_ALLOW_KEY_OVERWRITE=1` 才允许。
- topic 长连：`POST /topic/:topic/publish`、`GET /topic/:topic/subscribe`（SSE）、`GET /topic/:topic/poll?since=<id>`，Bearer token 鉴权，见 [README.zh.md](../README.zh.md)。
