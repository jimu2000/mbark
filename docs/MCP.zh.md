# MCP（中文）

Bark 支持 [Model Context Protocol (MCP)](https://modelcontextprotocol.io/)（HTTP Streamable），AI 智能体（如 Claude Desktop、Cherry Studio、n8n）可直接发通知。English: [MCP.md](MCP.md)

| 端点 | 说明 |
|---|---|
| `/mcp` | 通用端点，device_key 在工具参数里传 |
| `/mcp/:device_key` | 设备专属端点，key 固定在 URL 里，智能体无需知道 |

Cherry Studio：

```json
{"mcpServers":{"bark":{"type":"streamableHttp","url":"https://api.day.app/mcp/{key}"}}}
```

VS Code：

```json
{"servers":{"bark":{"type":"http","url":"https://api.day.app/mcp/{key}"}}}
```

Claude Code：`claude mcp add bark --transport http https://api.day.app/mcp/{key}`

> 把 `{key}` 换成自己的 device_key；自建服务把域名换成自己的。device_key 等同凭据，不要公开分享带 key 的 URL。
