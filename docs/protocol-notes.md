# MCP Protocol Ground-Truth Notes

Date verified: 2026-12-17
Primary references:
- https://modelcontextprotocol.io/specification/2026-07-28/changelog
- https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http

## 1. Observed Ecosystem Versions
- `@modelcontextprotocol/sdk` (npm): `1.32.2`
- `@modelcontextprotocol/server-everything` (npm): `2.4.1`
- `mcp` (PyPI): `2.3.0`

## 2. Spec 2026-07-28 Summary (Verified from Official Changelog)
- **Stateless core (SEP-2567, SEP-2575):** Removed `initialize`, `notifications/initialized`, protocol-level sessions, and `Mcp-Session-Id`.
- **Per-request `_meta`:** Clients pass `io.modelcontextprotocol/protocolVersion`, `io.modelcontextprotocol/clientCapabilities`, and `io.modelcontextprotocol/clientInfo`; servers return `io.modelcontextprotocol/serverInfo`.
- **Discovery:** Servers MUST implement `server/discover` (also usable as a backward-compatibility probe on `stdio`).
- **Streamable HTTP headers (SEP-2243):** Required `Mcp-Method` and `Mcp-Name` on POST requests; optional custom parameter headers via `x-mcp-header`.
- **Results & MRTR (SEP-2322):** Every result includes `resultType: "complete"` or `"input_required"` (`inputRequests` / `inputResponses`). Earlier servers omit `resultType` and MUST be treated as `"complete"`.
- **Caching (SEP-2549):** `ttlMs` and `cacheScope` (`"public"` | `"private"`) on `server/discover`, `tools/list`, `prompts/list`, `resources/list`, `resources/read`, `resources/templates/list`.
- **SSE changes (SEP-2575):** Removed `Last-Event-ID` and stream resumability; replaced GET SSE and `resources/subscribe` with `subscriptions/listen` (POST-response stream).
- **Allocated MCP error codes (`-32020` to `-32099`):**
  - `-32020`: `HeaderMismatch`
  - `-32021`: `MissingRequiredClientCapability`
  - `-32022`: `UnsupportedProtocolVersion`
  - `-32602`: Resource not found (changed from `-32002`, SEP-2164)
- **Deprecated (12-month window):** Roots, Sampling, Logging, legacy `2024-11-05` HTTP+SSE transport, OAuth Dynamic Client Registration (RFC 7591).

## 3. Live Capture: stdio (`@modelcontextprotocol/server-everything@2.4.1`)

### stderr output (non-protocol logs)
```text
Starting default (STDIO) server...
```

### Raw JSON-RPC frames (stdout, `\n`-delimited)
1. Probe `server/discover` (2026-07-28) -> rejected by 2025-era server:
```json
{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"Method not found"}}
```

2. Unsolicited notification emitted BEFORE the `initialize` response:
```json
{"method":"notifications/tools/list_changed","jsonrpc":"2.0"}
```

3. Legacy `initialize` (`id: 2`) response (protocol `2025-11-25`, `instructions` truncated for readability):
```json
{"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{"listChanged":true},"prompts":{"listChanged":true},"resources":{"subscribe":true,"listChanged":true},"logging":{},"tasks":{"list":{},"cancel":{},"requests":{"tools":{"call":{}}}},"completions":{}},"serverInfo":{"name":"mcp-servers/everything","title":"Everything Reference Server","version":"1.0.0"},"instructions":"# Everything Server – Server Instructions\n..."},"jsonrpc":"2.0","id":2}
```

4. `tools/list` (`id: 3`) — excerpt showing representative `inputSchema`, `annotations`, `execution`, and `outputSchema` fields:
```json
{"result":{"tools":[{"name":"echo","title":"Echo Tool","description":"Echoes back the input string","inputSchema":{"$schema":"[http://json-schema.org/draft-07/schema#](http://json-schema.org/draft-07/schema#)","type":"object","properties":{"message":{"type":"string","description":"Message to echo"}},"required":["message"]},"annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"execution":{"taskSupport":"forbidden"}},{"name":"get-structured-content","title":"Get Structured Content Tool","description":"Returns structured content along with an output schema for client data validation","inputSchema":{"$schema":"[http://json-schema.org/draft-07/schema#](http://json-schema.org/draft-07/schema#)","type":"object","properties":{"location":{"type":"string","enum":["New York","Chicago","Los Angeles"],"description":"Choose city"}},"required":["location"]},"annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"execution":{"taskSupport":"forbidden"},"outputSchema":{"$schema":"[http://json-schema.org/draft-07/schema#](http://json-schema.org/draft-07/schema#)","type":"object","properties":{"temperature":{"type":"number","description":"Temperature in celsius"},"conditions":{"type":"string","description":"Weather conditions description"},"humidity":{"type":"number","description":"Humidity percentage"}},"required":["temperature","conditions","humidity"],"additionalProperties":false}},{"name":"gzip-file-as-resource","title":"GZip File as Resource Tool","description":"Compresses a single file using gzip compression...","inputSchema":{"$schema":"[http://json-schema.org/draft-07/schema#](http://json-schema.org/draft-07/schema#)","type":"object","properties":{"name":{"default":"README.md.gz","type":"string","description":"Name of the output file"},"data":{"default":"[https://raw.githubusercontent.com/modelcontextprotocol/servers/refs/heads/main/README.md](https://raw.githubusercontent.com/modelcontextprotocol/servers/refs/heads/main/README.md)","type":"string","format":"uri","description":"URL or data URI of the file content to compress"},"outputType":{"default":"resourceLink","type":"string","enum":["resourceLink","resource"]}}},"annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":true},"execution":{"taskSupport":"forbidden"}}]},"jsonrpc":"2.0","id":3}
```

5. `resources/list` (`id: 4`) — excerpt:
```json
{"result":{"resources":[{"uri":"demo://resource/static/document/architecture.md","name":"architecture.md","mimeType":"text/markdown","description":"Static document file exposed from /docs: architecture.md"},{"uri":"demo://resource/static/document/startup.md","name":"startup.md","mimeType":"text/markdown","description":"Static document file exposed from /docs: startup.md"}]},"jsonrpc":"2.0","id":4}
```

## 4. Live Capture: Streamable HTTP (`server-everything streamableHttp`, port 3001)

### Probe B — Stateless 2026-07-28 (`server/discover`)
```http
HTTP/1.1 400 Bad Request
X-Powered-By: Express
Access-Control-Allow-Origin: *
Access-Control-Expose-Headers: mcp-session-id,last-event-id,mcp-protocol-version
content-type: application/json
content-length: 99

{"jsonrpc":"2.0","error":{"code":-32000,"message":"Bad Request: Server not initialized"},"id":null}
```

### Probe A — Legacy 2025 (`initialize`)
```http
HTTP/1.1 200 OK
X-Powered-By: Express
Access-Control-Allow-Origin: *
Access-Control-Expose-Headers: mcp-session-id,last-event-id,mcp-protocol-version
cache-control: no-cache, no-transform
connection: keep-alive
content-type: text/event-stream
mcp-session-id: 90a28b2a-4e91-4fe1-b894-660c16668ed2
x-accel-buffering: no
Transfer-Encoding: chunked

id: fe783def-2768-4a47-9d28-e48f24ca11ef
data: 

event: message
id: 77974128-f83d-404a-a6dd-687d290b18b9
data: {"result":{"protocolVersion":"2025-11-25","capabilities":{...},"serverInfo":{"name":"mcp-servers/everything","title":"Everything Reference Server","version":"1.0.0"}},"jsonrpc":"2.0","id":1}
```

### Origin / CORS Note
- Server returned `Access-Control-Allow-Origin: *` by default on `127.0.0.1:3001`. Explicit `Origin: https://evil.example` rejection test to be verified in Phase 4.

## 5. Key Wire Observations for `mcptrip` Implementation
1. **Ecosystem reality:** Even the latest reference server (`@modelcontextprotocol/server-everything@2.4.1`, SDK `1.32.2`) still speaks `2025-11-25` (`initialize` + `mcp-session-id`), confirming that the Legacy 2025 adapter is currently the primary path in the wild.
2. **Demultiplexing by `id` is mandatory:** On `stdio`, servers can emit unsolicited notifications (`notifications/tools/list_changed`, no `id`) *before* replying to an in-flight request. `Session` MUST match responses by request `id` and handle/buffer notifications out of band.
3. **Corrected HTTP era detection rule:** A Legacy 2025 server replies to stateless `server/discover` with HTTP `400` and a valid JSON-RPC error `code: -32000` (`"Bad Request: Server not initialized"`, `id: null`). Therefore, HTTP era detection MUST fall back to Legacy 2025 `initialize` on `-32000` ("not initialized"), `-32601` ("Method not found"), or unknown `400`/`404`/`405`. Only a successful `server/discover` result or 2026-specific error codes (`-32020`, `-32021`, `-32022`) indicate `2026-07-28`.
4. **SSE priming events:** Streamable HTTP `text/event-stream` responses can start with an empty priming event (`data: ` with empty body) before `event: message`. The SSE parser MUST skip empty `data:` lines instead of failing JSON decoding.
5. **`stdio` isolation:** Non-protocol logs (`Starting default (STDIO) server...`) go to `stderr` and must stay strictly separated from the JSON-RPC frame reader on `stdout`.

