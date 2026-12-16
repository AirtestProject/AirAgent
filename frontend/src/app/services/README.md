# Services layout

`src/app/services/` is grouped by Feature / ownership (not by Angular `providers` tree). Most services stay `providedIn: 'root'`.

| Folder | Scope |
|--------|--------|
| `core/` | HTTP, WebSocket, user / role, global state, IM, plugin bridge, S3 |
| `chat/` | Chat state, WS stream, input, multi-agent API, context queue |
| `data-dashboard/` | Data dashboard HTTP / WS / group switch |
| `task-dashboard/` | Task dashboard + TestAgent execution |
| `digital-worker/` | Digital worker API / state / WS |
| `scheduled-task/` | Scheduled tasks |
| `settings/` | Settings tabs APIs (skills, models, connectors, …) |
| `system-admin/` | Super-admin config |
| `preview/` | Resource preview, reports, knowledge review |
| `live-stream/` | Floating live panel store / bridge / TaskInfo bus |

Do **not** put `*.service.ts` under `components/<feature>/services`.
