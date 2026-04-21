# Ray Dashboard HTTP API 完整参考文档

> 基于 Ray 源码分析，本文档列出了 Ray Dashboard 的所有 HTTP API 端点及调用示例。

## 目录

- [1. 核心 Dashboard 服务](#1-核心-dashboard-服务)
- [2. Job 管理](#2-job-管理)
- [3. 节点管理](#3-节点管理)
- [4. State API](#4-state-api)
- [5. 事件管理](#5-事件管理)
- [6. Reporter/Profiling](#6-reporterprofiling)
- [7. 健康检查](#7-健康检查)
- [8. Metrics 监控](#8-metrics-监控)
- [9. Serve 服务](#9-serve-服务)
- [10. Ray Train](#10-ray-train)
- [11. Ray Data](#11-ray-data)
- [12. 使用统计](#12-使用统计)
- [13. 日志管理](#13-日志管理)

---

## 1. 核心 Dashboard 服务

**源文件**: `python/ray/dashboard/http_server_head.py`

### GET `/`

返回 Dashboard 主页 index.html。

```bash
curl http://localhost:8265/
```

### GET `/favicon.ico`

返回网站图标。

```bash
curl http://localhost:8265/favicon.ico -o favicon.ico
```

### GET `/timezone`

获取当前时区信息。

```bash
curl http://localhost:8265/timezone
```

**响应示例**:
```json
{
  "timezone": "Asia/Shanghai",
  "utc_offset": "+08:00"
}
```

### GET `/api/authentication_mode`

获取认证模式。

```bash
curl http://localhost:8265/api/authentication_mode
```

**响应示例**:
```json
{
  "authentication_mode": "disabled"
}
```

### POST `/api/authenticate`

用户认证接口。

```bash
curl -X POST http://localhost:8265/api/authenticate \
  -H "Authorization: Bearer <your-token>"
```

**响应示例**:
```json
{
  "status": "authenticated",
  "message": "Token is valid"
}
```

---

## 2. Job 管理

### Head 节点 API

**源文件**: `python/ray/dashboard/modules/job/job_head.py`

#### GET `/api/version`

获取 Ray 版本信息。

```bash
curl http://localhost:8265/api/version
```

**响应示例**:
```json
{
  "version": "2",
  "ray_version": "2.9.0",
  "ray_commit": "abc123...",
  "session_name": "session_xxx"
}
```

#### GET `/api/packages/{protocol}/{package_name}`

检查 package 是否存在。

| 参数 | 类型 | 说明 |
|-----|------|------|
| protocol | path | 协议类型 (如 `gcs`) |
| package_name | path | 包名称 |

```bash
curl http://localhost:8265/api/packages/gcs/my_package.zip
```

#### PUT `/api/packages/{protocol}/{package_name}`

上传 package 到 GCS。

```bash
curl -X PUT http://localhost:8265/api/packages/gcs/my_package.zip \
  -H "Content-Type: application/octet-stream" \
  --data-binary @my_package.zip
```

#### GET `/api/jobs/`

列出所有作业。

```bash
curl http://localhost:8265/api/jobs/
```

**响应示例**:
```json
[
  {
    "job_id": "01000000",
    "submission_id": "raysubmit_xxx",
    "status": "SUCCEEDED",
    "entrypoint": "python script.py",
    "message": null,
    "start_time": 1699999999000,
    "end_time": 1700000000000,
    "type": "SUBMISSION"
  }
]
```

#### POST `/api/jobs/`

提交新作业。

**请求体**:
```json
{
  "entrypoint": "python script.py",
  "submission_id": "my_job_001",
  "runtime_env": {
    "working_dir": "./",
    "pip": ["numpy", "pandas"]
  },
  "entrypoint_num_cpus": 1,
  "entrypoint_num_gpus": 0,
  "entrypoint_memory": 0,
  "entrypoint_resources": {}
}
```

```bash
curl -X POST http://localhost:8265/api/jobs/ \
  -H "Content-Type: application/json" \
  -d '{
    "entrypoint": "python script.py",
    "runtime_env": {"pip": ["numpy"]}
  }'
```

**响应示例**:
```json
{
  "job_id": "raysubmit_xxx",
  "submission_id": "raysubmit_xxx"
}
```

#### GET `/api/jobs/{job_or_submission_id}`

获取指定作业信息。

| 参数 | 类型 | 说明 |
|-----|------|------|
| job_or_submission_id | path | 作业 ID 或提交 ID |

```bash
curl http://localhost:8265/api/jobs/raysubmit_xxx
```

**响应示例**:
```json
{
  "job_id": "01000000",
  "submission_id": "raysubmit_xxx",
  "status": "RUNNING",
  "entrypoint": "python script.py",
  "start_time": 1699999999000,
  "end_time": null,
  "type": "SUBMISSION"
}
```

#### DELETE `/api/jobs/{job_or_submission_id}`

删除指定作业。

```bash
curl -X DELETE http://localhost:8265/api/jobs/raysubmit_xxx
```

**响应示例**:
```json
{
  "deleted": true
}
```

#### POST `/api/jobs/{job_or_submission_id}/stop`

停止指定作业。

```bash
curl -X POST http://localhost:8265/api/jobs/raysubmit_xxx/stop
```

**响应示例**:
```json
{
  "stopped": true
}
```

#### GET `/api/jobs/{job_or_submission_id}/logs`

获取作业日志。

```bash
curl http://localhost:8265/api/jobs/raysubmit_xxx/logs
```

**响应示例**:
```json
{
  "logs": "Starting job...\nProcessing...\nDone!"
}
```

#### GET `/api/jobs/{job_or_submission_id}/logs/tail` (WebSocket)

实时追踪作业日志 (WebSocket 连接)。

```bash
# 使用 websocat 工具
websocat ws://localhost:8265/api/jobs/raysubmit_xxx/logs/tail
```

```python
# Python 示例
import asyncio
import aiohttp

async def tail_logs():
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(
            'http://localhost:8265/api/jobs/raysubmit_xxx/logs/tail'
        ) as ws:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    print(msg.data)

asyncio.run(tail_logs())
```

#### GET `/api/component_activities`

获取组件活动信息。

| 参数 | 类型 | 说明 |
|-----|------|------|
| timeout | query | 超时时间（秒），默认 30 |

```bash
curl "http://localhost:8265/api/component_activities?timeout=30"
```

**响应示例**:
```json
{
  "driver": {
    "is_active": "ACTIVE",
    "reason": "Number of active drivers: 1",
    "timestamp": 1699999999.123,
    "last_activity_at": 1699999990.000
  }
}
```

### Agent 节点 API

**源文件**: `python/ray/dashboard/modules/job/job_agent.py`

#### POST `/api/job_agent/jobs/`

在 Agent 上提交作业（内部使用）。

#### POST `/api/job_agent/jobs/{job_or_submission_id}/stop`

在 Agent 上停止作业（内部使用）。

#### DELETE `/api/job_agent/jobs/{job_or_submission_id}`

在 Agent 上删除作业（内部使用）。

#### GET `/api/job_agent/jobs/{job_or_submission_id}/logs`

在 Agent 上获取作业日志（内部使用）。

#### GET `/api/job_agent/jobs/{job_or_submission_id}/logs/tail` (WebSocket)

在 Agent 上追踪作业日志（内部使用）。

---

## 3. 节点管理

**源文件**: `python/ray/dashboard/modules/node/node_head.py`

### GET `/nodes`

获取所有节点信息。

```bash
curl http://localhost:8265/nodes
```

**响应示例**:
```json
{
  "result": true,
  "msg": "Success",
  "data": {
    "summary": [
      {
        "nodeId": "abc123...",
        "nodeManagerAddress": "192.168.1.100",
        "nodeManagerHostname": "node-1",
        "nodeManagerPort": 12345,
        "objectManagerPort": 12346,
        "state": "ALIVE",
        "raylet": {
          "numWorkers": 4,
          "pid": 1234
        }
      }
    ]
  }
}
```

### GET `/nodes/{node_id}`

获取指定节点详情。

| 参数 | 类型 | 说明 |
|-----|------|------|
| node_id | path | 节点 ID (hex 格式) |

```bash
curl http://localhost:8265/nodes/abc123def456...
```

### GET `/logical/actors`

获取所有 Actor 信息。

```bash
curl http://localhost:8265/logical/actors
```

**响应示例**:
```json
{
  "result": true,
  "msg": "Success",
  "data": {
    "actors": {
      "actor_id_1": {
        "actorId": "abc123...",
        "jobId": "01000000",
        "state": "ALIVE",
        "pid": 1234,
        "className": "MyActor",
        "name": "my_actor"
      }
    }
  }
}
```

### GET `/logical/actors/{actor_id}`

获取指定 Actor 详情。

| 参数 | 类型 | 说明 |
|-----|------|------|
| actor_id | path | Actor ID (hex 格式) |

```bash
curl http://localhost:8265/logical/actors/abc123def456...
```

### GET `/test/dump`

测试用：dump 数据中心数据。

```bash
curl http://localhost:8265/test/dump
```

---

## 4. State API

**源文件**: `python/ray/dashboard/modules/state/state_head.py`

### 通用查询参数

所有 State API 列表接口都支持以下通用查询参数：

| 参数 | 类型 | 默认值 | 说明 |
|-----|------|--------|------|
| limit | int | 100 | 返回结果数量限制 |
| timeout | int | 30 | 超时时间（秒） |
| filter_keys | string | - | 过滤字段，逗号分隔 |
| filter_predicates | string | - | 过滤条件，逗号分隔 |
| filter_values | string | - | 过滤值，逗号分隔 |
| detail | bool | false | 是否返回详细信息 |

### GET `/api/v0/actors`

列出所有 Actor。

```bash
# 基本用法
curl http://localhost:8265/api/v0/actors

# 带过滤条件
curl "http://localhost:8265/api/v0/actors?limit=10&detail=true"

# 按状态过滤
curl "http://localhost:8265/api/v0/actors?filter_keys=state&filter_predicates==&filter_values=ALIVE"
```

**响应示例**:
```json
{
  "result": {
    "result": [
      {
        "actor_id": "abc123...",
        "state": "ALIVE",
        "class_name": "MyActor",
        "name": "my_actor",
        "pid": 1234,
        "node_id": "def456..."
      }
    ],
    "total": 10,
    "num_after_truncation": 10,
    "num_filtered": 10
  }
}
```

### GET `/api/v0/jobs`

列出所有作业。

```bash
curl http://localhost:8265/api/v0/jobs
```

### GET `/api/v0/nodes`

列出所有节点。

```bash
curl http://localhost:8265/api/v0/nodes
```

**响应示例**:
```json
{
  "result": {
    "result": [
      {
        "node_id": "abc123...",
        "node_ip": "192.168.1.100",
        "state": "ALIVE",
        "resources_total": {"CPU": 8, "memory": 16000000000}
      }
    ]
  }
}
```

### GET `/api/v0/placement_groups`

列出所有 Placement Groups。

```bash
curl http://localhost:8265/api/v0/placement_groups
```

### GET `/api/v0/workers`

列出所有 Worker。

```bash
curl "http://localhost:8265/api/v0/workers?detail=true"
```

### GET `/api/v0/tasks`

列出所有任务。

```bash
curl "http://localhost:8265/api/v0/tasks?limit=50"

# 按任务名过滤
curl "http://localhost:8265/api/v0/tasks?filter_keys=name&filter_predicates==&filter_values=my_task"
```

### GET `/api/v0/objects`

列出所有对象。

```bash
curl http://localhost:8265/api/v0/objects
```

### GET `/api/v0/runtime_envs`

列出所有运行时环境。

```bash
curl http://localhost:8265/api/v0/runtime_envs
```

### GET `/api/v0/logs`

列出日志文件。

| 参数 | 类型 | 说明 |
|-----|------|------|
| node_id | query | 节点 ID（必填，与 node_ip 二选一） |
| node_ip | query | 节点 IP（必填，与 node_id 二选一） |
| glob | query | 文件名匹配模式，默认 `*` |
| timeout | query | 超时时间（秒），默认 30 |

```bash
curl "http://localhost:8265/api/v0/logs?node_ip=192.168.1.100&glob=*.log"
```

### GET `/api/v0/logs/{media_type}` (Stream)

流式获取日志。

| 参数 | 类型 | 说明 |
|-----|------|------|
| media_type | path | 媒体类型 (`file` 或 `stream`) |
| node_id | query | 节点 ID |
| node_ip | query | 节点 IP |
| filename | query | 日志文件名 |
| actor_id | query | Actor ID |
| task_id | query | Task ID |
| submission_id | query | 提交 ID |
| pid | query | 进程 ID |
| lines | query | 返回行数，默认 1000 |
| interval | query | 轮询间隔 |
| suffix | query | 文件后缀，默认 `out` |
| filter_ansi_code | query | 是否过滤 ANSI 转义码 |

```bash
# 获取特定文件日志
curl "http://localhost:8265/api/v0/logs/file?node_ip=192.168.1.100&filename=raylet.out&lines=100"

# 获取 Actor 日志
curl "http://localhost:8265/api/v0/logs/file?actor_id=abc123&lines=500"

# 获取任务日志
curl "http://localhost:8265/api/v0/logs/file?task_id=def456&attempt_number=0"
```

### GET `/api/v0/tasks/summarize`

任务摘要。

```bash
curl http://localhost:8265/api/v0/tasks/summarize
```

**响应示例**:
```json
{
  "result": {
    "summary": {
      "RUNNING": 5,
      "PENDING": 10,
      "FINISHED": 100
    }
  }
}
```

### GET `/api/v0/actors/summarize`

Actor 摘要。

```bash
curl http://localhost:8265/api/v0/actors/summarize
```

### GET `/api/v0/objects/summarize`

对象摘要。

```bash
curl http://localhost:8265/api/v0/objects/summarize
```

### GET `/api/v0/tasks/timeline`

任务时间线（用于 Chrome Tracing 可视化）。

| 参数 | 类型 | 说明 |
|-----|------|------|
| job_id | query | 作业 ID |
| download | query | 是否下载为文件（设为 `1`） |

```bash
# 获取时间线 JSON
curl "http://localhost:8265/api/v0/tasks/timeline?job_id=01000000"

# 下载为文件
curl "http://localhost:8265/api/v0/tasks/timeline?job_id=01000000&download=1" -o timeline.json
```

### GET `/api/v0/delay/{delay_s}`

测试用：延迟响应。

```bash
curl http://localhost:8265/api/v0/delay/5
```

---

## 5. 事件管理

**源文件**: `python/ray/dashboard/modules/event/event_head.py`

### POST `/report_events`

上报事件。

**请求体**: JSON 数组，包含事件字符串

```bash
curl -X POST http://localhost:8265/report_events \
  -H "Content-Type: application/json" \
  -d '["event_string_1", "event_string_2"]'
```

**响应示例**:
```json
{
  "result": true,
  "msg": "",
  "data": {
    "success": true
  }
}
```

### GET `/events`

获取事件列表。

| 参数 | 类型 | 说明 |
|-----|------|------|
| job_id | query | 作业 ID（可选，不传则返回所有事件） |

```bash
# 获取所有事件
curl http://localhost:8265/events

# 获取特定作业的事件
curl "http://localhost:8265/events?job_id=01000000"
```

**响应示例**:
```json
{
  "result": true,
  "msg": "All events fetched.",
  "data": {
    "events": {
      "01000000": [
        {
          "event_id": "evt_001",
          "timestamp": 1699999999,
          "severity": "INFO",
          "message": "Job started"
        }
      ]
    }
  }
}
```

### GET `/api/v0/cluster_events`

列出集群事件（支持 State API 通用查询参数）。

```bash
curl "http://localhost:8265/api/v0/cluster_events?limit=100"
```

**响应示例**:
```json
{
  "result": {
    "result": [
      {
        "event_id": "evt_001",
        "timestamp": 1699999999,
        "time": "2023-11-14 12:00:00",
        "severity": "INFO",
        "message": "Node added"
      }
    ],
    "total": 50
  }
}
```

---

## 6. Reporter/Profiling

**源文件**: `python/ray/dashboard/modules/reporter/reporter_head.py`

### GET `/api/v0/cluster_metadata`

获取集群元数据。

```bash
curl http://localhost:8265/api/v0/cluster_metadata
```

**响应示例**:
```json
{
  "result": true,
  "msg": "",
  "data": {
    "cluster_id": "abc123...",
    "ray_version": "2.9.0",
    "python_version": "3.9.0"
  }
}
```

### GET `/api/cluster_status`

获取集群状态。

| 参数 | 类型 | 说明 |
|-----|------|------|
| format | query | 设为 `1` 返回格式化输出 |

```bash
# 基本状态
curl http://localhost:8265/api/cluster_status

# 格式化输出
curl "http://localhost:8265/api/cluster_status?format=1"
```

**响应示例**:
```json
{
  "result": true,
  "msg": "Got cluster status.",
  "data": {
    "autoscaling_status": "...",
    "autoscaling_error": null,
    "cluster_status": {
      "active_nodes": {"head": 1, "worker": 3},
      "pending_nodes": []
    }
  }
}
```

### GET `/task/traceback`

获取任务调用栈。

| 参数 | 类型 | 说明 |
|-----|------|------|
| task_id | query | 任务 ID（必填） |
| attempt_number | query | 尝试次数（必填） |
| node_id | query | 节点 ID（必填） |
| native | query | 是否使用原生分析，设为 `1` 启用 |

```bash
curl "http://localhost:8265/task/traceback?task_id=abc123&attempt_number=0&node_id=def456"
```

### GET `/task/cpu_profile`

获取任务 CPU 分析（火焰图）。

| 参数 | 类型 | 说明 |
|-----|------|------|
| task_id | query | 任务 ID（必填） |
| attempt_number | query | 尝试次数（必填） |
| node_id | query | 节点 ID（必填） |
| duration | query | 分析持续时间（秒），默认 5，最大 60 |
| format | query | 输出格式，默认 `flamegraph` |
| native | query | 是否使用原生分析，设为 `1` 启用 |

```bash
curl "http://localhost:8265/task/cpu_profile?task_id=abc123&attempt_number=0&node_id=def456&duration=10"
```

### GET `/worker/traceback`

获取 Worker 调用栈。

| 参数 | 类型 | 说明 |
|-----|------|------|
| pid | query | 进程 ID（必填） |
| ip | query | 节点 IP（与 node_id 二选一） |
| node_id | query | 节点 ID（与 ip 二选一） |
| native | query | 是否使用原生分析，设为 `1` 启用 |

```bash
curl "http://localhost:8265/worker/traceback?pid=1234&ip=192.168.1.100"

# 或使用 node_id
curl "http://localhost:8265/worker/traceback?pid=1234&node_id=abc123"
```

### GET `/worker/cpu_profile`

获取 Worker CPU 分析（火焰图）。

| 参数 | 类型 | 说明 |
|-----|------|------|
| pid | query | 进程 ID（必填） |
| ip | query | 节点 IP（与 node_id 二选一） |
| node_id | query | 节点 ID（与 ip 二选一） |
| duration | query | 分析持续时间（秒），默认 5，最大 60 |
| format | query | 输出格式，默认 `flamegraph` |
| native | query | 是否使用原生分析，设为 `1` 启用 |

```bash
curl "http://localhost:8265/worker/cpu_profile?pid=1234&ip=192.168.1.100&duration=10"
```

### GET `/worker/gpu_profile`

获取 Worker GPU 分析（Torch 特定）。

| 参数 | 类型 | 说明 |
|-----|------|------|
| pid | query | 进程 ID（必填） |
| ip | query | 节点 IP（与 node_id 二选一） |
| node_id | query | 节点 ID（与 ip 二选一） |
| num_iterations | query | 分析的训练步数，默认 4 |

```bash
curl "http://localhost:8265/worker/gpu_profile?pid=1234&ip=192.168.1.100&num_iterations=10"
```

### GET `/memory_profile`

获取内存分析。

**方式一：通过 Worker**

| 参数 | 类型 | 说明 |
|-----|------|------|
| pid | query | 进程 ID（必填） |
| ip | query | 节点 IP（与 node_id 二选一） |
| node_id | query | 节点 ID（与 ip 二选一） |
| duration | query | 分析持续时间（秒），默认 10 |
| format | query | 输出格式，默认 `flamegraph` |
| native | query | 是否使用原生分析，设为 `1` 启用 |
| leaks | query | 是否检测内存泄漏，设为 `1` 启用 |
| trace_python_allocators | query | 是否追踪 Python 分配器 |

```bash
curl "http://localhost:8265/memory_profile?pid=1234&ip=192.168.1.100&duration=15"
```

**方式二：通过 Task**

| 参数 | 类型 | 说明 |
|-----|------|------|
| task_id | query | 任务 ID（必填） |
| attempt_number | query | 尝试次数（必填） |
| node_id | query | 节点 ID（必填） |

```bash
curl "http://localhost:8265/memory_profile?task_id=abc123&attempt_number=0&node_id=def456"
```

### GET `/api/gcs_healthz`

GCS 健康检查。

```bash
curl http://localhost:8265/api/gcs_healthz
```

**响应**:
- 成功: `200 OK` - "success"
- 失败: `503 Service Unavailable`

### GET `/api/prometheus/sd`

Prometheus 服务发现（HTTP SD 格式）。

```bash
curl http://localhost:8265/api/prometheus/sd
```

**响应示例**:
```json
[
  {
    "targets": ["192.168.1.100:8080", "192.168.1.101:8080"],
    "labels": {
      "__meta_ray_cluster": "default",
      "__meta_ray_node_type": "worker"
    }
  }
]
```

---

## 7. 健康检查

**源文件**: `python/ray/dashboard/modules/reporter/healthz_agent.py`

### GET `/api/local_raylet_healthz`

本地 Raylet 健康检查。

```bash
curl http://localhost:8265/api/local_raylet_healthz
```

**响应**:
- 成功: `200 OK`
- 失败: `503 Service Unavailable`

### GET `/api/healthz`

统一健康检查接口。

```bash
curl http://localhost:8265/api/healthz
```

**响应**:
- 成功: `200 OK`
- 失败: `503 Service Unavailable`

---

## 8. Metrics 监控

**源文件**: `python/ray/dashboard/modules/metrics/metrics_head.py`

### GET `/api/grafana_health`

Grafana 健康检查。

```bash
curl http://localhost:8265/api/grafana_health
```

**响应示例**:
```json
{
  "result": true,
  "msg": "Grafana is healthy",
  "data": {
    "grafana_host": "http://localhost:3000",
    "dashboard_uids": {
      "default": "rayDefaultDashboard",
      "serve": "rayServeDashboard"
    }
  }
}
```

### GET `/api/prometheus_health`

Prometheus 健康检查。

```bash
curl http://localhost:8265/api/prometheus_health
```

**响应示例**:
```json
{
  "result": true,
  "msg": "Prometheus is healthy",
  "data": {
    "prometheus_host": "http://localhost:9090"
  }
}
```

---

## 9. Serve 服务

**源文件**: `python/ray/dashboard/modules/serve/serve_head.py`

### GET `/api/ray/version`

获取 Ray 版本（Serve 模块）。

```bash
curl http://localhost:8265/api/ray/version
```

**响应示例**:
```json
{
  "version": "2",
  "ray_version": "2.9.0",
  "ray_commit": "abc123...",
  "session_name": "session_xxx"
}
```

### GET `/api/serve/applications/`

获取 Serve 应用详情。

| 参数 | 类型 | 说明 |
|-----|------|------|
| api_type | query | API 类型过滤 |

```bash
curl http://localhost:8265/api/serve/applications/
```

**响应示例**:
```json
{
  "deploy_mode": "MULTI_APP",
  "controller_info": {
    "actor_id": "abc123...",
    "actor_name": "SERVE_CONTROLLER_ACTOR"
  },
  "proxy_location": "EveryNode",
  "http_options": {
    "host": "0.0.0.0",
    "port": 8000
  },
  "applications": {
    "app1": {
      "name": "app1",
      "status": "RUNNING",
      "route_prefix": "/app1",
      "deployments": {
        "Deployment1": {
          "name": "Deployment1",
          "status": "HEALTHY",
          "replica_states": {"RUNNING": 2}
        }
      }
    }
  }
}
```

### PUT `/api/serve/applications/`

部署 Serve 应用。

**请求体**:
```json
{
  "applications": [
    {
      "name": "app1",
      "route_prefix": "/app1",
      "import_path": "my_module:deployment",
      "deployments": [
        {
          "name": "Deployment1",
          "num_replicas": 2,
          "ray_actor_options": {
            "num_cpus": 1
          }
        }
      ]
    }
  ],
  "http_options": {
    "host": "0.0.0.0",
    "port": 8000
  },
  "proxy_location": "EveryNode"
}
```

```bash
curl -X PUT http://localhost:8265/api/serve/applications/ \
  -H "Content-Type: application/json" \
  -d '{
    "applications": [
      {
        "name": "app1",
        "import_path": "my_module:deployment"
      }
    ]
  }'
```

### DELETE `/api/serve/applications/`

删除所有 Serve 应用（关闭 Serve）。

```bash
curl -X DELETE http://localhost:8265/api/serve/applications/
```

### POST `/api/v1/applications/{application_name}/deployments/{deployment_name}/scale`

扩缩容指定 Deployment。

| 参数 | 类型 | 说明 |
|-----|------|------|
| application_name | path | 应用名称 |
| deployment_name | path | Deployment 名称 |

**请求体**:
```json
{
  "target_num_replicas": 5
}
```

```bash
curl -X POST http://localhost:8265/api/v1/applications/app1/deployments/Deployment1/scale \
  -H "Content-Type: application/json" \
  -d '{"target_num_replicas": 5}'
```

**响应示例**:
```json
{
  "message": "Scaling request received. Deployment will get scaled asynchronously."
}
```

---

## 10. Ray Train

**源文件**: `python/ray/dashboard/modules/train/train_head.py`

### GET `/api/train/v2/runs/v1`

获取 Train V2 运行列表（新格式）。

```bash
curl http://localhost:8265/api/train/v2/runs/v1
```

### GET `/api/train/v2/runs`

获取 Train V1 运行列表（旧格式）。

```bash
curl http://localhost:8265/api/train/v2/runs
```

**响应示例**:
```json
{
  "runs": [
    {
      "id": "run_001",
      "name": "my_training",
      "status": "RUNNING",
      "start_time": 1699999999,
      "metrics": {
        "loss": 0.1,
        "accuracy": 0.95
      }
    }
  ]
}
```

---

## 11. Ray Data

**源文件**: `python/ray/dashboard/modules/data/data_head.py`

### GET `/api/data/datasets/{job_id}`

获取指定作业的数据集信息。

| 参数 | 类型 | 说明 |
|-----|------|------|
| job_id | path | 作业 ID |

```bash
curl http://localhost:8265/api/data/datasets/01000000
```

**响应示例**:
```json
{
  "datasets": [
    {
      "name": "my_dataset",
      "state": "FINISHED",
      "progress": 100,
      "total_rows": 1000000,
      "operators": [
        {
          "name": "Read",
          "progress": 100
        },
        {
          "name": "Map",
          "progress": 100
        }
      ]
    }
  ]
}
```

---

## 12. 使用统计

**源文件**: `python/ray/dashboard/modules/usage_stats/usage_stats_head.py`

### GET `/usage_stats_enabled`

获取使用统计开启状态。

```bash
curl http://localhost:8265/usage_stats_enabled
```

**响应示例**:
```json
{
  "result": true,
  "msg": "",
  "data": {
    "usage_stats_enabled": true,
    "usage_stats_prompt_enabled": false
  }
}
```

### GET `/cluster_id`

获取集群 ID。

```bash
curl http://localhost:8265/cluster_id
```

**响应示例**:
```json
{
  "result": true,
  "msg": "",
  "data": {
    "cluster_id": "abc123def456..."
  }
}
```

---

## 13. 日志管理

**源文件**: `python/ray/dashboard/modules/log/log_agent.py`

### GET `/logs` (静态路由)

静态日志文件目录访问。

```bash
# 列出日志目录
curl http://localhost:8265/logs/

# 获取特定日志文件
curl http://localhost:8265/logs/raylet.out
```

---

## API 端点汇总表

| 类别 | 端点数量 |
|------|---------|
| 核心服务 | 5 |
| Job 管理 (Head + Agent) | 16 |
| 节点管理 | 5 |
| State API | 15 |
| 事件管理 | 3 |
| Reporter/Profiling | 10 |
| 健康检查 | 2 |
| Metrics | 2 |
| Serve | 5 |
| Train | 2 |
| Data | 1 |
| Usage Stats | 2 |
| 日志管理 | 1 |
| **总计** | **~69** |

---

## Python SDK 调用示例

```python
import requests
import json

DASHBOARD_URL = "http://localhost:8265"

# 获取版本信息
def get_version():
    resp = requests.get(f"{DASHBOARD_URL}/api/version")
    return resp.json()

# 提交作业
def submit_job(entrypoint, runtime_env=None):
    data = {"entrypoint": entrypoint}
    if runtime_env:
        data["runtime_env"] = runtime_env
    resp = requests.post(f"{DASHBOARD_URL}/api/jobs/", json=data)
    return resp.json()

# 获取作业状态
def get_job_status(job_id):
    resp = requests.get(f"{DASHBOARD_URL}/api/jobs/{job_id}")
    return resp.json()

# 列出所有 Actor
def list_actors(limit=100, detail=False):
    params = {"limit": limit, "detail": str(detail).lower()}
    resp = requests.get(f"{DASHBOARD_URL}/api/v0/actors", params=params)
    return resp.json()

# 获取集群状态
def get_cluster_status():
    resp = requests.get(f"{DASHBOARD_URL}/api/cluster_status")
    return resp.json()

# 健康检查
def health_check():
    resp = requests.get(f"{DASHBOARD_URL}/api/healthz")
    return resp.status_code == 200

# 使用示例
if __name__ == "__main__":
    print("Version:", get_version())
    print("Cluster Status:", get_cluster_status())
    print("Actors:", list_actors(limit=10))
```

---

## 注意事项

1. **默认端口**: Ray Dashboard 默认运行在 `8265` 端口
2. **认证**: 如果启用了 Token 认证，需要在请求头中添加 `Authorization: Bearer <token>`
3. **超时**: 大多数 API 默认超时为 30 秒，可通过 `timeout` 参数调整
4. **速率限制**: State API 有并发请求限制，可通过 `RAY_STATE_SERVER_MAX_HTTP_REQUEST` 环境变量配置

---

*文档生成时间: 2026-02-10*
*基于 Ray 源码版本: master*
