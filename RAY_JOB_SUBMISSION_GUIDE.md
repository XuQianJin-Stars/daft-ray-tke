# Ray JobSubmission 远程提交使用指南

本文档记录如何从本地机器，通过 Ray Dashboard HTTP 接口（Jobs API / `JobSubmissionClient`）向位于 TKE 上的 KubeRay 集群提交作业。

> 适用场景：本地开发机 ↔ 远端 KubeRay 集群，且集群仅通过 `kubectl port-forward` 暴露了 **8265 Dashboard 端口**（这里被映射成公网 `114.132.197.74:8081`）。

---

## 1. 背景：为什么不用 Ray Client (`ray://`)

| 方式 | 依赖端口 | 版本要求 | 是否推荐 |
|---|---|---|---|
| **Ray Client** `ray.init("ray://host:10001")` | 10001 gRPC + 后续随机端口（GCS/agent） | 客户端与集群 **Python & Ray 版本严格对齐** | ❌ 过 NAT/LB 易 hang，生产不推荐 |
| **Jobs API** `JobSubmissionClient("http://host:8265")` | 仅 **8265** HTTP | 客户端只需要 `ray[default]` 安装，版本容忍度高 | ✅ 官方推荐 |

当前环境 `kubectl port-forward --address=0.0.0.0 service/raycluster-kuberay-head-svc 8081:8265` 只映射了 Dashboard 一个端口，**只能走 Jobs API**。

集群信息（来自已跑通的 job）：
- head: `raycluster-kuberay-head-5zq99` @ `10.0.0.129`
- workers: `10.0.0.148`、`10.0.0.233`、`10.0.0.54`
- 资源总量：`CPU=10, GPU=1 (T4), memory=30 GB`
- Python 3.12.9 / Ray 2.53.0 / daft 0.7.9

---

## 2. 一次性环境准备

本地需要一个干净 venv，安装与集群**主版本一致**的 Python 和 Ray：

```bash
 cd /opt/sourcecode/cos/daft-ray-tke
 python3 -m venv .venv-ray
 . .venv-ray/bin/activate
 pip install --upgrade pip
 pip install "ray[default]==2.53.0" "daft==0.7.9"
```

> `ray[default]` **必需**。仅装 `ray` 或 `ray[client]` 会在构造 `JobSubmissionClient` 时报：
> `RuntimeError: The Ray jobs CLI & SDK require the ray[default] installation`

验证：

```bash
 python -c "import ray, daft; print('ray', ray.__version__, 'daft', daft.__version__)"
# ray 2.53.0 daft 0.7.9
```

验证 Dashboard 连通：

```bash
 curl -sS http://114.132.197.74:8081/api/version
# {"version": "4", "ray_version": "2.53.0", ...}
```

---

## 3. 核心提交模式

每个作业是**单个 Python 文件**，本地运行时自动提交到集群，集群内运行时执行业务逻辑。通过环境变量 `_RAY_JOB_INSIDE_CLUSTER` 区分身份：

```
本地 python xxx.py ──→ 检测无 _MARKER ──→ submit 分支：打包上传 + Jobs API 提交
                                             ↓
集群 driver 启动 xxx.py ──→ 检测有 _MARKER ──→ job 分支：ray.init("auto") + 业务逻辑
```

### 关键要点

1. 所有脚本都在 `ray_scripts/` 目录下，**本地直接 `python ray_scripts/xxx.py` 运行即可**。
2. 集群里执行时 driver 必须 `ray.init(address="auto")`，不要写 `ray://`。
3. `working_dir` 会整目录打包上传到集群的 GCS，用 `excludes` 排除 venv、notebook checkpoint 等大文件。
4. 秘钥只通过 `runtime_env.env_vars` 注入，**不要**硬编码到脚本或 notebook。

---

## 4. 最小验证：`min.py`

目的：只验证"本地 → Dashboard → 集群 driver → remote task"全链路。

### `ray_scripts/min.py`

```python
"""
最小 Ray Job：本地运行 → 自动提交到集群并回显日志；
          集群里运行 → 执行 job 体（打印资源 + 跑 3 个 remote task）。
"""
import os, sys

_MARKER = "_RAY_JOB_INSIDE_CLUSTER"

def run_job():
    import socket, ray
    print("driver host:", socket.gethostname())
    print("python:", sys.version.split()[0])
    print("ray:", ray.__version__)
    ray.init(address="auto")
    print("resources:", ray.cluster_resources())

    @ray.remote
    def where_am_i():
        import socket, sys as _sys
        return {"host": socket.gethostname(), "py": _sys.version.split()[0]}
    print("remote:", ray.get([where_am_i.remote() for _ in range(3)]))

def submit_job():
    import time
    from ray.job_submission import JobSubmissionClient, JobStatus
    dashboard = os.environ.get("RAY_DASHBOARD", "http://114.132.197.74:8081")
    here = os.path.dirname(os.path.abspath(__file__))
    client = JobSubmissionClient(dashboard)
    job_id = client.submit_job(
        entrypoint=f"python {os.path.basename(__file__)}",
        runtime_env={
            "working_dir": here,
            "excludes": [".venv-ray/**", "*.ipynb", "*.ipynb_checkpoints/**"],
            "env_vars": {_MARKER: "1"},
        },
    )
    print("job_id:", job_id)
    last = 0
    while True:
        s = client.get_job_status(job_id)
        logs = client.get_job_logs(job_id)
        if len(logs) > last:
            sys.stdout.write(logs[last:]); sys.stdout.flush()
            last = len(logs)
        if s in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.STOPPED}:
            print(f"\n=== final: {s} ==="); break
        time.sleep(2)

if __name__ == "__main__":
    if os.environ.get(_MARKER) == "1":
        run_job()
    else:
        submit_job()
```

### 运行

```bash
 cd /opt/sourcecode/cos/daft-ray-tke
 . .venv-ray/bin/activate
 python ray_scripts/min.py
```

### 预期输出（截选）

```
job_id: raysubmit_XXXXXXXXXXXXXXXX
driver host: raycluster-kuberay-head-5zq99
python: 3.12.9
ray: 2.53.0
Connecting to existing Ray cluster at address: 10.0.0.129:6379...
resources: {'CPU': 10.0, 'GPU': 1.0, 'accelerator_type:T4': 1.0, ...}
remote: [
  {'host': 'raycluster-kuberay-head-5zq99', 'py': '3.12.9'},
  {'host': 'raycluster-kuberay-cpu-worker-group-worker-c852r', 'py': '3.12.9'},
  {'host': 'raycluster-kuberay-cpu-worker-group-worker-wnc97', 'py': '3.12.9'},
]
=== final: SUCCEEDED ===
```

> 第一次提交会 `Uploading package gcs://_ray_pkg_xxx.zip`；后续相同内容会显示 `already exists, skipping upload`，自动走增量。

---

## 5. 实战：`daft_cos.py`（daft 读 COS）

目的：在集群里用 **Ray runner** 的 daft 读取 COS 上的 parquet。

### `ray_scripts/daft_cos.py`

```python
"""
Daft 读 COS parquet 的 Ray Job。
  本地运行 → 自动提交到集群并回显日志；
  集群里运行 → 执行 job 体（ray init + daft read_parquet）。
"""
import os, sys

_MARKER = "_RAY_JOB_INSIDE_CLUSTER"

def run_job():
    os.environ["PYTHONWARNINGS"] = "ignore::DeprecationWarning"
    import daft, ray
    ray.init(address="auto")
    print("ray cluster resources:", ray.cluster_resources())
    io_config = daft.io.IOConfig(
        cos=daft.io.CosConfig(
            region=os.environ.get("COS_REGION", "ap-guangzhou"),
            secret_id=os.environ["COS_SECRET_ID"],
            secret_key=os.environ["COS_SECRET_KEY"],
        )
    )
    daft.set_runner_ray()
    daft.set_planning_config(default_io_config=io_config)
    df = daft.read_parquet("cos://b-1253121517/test.parquet", io_config=io_config)
    df.explain()
    result = df.collect()
    result.show(2)
    print("rows:", len(result))

def submit_job():
    import time
    from ray.job_submission import JobSubmissionClient, JobStatus
    dashboard = os.environ.get("RAY_DASHBOARD", "http://114.132.197.74:8081")
    here = os.path.dirname(os.path.abspath(__file__))
    client = JobSubmissionClient(dashboard)
    job_id = client.submit_job(
        entrypoint=f"python {os.path.basename(__file__)}",
        runtime_env={
            "working_dir": here,
            "excludes": [".venv-ray/**", "*.ipynb", "*.ipynb_checkpoints/**"],
            "env_vars": {
                _MARKER: "1",
                "COS_REGION": os.environ.get("COS_REGION", "ap-guangzhou"),
                "COS_SECRET_ID": os.environ["COS_SECRET_ID"],
                "COS_SECRET_KEY": os.environ["COS_SECRET_KEY"],
            },
        },
    )
    print("submitted job_id:", job_id)
    print("dashboard:", f"{dashboard}/#/jobs/{job_id}")
    last = 0
    while True:
        status = client.get_job_status(job_id)
        logs = client.get_job_logs(job_id)
        if len(logs) > last:
            sys.stdout.write(logs[last:]); sys.stdout.flush()
            last = len(logs)
        if status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.STOPPED}:
            print(f"\n=== final status: {status} ==="); break
        time.sleep(2)

if __name__ == "__main__":
    if os.environ.get(_MARKER) == "1":
        run_job()
    else:
        submit_job()
```

### 运行

```bash
 cd /opt/sourcecode/cos/daft-ray-tke
 . .venv-ray/bin/activate
 export COS_REGION='ap-guangzhou'
 export COS_SECRET_ID='<你的 SecretId>'
 export COS_SECRET_KEY='<你的 SecretKey>'
 python ray_scripts/daft_cos.py
```

### 预期输出（截选）

```
submitted job_id: raysubmit_zCRhSsXqu4LTgY49
dashboard: http://114.132.197.74:8081/#/jobs/raysubmit_zCRhSsXqu4LTgY49
Connecting to existing Ray cluster at address: 10.0.0.129:6379...
== Unoptimized Logical Plan ==
  GlobScanOperator
    Glob paths = [cos://b-1253121517/test.parquet]
    ...
╭───────┬────────────────────────────────╮
│ id    ┆ emb                            │
│ Int64 ┆ List[Float32]                  │
╞═══════╪════════════════════════════════╡
│ 0     ┆ [-0.11069612, 0.087837465, …]  │
│ 1     ┆ [ 0.1934351,  0.34102306, …]   │
╰───────┴────────────────────────────────╯
rows: 1000
=== final status: SUCCEEDED ===
```

---

## 6. 等价的 CLI 用法

不想写 `submit_*.py` 脚本时，`ray job` CLI 完全等价：

```bash
 export RAY_ADDRESS='http://114.132.197.74:8081'

# 提交（working-dir 与脚本里的 working_dir 作用一致）
 ray job submit --working-dir ray_scripts \
   --runtime-env-json '{"env_vars":{"_RAY_JOB_INSIDE_CLUSTER":"1","COS_SECRET_ID":"'"$COS_SECRET_ID"'","COS_SECRET_KEY":"'"$COS_SECRET_KEY"'","COS_REGION":"ap-guangzhou"}}' \
   -- python daft_cos.py

# 列出所有 job
 ray job list

# 跟随日志
 ray job logs <job_id> --follow

# 停止
 ray job stop <job_id>

# 查看状态
 ray job status <job_id>
```

---

## 7. 常见错误与排查

### 7.1 `ray client connection timeout`（连 10001 被卡死）

**原因**：走了 Ray Client 模式，但后端没有正确转发全部端口。
**解决**：改用 Jobs API（本文方案）。不要在本地 `ray.init("ray://...")`。

---

### 7.2 `RuntimeError: The Ray jobs CLI & SDK require the ray[default] installation`

**解决**：

```bash
 pip install "ray[default]==2.53.0"
```

---

### 7.3 `AssertionError: Module: http does not have ClientBuilder`

**原因**：在集群外直接设置了 `RAY_ADDRESS=http://...`，然后 `ray.init("auto")` 把 HTTP URL 当成 Client URL 解析炸了。
**解决**：通过 `python ray_scripts/daft_cos.py` 正常运行即可，脚本会自动走 Jobs API 提交到集群。

---

### 7.4 `System error: Ray has not been started yet. Trying to use state API before ray.init()`

**原因**：作业脚本里调了 `ray.cluster_resources()` 但没有先 `ray.init(address="auto")`。
**解决**：任何用到 ray 状态 API 的地方，都必须先 `ray.init(address="auto")`。

---

### 7.5 `AttributeError: module 'daft.context' has no attribute 'set_runner_ray'`

**原因**：daft 0.7.9 里 API 改到顶层。
**解决**：

```python
# 旧（≤0.3）
daft.context.set_runner_ray()
# 新（0.7.x）
daft.set_runner_ray()
```

对应的"切回本地 runner"：`daft.set_runner_native()`。

---

### 7.6 Job 卡在 `Runtime env is setting up` 很久

**原因**：`working_dir` 太大（把 venv 或大数据文件打进去了），或 `pip` 里的包需要从外网拉。
**解决**：
- 补充 `excludes` 过滤掉 `.venv*/**`、`.git/**`、`*.parquet` 等大目录/文件。
- 尽量不用 `pip`，让集群镜像预装好依赖（当前镜像已带 daft 0.7.9）。

---

## 8. 停止集群上的 Job / Driver

### 8.1 先认清两类 Job

Ray Dashboard 上出现的 Job 其实有两种完全不同的类型，kill 方式也不一样：

| 类型 | id 形式 | 来源 | 是否能用 `ray job stop` |
|---|---|---|---|
| `SUBMISSION` | `raysubmit_xxx` | 通过 Jobs API / `ray job submit` 提交 | ✅ 可以 |
| `DRIVER` | 8 位 hex，如 `12000000` | `ray.init()` 直连 / `ray://` Client Server / 集群内起的 driver | ❌ 不行，会报 `400 Can only stop submission type jobs.` |

**怎么判断？** 打开 Dashboard URL，或直接查 REST API：

```bash
 curl -sS 'http://114.132.197.74:8081/api/jobs/' \
   | python3 -c "import json,sys; [print(j.get('type'), j.get('job_id') or j.get('submission_id'), j.get('status'), j.get('entrypoint')) for j in json.load(sys.stdin)]"
```

输出示例：
```
SUBMISSION raysubmit_M6CMwEJEbatuf6M2 SUCCEEDED python min.py
DRIVER     12000000                    RUNNING   python3.12 -m ray.util.client.server ...
```

### 8.2 停 `SUBMISSION` 类型 —— 直接用 Jobs API

本地就能做，走 Dashboard HTTP：

```bash
 ray job stop <raysubmit_xxx> --address http://114.132.197.74:8081
# 或在 Python 里：
# from ray.job_submission import JobSubmissionClient
# JobSubmissionClient("http://114.132.197.74:8081").stop_job("raysubmit_xxx")
```

### 8.3 停 `DRIVER` 类型 / 杀 Actor —— `kill.py`

Driver 类型的 job（典型就是残留的 Ray Client Server）和 Actor 都必须**从集群内部**处理。`ray_scripts/kill.py` 是一个自提交脚本——本地运行时自动通过 Jobs API 把自己提交到集群执行，通过 `--job` / `--actor` 区分目标：

**使用方式**：

```bash
 cd /opt/sourcecode/cos/daft-ray-tke && . .venv-ray/bin/activate

 # 杀 DRIVER 类 Job
 python ray_scripts/kill.py --job 12000000

 # 杀 Actor（不重启）
 python ray_scripts/kill.py --actor 220313c72bdc229bedf9214303000000
```

预期输出（杀 DRIVER 示例，实跑过）：
```
submitted kill job: raysubmit_NKK7idPEqVpp3hDb
[status] PENDING → RUNNING → SUCCEEDED
target JobID(hex)=12000000
[fallback] will SIGKILL pid=47655 on node_ip=10.0.0.129
killed pid=47655
=== final status: SUCCEEDED ===
```

之后再查 Dashboard，目标 Job 的状态会从 `RUNNING` 变成 `SUCCEEDED`（被 SIGKILL 后按正常退出记录）。

### 8.4 典型场景

- **Notebook 里 `ray.init("ray://...")` 连了一次没断开** → Dashboard 残留一个 DRIVER 类型 RUNNING Job，用 `kill.py --job` 清理。
- **Jobs API 提交的任务跑飞了** → 用 8.2 停。
- **集群内某个 actor 不想重启但要杀** → `python ray_scripts/kill.py --actor <ACTOR_ID_HEX>`（底层是 `ray.kill(handle, no_restart=True)`）。

---

## 9. 安全与运维建议

1. **密钥管理**：`COS_SECRET_ID / COS_SECRET_KEY` 只放在 shell env 或本机 `.env`，**不要**出现在代码、notebook、git 提交。
2. **密钥若已泄漏**（例如在对话/日志里出现过），立即到腾讯云控制台禁用并轮换。
3. **脱敏日志**：daft 的 `df.explain()` 会把 `Secret ID` 明文打印出来（`Secret key` 已自动 `***`），分享日志前记得 grep 替换。
4. **生产化**：长期使用建议让集群端通过 Ingress + 域名 + HTTPS 暴露 8265，并在 `JobSubmissionClient` 里加 `headers={"Authorization": ...}` 做鉴权。
5. **清理 zombie job**：Dashboard 上长时间 RUNNING 的任务，按类型分别处理（见第 8 节）：
   - `SUBMISSION` 类：`ray job stop <raysubmit_xxx>`
   - `DRIVER` 类（如 `ray://` Client 残留）：`python ray_scripts/kill.py --job <job_id>`

---

## 10. 文件清单

| 路径 | 作用 |
|---|---|
| `ray_scripts/min.py` | 最小验证：打印集群资源 + 跑 3 个 remote task |
| `ray_scripts/daft_cos.py` | 实战：daft + Ray runner 读 COS parquet |
| `ray_scripts/kill.py` | 停 DRIVER 类 Job (`--job`) 或杀 Actor (`--actor`) |
| `RAY_JOB_SUBMISSION_GUIDE.md` | 本文档 |

> 每个脚本都是**自提交**的——本地运行自动走 Jobs API 提交到集群，集群内运行执行业务逻辑。

---

## 11. 快速索引

```bash
# 1. 进 venv
 cd /opt/sourcecode/cos/daft-ray-tke && . .venv-ray/bin/activate

# 2. 跑最小验证
 python ray_scripts/min.py

# 3. 跑 daft COS 作业
 export COS_REGION='ap-guangzhou'
 export COS_SECRET_ID='...'
 export COS_SECRET_KEY='...'
 python ray_scripts/daft_cos.py

# 4. 在 Dashboard 查看
# http://114.132.197.74:8081

# 5. 停 Job
#  5a) SUBMISSION 类（raysubmit_xxx）
 ray job stop <raysubmit_xxx> --address http://114.132.197.74:8081
#  5b) DRIVER 类（8位 hex，如 12000000，典型是 ray:// Client 残留）
 python ray_scripts/kill.py --job <JOB_ID>
#  5c) 单杀 Actor
 python ray_scripts/kill.py --actor <ACTOR_ID_HEX>
```
