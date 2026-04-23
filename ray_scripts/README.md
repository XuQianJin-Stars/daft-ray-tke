# ray_scripts/

Ray 提交相关脚本，用于向 TKE KubeRay 集群提交和管理作业。

## 设计理念

每个脚本都是**自提交**的单文件——本地运行时自动通过 Jobs API 把自己提交到集群执行，集群内运行时执行业务逻辑。通过环境变量 `_RAY_JOB_INSIDE_CLUSTER` 区分身份：

- **本地**（无该变量）→ `submit_job()` 分支：打包上传 + Jobs API 提交 + 轮询日志
- **集群内**（有该变量）→ `run_job()` 分支：`ray.init(address="auto")` + 业务逻辑

## 脚本一览

| 文件 | 功能 | 用法 |
|---|---|---|
| `min.py` | 最小验证：打印集群资源 + 跑 3 个 remote task | `python ray_scripts/min.py` |
| `daft_cos.py` | daft + Ray runner 读 COS parquet | `python ray_scripts/daft_cos.py`（需 `COS_*` 环境变量） |
| `kill.py` | 停 DRIVER 类 Job 或单杀 Actor | `python ray_scripts/kill.py --job <JOB_ID_HEX>` 或 `--actor <ACTOR_ID_HEX>` |

## 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `RAY_DASHBOARD` | `http://114.132.197.74:8081` | Dashboard HTTP 地址 |
| `COS_REGION` | `ap-guangzhou` | COS 区域（`daft_cos.py` 用） |
| `COS_SECRET_ID` | — | COS 密钥 ID（`daft_cos.py` 用） |
| `COS_SECRET_KEY` | — | COS 密钥 Key（`daft_cos.py` 用） |

详见 [RAY_JOB_SUBMISSION_GUIDE.md](../RAY_JOB_SUBMISSION_GUIDE.md)。
