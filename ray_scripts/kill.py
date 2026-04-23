"""
杀掉指定的 Ray DRIVER Job 或 Actor（自提交脚本）。
  本地运行 → 自动通过 Jobs API 提交到集群执行；
  集群里运行 → attach GCS 并执行 kill。

使用：
    python ray_scripts/kill.py --job <JOB_ID_HEX>
    python ray_scripts/kill.py --actor <ACTOR_ID_HEX>

示例：
    # 杀 DRIVER 类 Job（Dashboard 上 type=DRIVER 的残留进程）
    python ray_scripts/kill.py --job 12000000

    # 杀 Actor（不重启）
    python ray_scripts/kill.py --actor 220313c72bdc229bedf9214303000000

说明：
    - DRIVER 类 Job 无法用 `ray job stop` 停掉，需要从集群内部 SIGKILL。
    - Actor 也需要从集群内部 ray.kill()。
    - 本脚本统一处理这两种情况。
"""
import os
import sys

_MARKER = "_RAY_JOB_INSIDE_CLUSTER"


# ────────────────── 集群内执行 ──────────────────


def _kill_driver(job_hex: str) -> int:
    """根据 internal job_id 找到目标 driver 进程并 SIGKILL。"""
    import ray

    ray.init(address="auto")

    from ray._raylet import JobID  # type: ignore

    jid = JobID(bytes.fromhex(job_hex.zfill(8)))
    print(f"target JobID(hex)={jid.hex()}")

    # 尝试 GCS 原生接口
    gcs_client = ray._private.worker.global_worker.gcs_client
    for api in ("kill_job", "drain_driver", "mark_job_finished"):
        fn = getattr(gcs_client, api, None)
        if fn is None:
            continue
        try:
            fn(jid)
            print(f"[ok] gcs_client.{api}({job_hex}) sent")
            return 0
        except Exception as e:  # noqa: BLE001
            print(f"[warn] gcs_client.{api} failed: {e!r}")

    # 兜底：通过 ray state 找 driver pid，远程 SIGKILL
    print("[fallback] try killing driver process via ray state + SIGKILL")
    from ray.util.state import list_jobs  # type: ignore

    matched = [j for j in list_jobs(limit=1000) if getattr(j, "job_id", None) == job_hex]
    if not matched:
        print(f"job {job_hex} not found in list_jobs, giving up")
        return 2
    j = matched[0]
    print(f"driver_info: {j}")

    di = getattr(j, "driver_info", None)
    node_ip = getattr(di, "node_ip_address", None) if di else None
    pid = getattr(di, "pid", None) if di else None
    if not (node_ip and pid):
        print(f"no driver ip/pid available (driver_info={di}), giving up")
        return 3
    print(f"[fallback] will SIGKILL pid={pid} on node_ip={node_ip}")

    @ray.remote(resources={f"node:{node_ip}": 0.01})
    def _sigkill(target_pid: int) -> str:
        import os
        import signal

        try:
            os.kill(int(target_pid), signal.SIGKILL)
            return f"killed pid={target_pid}"
        except ProcessLookupError:
            return f"pid={target_pid} already gone"
        except Exception as e:  # noqa: BLE001
            return f"kill failed: {e!r}"

    print(ray.get(_sigkill.remote(pid)))
    return 0


def _kill_actor(actor_id_hex: str, no_restart: bool = True) -> int:
    """按 actor hex id 强杀 actor。"""
    import ray

    ray.init(address="auto")

    # 先尝试 ray.util.state.get_actor 拿 handle
    try:
        handle = ray.util.state.get_actor(actor_id_hex)  # type: ignore[attr-defined]
    except Exception:
        handle = None

    # 通用做法：用 internal API 按 hex id kill
    if handle is None:
        from ray._raylet import ActorID  # type: ignore

        aid = ActorID(bytes.fromhex(actor_id_hex))
        worker = ray._private.worker.global_worker
        worker.core_worker.kill_actor(aid, no_restart)
        print(f"killed actor {actor_id_hex} via core_worker.kill_actor (no_restart={no_restart})")
        return 0

    ray.kill(handle, no_restart=no_restart)
    print(f"killed actor {actor_id_hex} via ray.kill (no_restart={no_restart})")
    return 0


# ────────────────── 本地提交 ──────────────────


def _submit(mode: str, target: str) -> int:
    """本地执行的 submitter：把自己提交到集群。"""
    import time
    from ray.job_submission import JobSubmissionClient, JobStatus

    dashboard = os.environ.get("RAY_DASHBOARD", "http://114.132.197.74:8081")
    here = os.path.dirname(os.path.abspath(__file__))
    script_name = os.path.basename(__file__)

    client = JobSubmissionClient(dashboard)
    job_id = client.submit_job(
        entrypoint=f"python {script_name}",
        runtime_env={
            "working_dir": here,
            "excludes": [".venv-ray/**", "*.ipynb", "*.ipynb_checkpoints/**"],
            "env_vars": {
                _MARKER: "1",
                "KILL_MODE": mode,
                "KILL_TARGET": target,
            },
        },
    )
    print(f"submitted kill job: {job_id}")
    print(f"dashboard: {dashboard}/#/jobs/{job_id}")

    last = ""
    while True:
        info = client.get_job_info(job_id)
        if info.status != last:
            print(f"[status] {info.status}")
            last = info.status
        if info.status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.STOPPED}:
            break
        time.sleep(2)

    print("---- logs ----")
    print(client.get_job_logs(job_id))
    print(f"=== final status: {info.status} ===")
    return 0 if info.status == JobStatus.SUCCEEDED else 1


# ────────────────── 入口 ──────────────────


def _parse_args(argv: list[str]) -> tuple[str, str]:
    """解析 --job / --actor 参数，返回 (mode, target)。"""
    import argparse

    parser = argparse.ArgumentParser(
        description="杀掉 Ray DRIVER Job 或 Actor",
        usage="%(prog)s (--job JOB_ID | --actor ACTOR_ID)",
    )
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--job", metavar="JOB_ID_HEX", help="DRIVER 类 Job 的 internal job_id (8位 hex)")
    group.add_argument("--actor", metavar="ACTOR_ID_HEX", help="Actor 的 hex id")
    args = parser.parse_args(argv)

    if args.job:
        return "job", args.job.strip()
    else:
        return "actor", args.actor.strip()


if __name__ == "__main__":
    if os.environ.get(_MARKER) == "1":
        # ---- 集群内执行 ----
        mode = os.environ["KILL_MODE"]
        target = os.environ["KILL_TARGET"].strip()
        if mode == "job":
            sys.exit(_kill_driver(target))
        else:
            sys.exit(_kill_actor(target))
    else:
        # ---- 本地提交 ----
        mode, target = _parse_args(sys.argv[1:])
        sys.exit(_submit(mode, target))
