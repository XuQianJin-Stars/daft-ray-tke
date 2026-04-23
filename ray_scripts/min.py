"""
最小 Ray Job：本地运行 → 自动提交到集群并回显日志；
          集群里运行 → 执行 job 体（打印资源 + 跑 3 个 remote task）。

使用：
    # 本地一键提交
    python ray_scripts/min.py

    # 如需改 Dashboard 地址
    RAY_DASHBOARD=http://other:8081 python ray_scripts/min.py

原理：
    通过环境变量 _RAY_JOB_INSIDE_CLUSTER 标记当前身份。
    - 本地无该变量 → 走 submitter 分支（Jobs API 提交）
    - submit 时把该变量通过 runtime_env.env_vars 注入到集群 driver
    - 集群 driver 启动后有该变量 → 走 job 分支
"""
import os
import sys

# 这个环境变量名任意，只要本地和集群端约定一致即可
_MARKER = "_RAY_JOB_INSIDE_CLUSTER"


def run_job() -> None:
    """集群 driver 内执行的作业体。"""
    import socket
    import ray

    print("driver host:", socket.gethostname())
    print("python:", sys.version.split()[0])
    print("ray:", ray.__version__)

    # Jobs API 下 driver 需要显式 attach 到集群的 GCS（由 RAY_ADDRESS 注入）
    ray.init(address="auto")
    print("resources:", ray.cluster_resources())

    @ray.remote
    def where_am_i():
        import socket
        import sys as _sys
        return {"host": socket.gethostname(), "py": _sys.version.split()[0]}

    print("remote:", ray.get([where_am_i.remote() for _ in range(3)]))


def submit_job() -> None:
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
            "env_vars": {_MARKER: "1"},  # 关键：让集群端走 run_job 分支
        },
    )
    print("job_id:", job_id)

    last = 0
    while True:
        status = client.get_job_status(job_id)
        logs = client.get_job_logs(job_id)
        if len(logs) > last:
            sys.stdout.write(logs[last:])
            sys.stdout.flush()
            last = len(logs)
        if status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.STOPPED}:
            print(f"\n=== final: {status} ===")
            break
        time.sleep(2)


if __name__ == "__main__":
    if os.environ.get(_MARKER) == "1":
        run_job()
    else:
        submit_job()
