"""
Daft 读 COS parquet 的 Ray Job。
  本地运行 → 自动提交到集群并回显日志；
  集群里运行 → 执行 job 体（ray init + daft read_parquet）。

使用：
    # 本地一键提交（需先 export COS 环境变量）
    export COS_REGION='ap-guangzhou'
    export COS_SECRET_ID='...'
    export COS_SECRET_KEY='...'
    python ray_scripts/daft_cos.py

    # 如需改 Dashboard 地址
    RAY_DASHBOARD=http://other:8081 python ray_scripts/daft_cos.py
"""
import os
import sys

_MARKER = "_RAY_JOB_INSIDE_CLUSTER"


def run_job() -> None:
    """集群 driver 内执行的作业体。"""
    os.environ["PYTHONWARNINGS"] = "ignore::DeprecationWarning"

    import daft
    import ray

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
            "env_vars": {
                _MARKER: "1",
                "COS_REGION": os.environ.get("COS_REGION", "ap-guangzhou"),
                "COS_SECRET_ID": os.environ["COS_SECRET_ID"],
                "COS_SECRET_KEY": os.environ["COS_SECRET_KEY"],
            },
            # 集群镜像里已经装了 daft 0.7.9，所以不用再 pip；若想强制：
            # "pip": ["daft==0.7.9"],
        },
    )
    print("submitted job_id:", job_id)
    print("dashboard:", f"{dashboard}/#/jobs/{job_id}")

    last_log_len = 0
    while True:
        status = client.get_job_status(job_id)
        logs = client.get_job_logs(job_id)
        if len(logs) > last_log_len:
            sys.stdout.write(logs[last_log_len:])
            sys.stdout.flush()
            last_log_len = len(logs)
        if status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.STOPPED}:
            print(f"\n=== final status: {status} ===")
            break
        time.sleep(2)


if __name__ == "__main__":
    if os.environ.get(_MARKER) == "1":
        run_job()
    else:
        submit_job()
