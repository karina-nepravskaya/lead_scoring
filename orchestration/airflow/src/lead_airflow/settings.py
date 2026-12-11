import json
import os
from pathlib import Path


def config():
    path = Path(os.environ.get("LS_CONFIG", "/opt/airflow/config/runtime.json"))
    return json.loads(path.read_text())


def require_cloud(confirm=False):
    if not confirm or os.environ.get("LS_ALLOW_CLOUD", "false").lower() != "true":
        raise ValueError("Cloud disabled: set LS_ALLOW_CLOUD=true AND confirm_cloud=true for this run")


def aws_client(service):
    require_cloud(True)
    import boto3
    from botocore.config import Config
    # Do not silently repeat remote job creation; explicit task journals handle ambiguity.
    retries = {"total_max_attempts": 1} if service == "glue" else {"mode": "standard", "total_max_attempts": 4}
    return boto3.client(service, region_name=config()["region"],
                        config=Config(retries=retries, connect_timeout=10, read_timeout=70))


def run_root(base, dag_id, run_id):
    import hashlib
    key = hashlib.sha256(f"{dag_id}:{run_id}".encode()).hexdigest()[:24]
    return base.rstrip("/") + "/" + dag_id + "/" + key
