"""Launch existing Glue jobs only. Never creates/updates job definitions."""
import json
import time

from .settings import aws_client, config
from .store import Store, encoded, join


def preflight(root):
    cfg = config()
    identity = aws_client("sts").get_caller_identity()
    if identity["Account"] != cfg["account_id"]:
        raise ValueError("Unexpected AWS account")
    jobs = cfg["glue_jobs"]
    if not jobs:
        raise ValueError("Configure existing Glue job names/arguments first; no jobs launched")
    from .salesforce import validate_mapping
    validate_mapping(cfg["salesforce"])
    if not cfg["salesforce"].get("secret_id"):
        raise ValueError("Configure Salesforce secret ID")
    for stage in jobs:
        if not stage.get("name") or not stage.get("arguments"):
            raise ValueError("Each Glue stage requires name and explicit arguments")
        serialized = json.dumps(stage)
        if "REPLACE" in serialized or "SET_" in serialized:
            raise ValueError("Replace all config placeholders first")
        aws_client("glue").get_job(JobName=stage["name"])
    # Output must be private to this run; existing overwrite jobs cannot touch shared Gold.
    output = cfg["gold_output_template"].format(run_uri=root)
    if not output.startswith(root.rstrip("/") + "/"):
        raise ValueError("Gold output must be run-specific")
    for stage in jobs:
        writable = stage.get("output_arguments", [])
        if not writable:
            raise ValueError("Declare output_arguments for each existing Glue job")
        for key in writable:
            value = stage["arguments"][key].format(run_uri=root)
            if not value.startswith(root.rstrip("/") + "/"):
                raise ValueError("Every Glue output must be run-specific")
    return root


def run_jobs(root, source_manifest):
    cfg = config()
    store = Store(aws_client("s3"))
    _, rows = store.load(source_manifest)
    if not rows:
        # Airflow task converts this to an explicit skip; don't pay to process no changes.
        return None
    for index, stage in enumerate(cfg["glue_jobs"]):
        folder = join(root, f"glue/{index:02d}")
        state_uri = join(folder, "run.json")
        raw = store.optional(state_uri)
        client = aws_client("glue")
        if raw:
            run_id = json.loads(raw)["run_id"]
        else:
            intent = join(folder, "start-intent.json")
            if store.optional(intent):
                raise RuntimeError("Glue start outcome UNKNOWN: reconcile before retry, do not start a duplicate")
            arguments = {key: value.format(run_uri=root) for key, value in stage["arguments"].items()}
            store.put_once(intent, encoded({"job": stage["name"], "arguments": arguments}))
            response = client.start_job_run(JobName=stage["name"], Arguments=arguments,
                                             Timeout=int(stage.get("timeout_minutes", 15)))
            run_id = response["JobRunId"]
            store.put_once(state_uri, encoded({"job": stage["name"], "run_id": run_id}))
        deadline = time.monotonic() + 60 * (int(stage.get("timeout_minutes", 15)) + 5)
        while True:
            run = client.get_job_run(JobName=stage["name"], RunId=run_id)["JobRun"]
            state = run["JobRunState"]
            if state == "SUCCEEDED":
                break
            if state in ("FAILED", "STOPPED", "TIMEOUT", "ERROR", "EXPIRED"):
                raise RuntimeError(f"Glue stage {index} state={state}; run_id={run_id}")
            if time.monotonic() > deadline:
                raise TimeoutError(f"Glue waiter timeout; reconcile run_id={run_id}")
            time.sleep(15)
    return cfg["gold_output_template"].format(run_uri=root)
