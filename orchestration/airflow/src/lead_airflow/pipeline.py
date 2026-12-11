"""Task functions; importable and testable without importing Airflow."""
import json
import math
import os
from datetime import datetime, timezone
from io import BytesIO

from .contracts import FEATURES, export_rows, money, prepare_record, validate_rows
from .settings import aws_client, config
from .store import Store, encoded, join, sha256


def now():
    return datetime.now(timezone.utc).isoformat()


def demo_input(root):
    store = Store()
    cached = store.cached(join(root, "input"))
    if cached:
        return cached
    from pathlib import Path
    fixture = json.loads((Path(os.environ.get("LS_FIXTURES_DIR", "/opt/airflow/fixtures")) / "leads.json").read_text())
    validate_rows(fixture)
    return store.publish(join(root, "input"), fixture, {"simulated": True, "source": "fixture"})


def validate_input(uri):
    _, rows = Store().load(uri)
    validate_rows(rows)
    return uri


def gold_input(root, prefix, limit):
    """Bridge to existing small Parquet Gold. Save exact object ETags and content hashes."""
    from urllib.parse import urlparse
    import pyarrow.parquet as pq
    store = Store(aws_client("s3"))
    target = join(root, "input")
    cached = store.cached(target)
    if cached:
        return cached
    cfg = config()
    if not 1 <= int(limit) <= cfg["max_scoring_rows"]:
        raise ValueError("Row limit exceeds configured safety cap")
    p = urlparse(prefix)
    if p.scheme != "s3" or not p.path.strip("/"):
        raise ValueError("Gold requires an explicit S3 prefix")
    client = store.client
    objects = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=p.netloc, Prefix=p.path.lstrip("/")):
        objects.extend(x for x in page.get("Contents", []) if x["Key"].endswith(".parquet"))
    if not objects:
        raise ValueError("No Gold Parquet objects")
    if sum(x["Size"] for x in objects) > cfg["max_gold_bytes"]:
        raise ValueError("Gold bridge byte limit exceeded; use a managed batch worker")
    rows, lineage = [], []
    for obj in sorted(objects, key=lambda x: x["Key"]):
        response = client.get_object(Bucket=p.netloc, Key=obj["Key"], IfMatch=obj["ETag"])
        data = response["Body"].read()
        table = pq.read_table(BytesIO(data))
        allowed = [x for x in ["lead_id"] + FEATURES + ["gclid", "click_at", "lead_created_at", "ad_user_data_consent"] if x in table.column_names]
        for row in table.select(allowed).to_pylist():
            record = {"lead_id": str(row["lead_id"]), **prepare_record(row)}
            for name in ("gclid", "click_at", "lead_created_at", "ad_user_data_consent"):
                value = row.get(name)
                if isinstance(value, datetime):
                    value = value.isoformat()
                if value is not None:
                    record[name] = value
            rows.append(record)
            if len(rows) > cfg["max_gold_rows"]:
                raise ValueError("Gold row limit exceeded")
        lineage.append({"key": obj["Key"], "etag": obj["ETag"], "version_id": response.get("VersionId"), "sha256": sha256(data)})
    validate_rows(rows)
    rows = sorted(rows, key=lambda row: row["lead_id"])[:int(limit)]
    return store.publish(target, rows, {"simulated": False, "source": prefix, "objects": lineage,
                                       "note": "Pinned small-data bridge; no target columns retained"})


def endpoint_lineage(client):
    cfg = config()
    ep = client.describe_endpoint(EndpointName=cfg["endpoint_name"])
    if ep["EndpointStatus"] != "InService":
        raise ValueError("Endpoint is not InService")
    ec = client.describe_endpoint_config(EndpointConfigName=ep["EndpointConfigName"])
    variants = ec["ProductionVariants"]
    if len(variants) != 1:
        raise ValueError("This adapter expects exactly one production variant")
    model = client.describe_model(ModelName=variants[0]["ModelName"])
    containers = model.get("Containers") or [model["PrimaryContainer"]]
    if len(containers) != 1:
        raise ValueError("This adapter expects one inference container")
    container = containers[0]
    package = container.get("ModelPackageName")
    if package:
        version = client.describe_model_package(ModelPackageName=package)
        if version["ModelApprovalStatus"] != "Approved":
            raise ValueError("Model package is not Approved")
        inference_container = version["InferenceSpecification"]["Containers"][0]
    else:
        raise ValueError("Production scoring requires registered approved model lineage")
    return {"endpoint": cfg["endpoint_name"], "endpoint_config": ep["EndpointConfigName"],
            "model_package_arn": package, "image": inference_container["Image"],
            "image_digest": inference_container.get("ImageDigest"),
            "model_data_uri": inference_container.get("ModelDataUrl")}


def score(root, input_uri, simulated=False, runtime=None, control=None, store=None):
    if store is None:
        store = Store() if simulated else Store(aws_client("s3"))
    target = join(root, "predictions")
    cached = store.cached(target)
    if cached:
        return cached
    manifest, rows = store.load(input_uri)
    validate_rows(rows)
    cfg = config()
    if not simulated and manifest["metadata"].get("simulated"):
        raise ValueError("Fixture input cannot enter cloud scorer")
    runtime = runtime or (None if simulated else aws_client("sagemaker-runtime"))
    control = control or (None if simulated else aws_client("sagemaker"))
    lineage_uri = join(root, "model-lineage.json")
    existing = store.optional(lineage_uri)
    lineage = json.loads(existing) if existing else ({"simulated": True, "model": "constant-0.04-demo"} if simulated else endpoint_lineage(control))
    if not simulated and lineage != endpoint_lineage(control):
        raise ValueError("Endpoint deployment changed during this run; start a new run")
    store.put_once(lineage_uri, encoded(lineage))
    output = []
    chunk_size = int(cfg["endpoint_batch_size"])
    if not 1 <= chunk_size <= 100:
        raise ValueError("Invalid endpoint batch size")
    for offset in range(0, len(rows), chunk_size):
        chunk = rows[offset:offset + chunk_size]
        checkpoint = join(root, f"prediction-chunks/{offset:08d}.json")
        cached_chunk = store.optional(checkpoint)
        if cached_chunk:
            scored = json.loads(cached_chunk)
        else:
            body = {"instances": [prepare_record(row) for row in chunk]}
            if simulated:
                probabilities = [0.04] * len(chunk)
            else:
                response = runtime.invoke_endpoint(EndpointName=cfg["endpoint_name"], ContentType="application/json",
                                                   Accept="application/json", Body=encoded(body))
                predictions = json.loads(response["Body"].read())["predictions"]
                if len(predictions) != len(chunk):
                    raise ValueError("Prediction count mismatch")
                probabilities = [float(p["enroll_probability"]) for p in predictions]
            scored = []
            at = now()
            for row, probability in zip(chunk, probabilities):
                if not math.isfinite(probability) or not 0 <= probability <= 1:
                    raise ValueError("Invalid probability")
                prediction_id = sha256(encoded({"lead_id": row["lead_id"], "input_manifest": input_uri, "model": lineage}))
                scored.append({"lead_id": row["lead_id"], "prediction_id": prediction_id,
                               "features": prepare_record(row), "predicted_at": at,
                               "enroll_probability": probability, "model_lineage": lineage,
                               "expected_value_amount": money(probability, row["price"]),
                               "traffic_source": row["traffic_source"], "gclid": row.get("gclid"),
                               "click_at": row.get("click_at"), "lead_created_at": row.get("lead_created_at"),
                               "ad_user_data_consent": row.get("ad_user_data_consent")})
            store.put_once(checkpoint, encoded(scored))
        output.extend(scored)
    if not simulated and lineage != endpoint_lineage(control):
        raise ValueError("Deployment changed: do not publish mixed-model predictions")
    return store.publish(target, output, {"simulated": simulated, "input_manifest": input_uri, "lineage": lineage})


def prepare_export(root, prediction_uri, simulated=False):
    store = Store() if simulated else Store(aws_client("s3"))
    target = join(root, "ads-export")
    cached = store.cached(target)
    if cached:
        return cached
    manifest, predictions = store.load(prediction_uri)
    accepted, rejected = export_rows(predictions, config()["currency"], simulated)
    rejected_uri = store.publish(join(root, "ads-rejected"), rejected, {"predictions": prediction_uri})
    return store.publish(target, accepted, {"simulated": simulated, "live_send": False,
                         "prediction_manifest": prediction_uri, "rejected_manifest": rejected_uri,
                         "eligibility": "preliminary screening; destination and current API windows still require validation"})
