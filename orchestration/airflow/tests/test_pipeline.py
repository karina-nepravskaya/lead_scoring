import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from lead_airflow.contracts import FEATURES, export_rows, prepare_record, timestamp, validate_rows
from lead_airflow.pipeline import gold_input, score
from lead_airflow.salesforce import safe_origin, validate_mapping
from lead_airflow.settings import require_cloud, run_root
from lead_airflow.store import Store, encoded, join

HERE = Path(__file__).resolve().parents[1]


class ContractsTest(unittest.TestCase):
    def setUp(self):
        self.row = json.loads((HERE / "fixtures/leads.json").read_text())[0]

    def test_feature_allowlist_blocks_target_and_pii(self):
        result = prepare_record({**self.row, "enrolled": 1, "email": "private", "owner": "future"})
        self.assertEqual(set(result), set(FEATURES))
        self.assertEqual(result["price"], 3500)

    def test_bad_numbers_and_missing_columns_fail(self):
        for value in (float("nan"), float("inf"), "USD 3,500", -1, True):
            with self.subTest(value=value), self.assertRaises((ValueError, TypeError)):
                prepare_record({**self.row, "price": value})
        with self.assertRaises(ValueError):
            prepare_record({"lead_id": "X"})

    def test_null_categories_unknown_categories_and_missing_numeric(self):
        row = {**self.row, "course": "NEW", "education_level": None, "days_to_course_start": None}
        self.assertEqual(prepare_record(row)["course"], "NEW")

    def test_duplicate_ids_fail(self):
        with self.assertRaises(ValueError):
            validate_rows([self.row, self.row])

    def test_timestamp_requires_timezone(self):
        with self.assertRaises(ValueError):
            timestamp("2026-12-01T10:00:00")

    def test_export_rejects_missing_attribution_and_consent(self):
        p = {**self.row, "prediction_id": "x", "model_lineage": {}, "expected_value_amount": "140.00"}
        accepted, rejected = export_rows([p, {**p, "gclid": None}], "USD", True)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(rejected[0]["reasons"], ["missing_click_id"])
        self.assertTrue(accepted[0]["simulated"])

    def test_oauth_origin_rejects_redirect_targets(self):
        for url in ("http://login.salesforce.com", "https://login.salesforce.com.evil.test", "https://x.salesforce.com/path"):
            with self.assertRaises(ValueError):
                safe_origin(url)
        self.assertEqual(safe_origin("https://org.my.salesforce.com"), "https://org.my.salesforce.com")

    def test_unconfigured_salesforce_fails(self):
        with self.assertRaises(ValueError):
            validate_mapping({"api_version": "SET_FROM_ORG", "crm_mapping": {}})

    def test_cloud_requires_two_explicit_switches(self):
        with patch.dict(os.environ, {"LS_ALLOW_CLOUD": "false"}):
            with self.assertRaises(ValueError):
                require_cloud(True)
        with patch.dict(os.environ, {"LS_ALLOW_CLOUD": "true"}):
            with self.assertRaises(ValueError):
                require_cloud(False)


class StoreTest(unittest.TestCase):
    def test_publication_idempotence_and_corruption_gate(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).as_uri()
            store = Store()
            uri = store.publish(root, [{"x": 1}], {"source": "fixture"})
            self.assertEqual(store.publish(root, [{"x": 1}], {"source": "fixture"}), uri)
            self.assertEqual(store.load(uri)[1], [{"x": 1}])
            with self.assertRaises(ValueError):
                store.publish(root, [{"x": 2}], {})
            (Path(temp) / "data.jsonl").write_text('{"x":9}\n')
            with self.assertRaises(ValueError):
                store.load(uri)

    def test_retry_run_identity(self):
        self.assertEqual(run_root("s3://bucket/runs", "dag", "same"), run_root("s3://bucket/runs", "dag", "same"))
        self.assertNotEqual(run_root("s3://bucket/runs", "dag", "a"), run_root("s3://bucket/runs", "dag", "b"))


class FakeControl:
    def describe_endpoint(self, **kw):
        return {"EndpointStatus": "InService", "EndpointConfigName": "cfg-v11"}

    def describe_endpoint_config(self, **kw):
        return {"ProductionVariants": [{"ModelName": "m"}]}

    def describe_model(self, **kw):
        return {"Containers": [{"ModelPackageName": "package/11"}]}

    def describe_model_package(self, **kw):
        return {"ModelApprovalStatus": "Approved", "InferenceSpecification": {"Containers": [{"Image": "image@sha256:example"}]}}


class FakeRuntime:
    def __init__(self, fail_second=False, mismatch=False):
        self.calls = 0
        self.bodies = []
        self.fail_second = fail_second
        self.mismatch = mismatch

    def invoke_endpoint(self, **kw):
        self.calls += 1
        self.bodies.append(json.loads(kw["Body"]))
        if self.fail_second and self.calls == 2:
            raise TimeoutError("simulated network error")
        data = [] if self.mismatch else [{"enroll_probability": 0.125}]
        return {"Body": io.BytesIO(encoded({"predictions": data}))}


class EndpointTest(unittest.TestCase):
    def setUp(self):
        self.cfg = json.loads((HERE / "config/runtime.json").read_text())
        self.cfg["endpoint_batch_size"] = 1
        self.rows = json.loads((HERE / "fixtures/leads.json").read_text())[:2]

    def test_resume_only_calls_unfinished_chunks(self):
        with tempfile.TemporaryDirectory() as temp, patch("lead_airflow.pipeline.config", return_value=self.cfg):
            root = Path(temp).as_uri()
            store = Store()
            uri = store.publish(join(root, "input"), self.rows, {"simulated": False})
            runtime = FakeRuntime(fail_second=True)
            with self.assertRaises(TimeoutError):
                score(root, uri, runtime=runtime, control=FakeControl(), store=store)
            resumed = FakeRuntime()
            result = score(root, uri, runtime=resumed, control=FakeControl(), store=store)
            self.assertEqual(resumed.calls, 1)
            output = store.load(result)[1]
            self.assertEqual([x["lead_id"] for x in output], [x["lead_id"] for x in self.rows])
            self.assertEqual(output[0]["expected_value_amount"], "437.50")
            self.assertEqual(set(runtime.bodies[0]["instances"][0]), set(FEATURES))
            # Already completed run has no further remote invocations.
            score(root, uri, runtime=resumed, control=FakeControl(), store=store)
            self.assertEqual(resumed.calls, 1)

    def test_response_length_mismatch_is_not_published(self):
        with tempfile.TemporaryDirectory() as temp, patch("lead_airflow.pipeline.config", return_value=self.cfg):
            root = Path(temp).as_uri()
            uri = Store().publish(join(root, "input"), self.rows[:1], {"simulated": False})
            with self.assertRaises(ValueError):
                score(root, uri, runtime=FakeRuntime(mismatch=True), control=FakeControl(), store=Store())
            self.assertIsNone(Store().cached(join(root, "predictions")))


class ParquetBridgeTest(unittest.TestCase):
    def test_existing_gold_target_is_dropped_and_decimal_price_converted(self):
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError:
            self.skipTest("pyarrow is tested in the pinned Airflow environment")
        from decimal import Decimal
        row = json.loads((HERE / "fixtures/leads.json").read_text())[0]
        row["enrolled"] = 1
        row["price"] = Decimal("3500.00")
        output = io.BytesIO()
        pq.write_table(pa.Table.from_pylist([row]), output)
        data = output.getvalue()

        class Missing(Exception):
            response = {"Error": {"Code": "NoSuchKey"}}

        class S3:
            def __init__(self):
                self.objects = {"gold/part-0.parquet": data}

            def get_paginator(self, operation):
                return self

            def paginate(self, **kw):
                yield {"Contents": [{"Key": "gold/part-0.parquet", "Size": len(data), "ETag": '"etag"'}]}

            def get_object(self, **kw):
                if kw["Key"] not in self.objects:
                    raise Missing()
                return {"Body": io.BytesIO(self.objects[kw["Key"]]), "VersionId": "v1"}

            def put_object(self, **kw):
                self.objects[kw["Key"]] = kw["Body"]

        fake = S3()
        cfg = json.loads((HERE / "config/runtime.json").read_text())
        with patch("lead_airflow.pipeline.config", return_value=cfg), patch("lead_airflow.pipeline.aws_client", return_value=fake):
            uri = gold_input("s3://bucket/runs/test", "s3://bucket/gold/", 10)
        manifest, result = Store(fake).load(uri)
        self.assertNotIn("enrolled", result[0])
        self.assertEqual(result[0]["price"], 3500.0)
        self.assertEqual(manifest["metadata"]["objects"][0]["version_id"], "v1")


if __name__ == "__main__":
    unittest.main()
