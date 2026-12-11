"""Immutable JSON publications. file:// is for single-host Compose only."""
import hashlib
import json
from pathlib import Path
from urllib.parse import urlparse


def encoded(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n").encode()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def join(root, suffix):
    if not suffix or ".." in suffix.split("/") or suffix.startswith("/"):
        raise ValueError("Invalid object suffix")
    return root.rstrip("/") + "/" + suffix


class Store:
    def __init__(self, client=None):
        self.client = client

    def _s3(self):
        if self.client is None:
            import boto3
            self.client = boto3.client("s3")
        return self.client

    def read(self, uri):
        p = urlparse(uri)
        if p.scheme == "file":
            return Path(p.path).read_bytes()
        if p.scheme != "s3" or not p.netloc:
            raise ValueError("Expected file:// or s3:// URI")
        return self._s3().get_object(Bucket=p.netloc, Key=p.path.lstrip("/"))["Body"].read()

    def optional(self, uri):
        try:
            return self.read(uri)
        except FileNotFoundError:
            return None
        except Exception as exc:
            code = getattr(exc, "response", {}).get("Error", {}).get("Code")
            if code in ("NoSuchKey", "404"):
                return None
            raise

    def put_once(self, uri, data, content_type="application/json"):
        p = urlparse(uri)
        if p.scheme == "file":
            path = Path(p.path)
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                with path.open("xb") as f:
                    f.write(data)
            except FileExistsError:
                if path.read_bytes() != data:
                    raise ValueError("Immutable object already exists with different content")
        elif p.scheme == "s3":
            try:
                self._s3().put_object(Bucket=p.netloc, Key=p.path.lstrip("/"), Body=data,
                                    ContentType=content_type, IfNoneMatch="*")
            except Exception as exc:
                code = getattr(exc, "response", {}).get("Error", {}).get("Code")
                if code not in ("PreconditionFailed", "412", "ConditionalRequestConflict"):
                    raise
                if self.read(uri) != data:
                    raise ValueError("Immutable S3 object conflict") from None
        else:
            raise ValueError("Unsupported URI scheme")

    def json(self, uri):
        return json.loads(self.read(uri))

    def publish(self, root, rows, metadata):
        data = b"".join(encoded(row) for row in rows)
        data_uri = join(root, "data.jsonl")
        self.put_once(data_uri, data, "application/x-ndjson")
        manifest = {"schema_version": 1, "rows": len(rows), "metadata": metadata,
                    "files": [{"uri": data_uri, "sha256": sha256(data), "bytes": len(data)}]}
        raw = encoded(manifest)
        uri = join(root, "manifest.json")
        self.put_once(uri, raw)
        self.put_once(join(root, "_READY"), encoded({"manifest_sha256": sha256(raw)}))
        return uri

    def load(self, manifest_uri):
        raw = self.read(manifest_uri)
        ready = self.json(join(manifest_uri.rsplit("/", 1)[0], "_READY"))
        if ready["manifest_sha256"] != sha256(raw):
            raise ValueError("Manifest hash mismatch")
        manifest = json.loads(raw)
        rows = []
        for item in manifest["files"]:
            data = self.read(item["uri"])
            if sha256(data) != item["sha256"]:
                raise ValueError("Data hash mismatch")
            rows.extend(json.loads(line) for line in data.splitlines() if line.strip())
        if len(rows) != manifest["rows"]:
            raise ValueError("Row count mismatch")
        return manifest, rows

    def cached(self, root):
        if self.optional(join(root, "_READY")) is None:
            return None
        uri = join(root, "manifest.json")
        self.load(uri)
        return uri
