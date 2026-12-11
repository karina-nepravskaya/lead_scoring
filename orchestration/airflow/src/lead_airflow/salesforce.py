"""Read-only Bulk API 2.0 adapter. Does not create/update CRM records."""
import csv
import io
import json
import re
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .contracts import timestamp
from .settings import aws_client, config
from .store import Store, encoded, join, sha256


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def safe_origin(url):
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.username or parsed.password or parsed.port or parsed.query or parsed.fragment:
        raise ValueError("Invalid Salesforce HTTPS origin")
    if not parsed.hostname or not parsed.hostname.endswith(".salesforce.com"):
        raise ValueError("Expected Salesforce-owned domain")
    if parsed.path not in ("", "/"):
        raise ValueError("Expected origin without path")
    return url.rstrip("/")


def http(url, method="GET", data=None, token=None, form=False):
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    body = None
    if data is not None:
        body = urlencode(data).encode() if form else encoded(data)
        headers["Content-Type"] = "application/x-www-form-urlencoded" if form else "application/json"
    request = Request(url, data=body, method=method, headers=headers)
    for attempt in range(4):
        try:
            with build_opener(NoRedirect()).open(request, timeout=60) as response:
                return response.read(), response.headers
        except HTTPError as exc:
            # POST creation is never blindly repeated; outcome may be ambiguous.
            if method == "GET" and exc.code in (429, 500, 502, 503, 504) and attempt < 3:
                time.sleep(min(2 ** attempt, 8))
                continue
            raise RuntimeError(f"Salesforce HTTP {exc.code}; response omitted to protect source data") from None


def auth():
    spec = config()["salesforce"]
    secret = json.loads(aws_client("secretsmanager").get_secret_value(SecretId=spec["secret_id"])["SecretString"])
    origin = safe_origin(secret["instance_url"])
    token_origin = safe_origin(secret.get("token_origin", origin))
    fields = {"grant_type": secret.get("grant_type", "client_credentials"),
              "client_id": secret["client_id"], "client_secret": secret["client_secret"]}
    if fields["grant_type"] == "refresh_token":
        fields["refresh_token"] = secret["refresh_token"]
    elif fields["grant_type"] != "client_credentials":
        raise ValueError("Supported OAuth grants: client_credentials, refresh_token")
    raw, _ = http(token_origin + "/services/oauth2/token", "POST", fields, form=True)
    result = json.loads(raw)
    # Do not log secrets or token response.
    return safe_origin(result.get("instance_url", origin)), result["access_token"]


def validate_mapping(spec):
    if not re.fullmatch(r"v\d+\.\d+", spec["api_version"]):
        raise ValueError("Explicit Salesforce api_version required, e.g. vXX.X from your org")
    required = {"lead_id", "created_at", "updated_at", "email", "first_name", "program",
                "quoted_price", "country", "work_exp", "education", "preferred_start_date"}
    mapping = spec["crm_mapping"]
    if not required.issubset(mapping):
        raise ValueError("Complete Salesforce → existing CRM schema mapping before cloud run")
    for field in mapping.values():
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", field):
            raise ValueError("Invalid Salesforce field identifier")
    return mapping


def extract(root, start, end):
    spec = config()["salesforce"]
    mapping = validate_mapping(spec)
    start, end = timestamp(start), timestamp(end)
    if end <= start:
        raise ValueError("Use explicit source_from < source_to for manual extraction")
    store = Store(aws_client("s3"))
    target = join(root, "bronze/salesforce/lead")
    cached = store.cached(target)
    if cached:
        return cached
    origin, token = auth()
    fields = sorted(set(mapping.values()) | {"Id", "SystemModstamp", "IsDeleted"})
    soql = ("SELECT " + ",".join(fields) + " FROM Lead WHERE SystemModstamp >= " +
            start.strftime("%Y-%m-%dT%H:%M:%SZ") + " AND SystemModstamp < " +
            end.strftime("%Y-%m-%dT%H:%M:%SZ"))
    request_body = {"operation": "queryAll", "query": soql, "contentType": "CSV"}
    request_uri = join(target, "query-intent.json")
    job_uri = join(target, "query-job.json")
    job_raw = store.optional(job_uri)
    if job_raw:
        job_id = json.loads(job_raw)["job_id"]
    else:
        if store.optional(request_uri):
            raise RuntimeError("Query creation outcome unknown: reconcile Salesforce job before retry")
        store.put_once(request_uri, encoded({"fingerprint": sha256(encoded(request_body))}))
        raw, _ = http(origin + f"/services/data/{spec['api_version']}/jobs/query", "POST", request_body, token)
        job_id = json.loads(raw)["id"]
        store.put_once(job_uri, encoded({"job_id": job_id}))
    base = origin + f"/services/data/{spec['api_version']}/jobs/query/" + job_id
    deadline = time.monotonic() + int(spec["timeout_seconds"])
    while True:
        raw, _ = http(base, token=token)
        state = json.loads(raw)["state"]
        if state == "JobComplete":
            break
        if state in ("Failed", "Aborted"):
            raise RuntimeError(f"Salesforce Bulk query state={state}")
        if time.monotonic() > deadline:
            raise TimeoutError("Bulk query timeout; query-job.json allows reattach")
        time.sleep(10)
    locator, page, rows = None, 0, []
    while True:
        query = {"maxRecords": 10000}
        if locator:
            query["locator"] = locator
        data, headers = http(base + "/results?" + urlencode(query), token=token)
        store.put_once(join(target, f"raw/page-{page:05d}.csv"), data, "text/csv")
        rows.extend(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))
        if len(rows) > int(spec["max_rows"]):
            raise ValueError("Source batch too large for this local connector; use external worker")
        page += 1
        locator = headers.get("Sforce-Locator")
        if not locator or locator == "null":
            break
    # Preserve deletes in raw/history. Current teaching Glue cannot apply tombstones safely.
    if any(str(row.get("IsDeleted", "false")).lower() == "true" for row in rows):
        raise ValueError("Deleted/merged leads detected; update Silver history adapter before publishing")
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, fieldnames=list(mapping))
    writer.writeheader()
    for row in rows:
        writer.writerow({canonical: row[field] for canonical, field in mapping.items()})
    store.put_once(join(target, "crm/leads.csv"), out.getvalue().encode(), "text/csv")
    return store.publish(target, rows, {"source_from": start.isoformat(), "source_to": end.isoformat(),
                         "job_id": job_id, "query_fingerprint": sha256(encoded(request_body)),
                         "crm_csv_prefix": join(target, "crm/"), "simulated": False})
