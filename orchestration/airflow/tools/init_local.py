"""Generate local-only passwords once. Does not access AWS or Salesforce."""
import base64
import json
import os
from pathlib import Path
import secrets

root = Path(__file__).resolve().parents[1]
for name in ("runtime", "logs"):
    (root / name).mkdir(exist_ok=True)
env = root / ".env"
if env.exists():
    raise SystemExit(".env already exists; preserve it to keep database credentials stable.")
uid = os.getuid() if hasattr(os, "getuid") else 50000
password = secrets.token_urlsafe(24)
values = {
    "AIRFLOW_UID": str(uid),
    "POSTGRES_PASSWORD": secrets.token_hex(24),
    "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
    "AIRFLOW_JWT_SECRET": secrets.token_hex(32),
    "AIRFLOW_API_SECRET": secrets.token_hex(32),
    "LS_ALLOW_CLOUD": "false",
}
env.write_text("\n".join(f"{key}={value}" for key, value in values.items()) + "\n")
auth = root / "runtime/passwords.json"
auth.write_text(json.dumps({"admin": password}) + "\n")
env.chmod(0o600)
auth.chmod(0o600)
print("Created .env and runtime/passwords.json. Read the latter locally for UI login.")
