"""Small Polaris client shared by the access scripts. Standard library only."""
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT_DIR / ".env"
BASE = "http://127.0.0.1:8181/api"
MANAGEMENT = f"{BASE}/management/v1"
CATALOG = "lake"
CATALOG_API = f"{BASE}/catalog/v1/{CATALOG}"
REALM = "default-realm"


def pipelines() -> list[str]:
    """Every folder under pipelines/ that has a pipeline.yaml is onboarded."""
    names = sorted(p.parent.name for p in ROOT_DIR.glob("pipelines/*/pipeline.yaml"))
    for name in names:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
            raise SystemExit(f"Invalid pipeline folder name: {name!r}")
    return names


def load_env() -> dict[str, str]:
    lines = ENV_FILE.read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line and not line.startswith("#"))


def save_env(values: dict[str, str]) -> None:
    """Add or replace keys in .env, leaving every other line untouched."""
    lines = [l for l in ENV_FILE.read_text().splitlines() if l.split("=", 1)[0] not in values]
    lines += [f"{key}={value}" for key, value in values.items()]
    ENV_FILE.write_text("\n".join(lines) + "\n")
    ENV_FILE.chmod(0o600)


def call(method: str, url: str, token: str | None = None, body: dict | None = None):
    """Return (status, parsed body). HTTP errors are returned, not raised."""
    headers = {"Polaris-Realm": REALM, "Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode(errors="replace")


def get_token(client_id: str, client_secret: str) -> str | None:
    form = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
        "scope": "PRINCIPAL_ROLE:ALL",
    }).encode()
    request = urllib.request.Request(
        f"{BASE}/catalog/v1/oauth/tokens", data=form, headers={"Polaris-Realm": REALM}
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.load(response)["access_token"]
    except urllib.error.HTTPError:
        return None


def env_keys(pipeline: str) -> tuple[str, str]:
    prefix = f"PIPELINE_{pipeline.upper()}"
    return f"{prefix}_CLIENT_ID", f"{prefix}_CLIENT_SECRET"


def table_spec(name: str) -> dict:
    field = {"id": 1, "name": "id", "required": False, "type": "long"}
    return {"name": name, "schema": {"type": "struct", "fields": [field]}}
