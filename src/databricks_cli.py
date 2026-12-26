"""Databricks CLI access for local users and scoped CI authentication."""

import os
import subprocess
import time
from urllib.parse import urlsplit

import requests


_access_token = None
_refresh_at = 0.0


def scoped_token():
    global _access_token, _refresh_at

    if _access_token and time.monotonic() < _refresh_at:
        return _access_token

    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    url = urlsplit(host)
    if url.scheme != "https" or not url.hostname or url.netloc != url.hostname or url.path or url.query or url.fragment:
        raise RuntimeError("DATABRICKS_HOST must be an HTTPS workspace origin.")

    client_id = os.environ["DATABRICKS_CLIENT_ID"]
    client_secret = os.environ["DATABRICKS_CLIENT_SECRET"]
    if not client_id or not client_secret:
        raise RuntimeError("Set both Databricks OAuth credentials before running automation.")

    requested_at = time.monotonic()
    response = requests.post(
        f"{host}/oidc/v1/token",
        auth=(client_id, client_secret),
        data={"grant_type": "client_credentials", "scope": "files jobs"},
        timeout=30,
        allow_redirects=False,
    )
    if response.status_code != 200:
        raise RuntimeError(f"Databricks scoped OAuth request failed (HTTP {response.status_code}).")

    payload = response.json()
    token = payload.get("access_token")
    expires_in = payload.get("expires_in")
    if not isinstance(token, str) or not token or any(char.isspace() for char in token):
        raise RuntimeError("Databricks OAuth response did not contain a usable token.")
    if type(expires_in) is not int or expires_in <= 0:
        raise RuntimeError("Databricks OAuth response did not contain a usable lifetime.")

    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::add-mask::{token.replace('%', '%25')}", flush=True)
    _access_token = token
    _refresh_at = requested_at + expires_in - min(60, expires_in / 2)
    return _access_token


def databricks(*args):
    env = os.environ.copy()
    if "DATABRICKS_CLIENT_SECRET" in env:
        token = scoped_token()
        env["DATABRICKS_TOKEN"] = token
        env["DATABRICKS_AUTH_TYPE"] = "pat"
        env.pop("DATABRICKS_CLIENT_ID", None)
        env.pop("DATABRICKS_CLIENT_SECRET", None)

    result = subprocess.run(
        ["databricks", *args], env=env, capture_output=True, text=True, timeout=300
    )
    if result.returncode:
        error = result.stderr.strip()
        for name in ("DATABRICKS_TOKEN", "DATABRICKS_CLIENT_SECRET", "DATABRICKS_CLIENT_ID"):
            value = env.get(name) or os.environ.get(name)
            if value:
                error = error.replace(value, "[redacted]")
        raise RuntimeError(f"Databricks {' '.join(args[:2])} failed: {error}")

    return result.stdout
