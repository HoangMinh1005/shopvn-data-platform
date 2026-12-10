"""Minimal HTTP Trino client used by checks and orchestration."""

import json
import os
import time
import urllib.request


def trino_query(statement: str, *, user: str = "readiness", poll_interval=0.2, timeout=180) -> list:
    request = urllib.request.Request(
        os.getenv("TRINO_URL", "http://127.0.0.1:18080").rstrip("/") + "/v1/statement",
        data=statement.encode(),
        headers={"X-Trino-User": user, "Content-Type": "text/plain"},
    )
    result = []
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Trino query timeout")
        with urllib.request.urlopen(request, timeout=min(30, remaining)) as response:
            payload = json.load(response)
        if "error" in payload:
            raise RuntimeError(payload["error"]["message"])
        result.extend(payload.get("data", []))
        if "nextUri" not in payload:
            return result
        request = urllib.request.Request(payload["nextUri"], headers={"X-Trino-User": user})
        time.sleep(poll_interval)
