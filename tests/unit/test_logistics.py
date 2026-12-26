import hashlib
import io
import json
from urllib.error import HTTPError, URLError

import pytest

from shopvn.ingestion.logistics import LogisticsClient, parse_response
from shopvn.pipelines.logistics import baseline


def shipment():
    return dict(order_id="a", status="delivered", carrier="ghn", shipped_at="2026-06-30T20:00:00+07:00",
                actual_delivery_date="2026-07-01T00:30:00+07:00", estimated_delivery_date="2026-06-30",
                delivery_attempts=2, recipient_phone="do not persist")


def reply():
    return dict(shipments=[shipment()], not_found=["b"], count=1, not_found_count=1)


def test_batch_response_identity_and_allowlist():
    values = parse_response(reply(), ["a", "b"])
    assert values["a"][0] == "success"
    assert "recipient_phone" not in values["a"][1]
    assert values["b"] == ("not_found", {})
    with pytest.raises(ValueError, match="identity"):
        parse_response(reply(), ["a", "c"])
    with pytest.raises(ValueError, match="counts"):
        parse_response(dict(reply(), count=2), ["a", "b"])


def test_omitted_empty_not_found_is_zero_not_error():
    # Real API omits not_found when every requested order is found.
    payload = dict(shipments=[shipment()], count=1)
    assert parse_response(payload, ["a"])["a"][0] == "success"
    with pytest.raises(ValueError, match="identity"):
        parse_response(payload, ["a", "b"])


def test_naive_delivery_time_is_never_assumed_utc():
    payload = reply()
    payload["shipments"][0]["actual_delivery_date"] = "2026-07-01T00:30:00"
    assert parse_response(payload, ["a", "b"])["a"][1]["actual_delivery_date"] is None


@pytest.mark.parametrize(("errors", "expected"), [
    ([500], [500, 200]), ([429], [429, 200]), (["transport"] * 3, ["transport"] * 3 + [200]),
])
def test_retry_then_success(errors, expected):
    codes = iter(errors)
    now = [10.0]

    def opener(request, timeout):
        code = next(codes, None)
        if code == "transport":
            raise URLError("fixture timeout")
        if code:
            raise HTTPError(request.full_url, code, "fixture", {}, io.BytesIO(b'{"retry_after":2}'))
        return io.BytesIO(json.dumps(reply()).encode())

    def sleep(seconds):
        now[0] += seconds

    result, audit = LogisticsClient("http://fixture", "fixture", opener=opener, sleep=sleep, clock=lambda: now[0]).batch(["a", "b"])
    assert result["b"][0] == "not_found"
    assert audit == expected


@pytest.mark.parametrize("status", [400, 401, 404, 500])
def test_http_failure_classification(status):
    def opener(request, timeout):
        raise HTTPError(request.full_url, status, "fixture", {}, io.BytesIO())

    client = LogisticsClient("http://fixture", "fixture", opener=opener, sleep=lambda _: None)
    if status in {400, 401}:
        with pytest.raises(RuntimeError, match=str(status)):
            client.batch(["a"])
    else:
        value, attempts = client.batch(["a"])
        assert value["a"][0] == ("not_found" if status == 404 else "transport_failed")
        assert len(attempts) == (1 if status == 404 else 2)


def test_baseline_owns_denominators_and_hash(tmp_path):
    path = tmp_path / "capture.jsonl"
    rows = [dict(shipment(), order_date="2026-06-30", fetch_status="success", channel="app"),
            dict(order_id="b", order_date="2026-06-30", fetch_status="not_found", channel="app")]
    payload = "\n".join(map(json.dumps, rows)).encode()
    path.write_bytes(payload)
    manifest = dict(start="2026-06-30", end="2026-06-30", sha256=hashlib.sha256(payload).hexdigest(),
                    requested=2, counts={"success": 1, "not_found": 1, "transport_failed": 0})
    actual = baseline(path, manifest)
    assert sorted(actual.values()) == [[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                                       [1, 1, 1, 0, 0, 1, 16_200, 1, 1, 1, 1]]
    with pytest.raises(ValueError, match="checksum"):
        baseline(path, dict(manifest, sha256="x"))
