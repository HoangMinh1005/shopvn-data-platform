"""Alert delivery: nothing is sent unless configured, failures never propagate."""

import pytest

from shopvn.orchestration import notify


def test_info_and_default_threshold():
    assert notify.should_send("critical") is True
    assert notify.should_send("warning") is True
    assert notify.should_send("info") is False


def test_threshold_can_be_raised_to_critical(monkeypatch):
    monkeypatch.setenv("SHOPVN_ALERT_MIN_SEVERITY", "critical")
    assert notify.should_send("warning") is False
    assert notify.should_send("critical") is True


def test_unknown_threshold_falls_back_to_warning(monkeypatch):
    monkeypatch.setenv("SHOPVN_ALERT_MIN_SEVERITY", "bogus")
    assert notify.should_send("warning") is True


def test_deliver_is_a_noop_without_any_channel(monkeypatch):
    for name in [
        "SHOPVN_SLACK_WEBHOOK_URL",
        "SHOPVN_ALERT_SMTP_HOST",
        "SHOPVN_ALERT_EMAIL_FROM",
        "SHOPVN_ALERT_EMAIL_TO",
    ]:
        monkeypatch.delenv(name, raising=False)
    assert notify.deliver("pipeline_failed", "critical", "2026-06-30", "k", "msg") == []


def test_email_requires_host_sender_and_recipients():
    assert notify.send_email(
        notify.AlertMessage("k", "critical", None, None, "m"),
        env={"SHOPVN_ALERT_SMTP_HOST": "smtp.example.invalid"},
    ) is False


def test_slack_without_url_returns_false():
    assert notify.send_slack(notify.AlertMessage("k", "critical", None, None, "m"), url="") is False


def test_email_message_has_recipients_and_no_secret():
    message = notify.AlertMessage("deadline_runtime", "critical", "2026-06-30", "run1", "late")
    email = notify.build_email(message, "ops@example.invalid", ["a@example.invalid", "b@example.invalid"])
    assert email["To"] == "a@example.invalid, b@example.invalid"
    assert "[ShopVN][CRITICAL] deadline_runtime (2026-06-30)" == email["Subject"]
    assert "password" not in email.get_content().lower()


def test_delivery_failure_is_swallowed(monkeypatch):
    def boom(message, **_):
        raise OSError("network down")

    monkeypatch.setattr(notify, "send_slack", boom)
    monkeypatch.setattr(notify, "send_email", lambda message, **_: False)
    assert notify.deliver("pipeline_failed", "critical", None, None, "m") == []


@pytest.mark.parametrize("severity", ["info"])
def test_info_is_never_delivered(monkeypatch, severity):
    called = []
    monkeypatch.setattr(notify, "send_slack", lambda *a, **k: called.append("slack") or True)
    assert notify.deliver("deploy_ok", severity, None, None, "m") == []
    assert called == []


def test_body_is_short_paragraphs_without_labels():
    message = notify.AlertMessage("marketplace_incomplete", "warning", "2026-06-04", "7ace0972", "missing files")
    body = message.body()
    paragraphs = body.split("\n\n")
    assert len(paragraphs) == 4
    assert "\n" not in "".join(paragraphs)
    assert "Loại cảnh báo" not in body and "Mức độ" not in body
    assert paragraphs[0] == "Dữ liệu sàn thương mại điện tử chưa đủ cho ngày nghiệp vụ 2026-06-04."
    assert "Mã lần chạy 7ace0972." in paragraphs[3]
    assert paragraphs[3].endswith("Xem log task tại http://127.0.0.1:18081/dags.")
