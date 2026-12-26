"""Optional outbound alert delivery (Slack webhook and/or SMTP email).

Design rules:
- Alerts are always persisted in ops.alert first; delivery is best-effort on top of that.
- Nothing is sent unless the operator sets the variables below. No recipient or channel
  is chosen by the code.
- Secrets (webhook URL, SMTP password) come from environment variables only, never from
  code or repository files.

Environment variables:
  SHOPVN_SLACK_WEBHOOK_URL   Incoming-webhook URL of the alert channel (optional).
  SHOPVN_ALERT_SMTP_HOST     SMTP server host (optional).
  SHOPVN_ALERT_SMTP_PORT     SMTP port, default 587 (STARTTLS).
  SHOPVN_ALERT_SMTP_USER     SMTP login (optional).
  SHOPVN_ALERT_SMTP_PASSWORD SMTP password (optional).
  SHOPVN_ALERT_EMAIL_FROM    Sender address (required with SMTP).
  SHOPVN_ALERT_EMAIL_TO      Comma-separated recipients (required with SMTP).
  SHOPVN_ALERT_MIN_SEVERITY  "warning" (default) or "critical". Info is never sent.
"""

from __future__ import annotations

import json
import logging
import os
import smtplib
import ssl
import urllib.request
from dataclasses import dataclass
from email.message import EmailMessage

log = logging.getLogger(__name__)
SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


@dataclass(frozen=True)
class AlertMessage:
    kind: str
    severity: str
    business_date: str | None
    run_key: str | None
    text: str

    def subject(self) -> str:
        date = self.business_date or "-"
        return f"[ShopVN][{self.severity.upper()}] {self.kind} ({date})"

    def body(self) -> str:
        guide = KIND_GUIDE.get(self.kind, DEFAULT_GUIDE)
        head = guide["title"] + (f" cho ngày nghiệp vụ {self.business_date}" if self.business_date else "") + "."
        detail = self.text.strip()
        detail = detail if detail.endswith((".", "!", "?")) else detail + "."
        paragraphs = [head, guide["what"], f"Chi tiết kỹ thuật: {detail}"]
        run = f"Mã lần chạy {self.run_key}. " if self.run_key else ""
        paragraphs.append(f"{run}Xem log task tại {AIRFLOW_UI}/dags.")
        return "\n\n".join(paragraphs)


AIRFLOW_UI = "http://127.0.0.1:18081"

KIND_GUIDE = {
    "pipeline_failed": {
        "title": "Pipeline thất bại",
        "what": "Một task trong DAG bị lỗi và đã hết số lần thử lại.",
    },
    "task_retry": {
        "title": "Task đang được thử lại",
        "what": "Một task bị lỗi tạm thời và Airflow đang thử lại theo cấu hình.",
    },
    "deadline_runtime": {
        "title": "Vượt thời hạn chạy của DAG",
        "what": "DAG chạy quá 30 phút kể từ lúc được xếp hàng.",
    },
    "inventory_failed": {
        "title": "Quan sát tồn kho thất bại",
        "what": "Lần quan sát tồn kho của ngày không lấy được đủ dữ liệu từ nguồn.",
    },
    "marketplace_incomplete": {
        "title": "Dữ liệu sàn thương mại điện tử chưa đủ",
        "what": "Một số file đối tác bị thiếu hoặc bị từ chối khi kiểm tra checksum.",
    },
    "marketplace_failed": {
        "title": "Luồng sàn thương mại điện tử thất bại",
        "what": "Luồng xử lý dữ liệu sàn bị lỗi, không tạo được kết quả đã kiểm tra.",
    },
    "validation_failed": {
        "title": "Đối soát trước khi công bố thất bại",
        "what": "Số liệu ứng viên không khớp với Trino hoặc với nguồn độc lập khi đối soát.",
    },
}

DEFAULT_GUIDE = {
    "title": "Cảnh báo vận hành",
    "what": "Hệ thống ghi nhận một sự kiện cần xem.",
}


def _min_severity() -> str:
    value = os.getenv("SHOPVN_ALERT_MIN_SEVERITY", "warning").strip().lower()
    return value if value in SEVERITY_RANK and value != "info" else "warning"


def should_send(severity: str) -> bool:
    return SEVERITY_RANK.get(severity, 0) >= SEVERITY_RANK[_min_severity()] and severity != "info"


def send_slack(message: AlertMessage, url: str | None = None, timeout: float = 10.0) -> bool:
    url = url if url is not None else os.getenv("SHOPVN_SLACK_WEBHOOK_URL", "")
    if not url:
        return False
    payload = json.dumps({"text": f"*{message.subject()}*\n{message.body()}"}).encode("utf-8")
    request = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - operator-set URL
        return 200 <= response.status < 300


def build_email(message: AlertMessage, sender: str, recipients: list[str]) -> EmailMessage:
    email = EmailMessage()
    email["Subject"] = message.subject()
    email["From"] = sender
    email["To"] = ", ".join(recipients)
    email.set_content(message.body())
    return email


def send_email(message: AlertMessage, env: dict[str, str] | None = None) -> bool:
    env = dict(os.environ) if env is None else env
    host = env.get("SHOPVN_ALERT_SMTP_HOST", "")
    sender = env.get("SHOPVN_ALERT_EMAIL_FROM", "")
    recipients = [r.strip() for r in env.get("SHOPVN_ALERT_EMAIL_TO", "").split(",") if r.strip()]
    if not host or not sender or not recipients:
        return False
    port = int(env.get("SHOPVN_ALERT_SMTP_PORT", "587"))
    user = env.get("SHOPVN_ALERT_SMTP_USER", "")
    password = env.get("SHOPVN_ALERT_SMTP_PASSWORD", "")
    email = build_email(message, sender, recipients)
    with smtplib.SMTP(host, port, timeout=15) as smtp:
        smtp.starttls(context=ssl.create_default_context())
        if user:
            smtp.login(user, password)
        smtp.send_message(email)
    return True


def deliver(kind: str, severity: str, business_date: str | None, run_key: str | None, text: str) -> list[str]:
    """Send one alert to every configured channel. Returns the channels that accepted it.

    Delivery failures are logged and never raised: the alert is already in ops.alert.
    """
    if not should_send(severity):
        return []
    message = AlertMessage(kind, severity, business_date, run_key, text)
    delivered: list[str] = []
    for name, sender in (("slack", send_slack), ("email", send_email)):
        try:
            if sender(message):
                delivered.append(name)
        except Exception as exc:  # noqa: BLE001 - delivery must not fail the DAG task
            log.warning("alert delivery via %s failed: %s", name, type(exc).__name__)
    return delivered
