"""Capture evidence screenshots of the running ShopVN stack for the report.

Drives Microsoft Edge (headless) through the Chrome DevTools Protocol, so pages that need a login can be
captured with a real session cookie. Credentials are read from runtime/ files and are never printed.

Usage (Edge is started by this script; the portal and the services must already be running):
    .venv\\Scripts\\python.exe scripts\\reporting\\capture_screenshots.py [name ...]
"""

import base64
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import websocket  # websocket-client

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "reports" / "figures" / "screenshots"
PROFILE = Path("E:/tools/shot-profile")
EDGE = Path("C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe")
PORT = 9222
WIDTH, HEIGHT = 1600, 1000


def local_access():
    return json.loads((ROOT / "runtime" / "airflow" / "local-access.json").read_text(encoding="utf-8"))


class Browser:
    def __init__(self):
        PROFILE.mkdir(parents=True, exist_ok=True)
        self.proc = subprocess.Popen([str(EDGE), "--headless=new", f"--remote-debugging-port={PORT}",
                                      f"--user-data-dir={PROFILE}", f"--window-size={WIDTH},{HEIGHT}",
                                      "--hide-scrollbars", "--disable-gpu", "about:blank"],
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(60):
            try:
                targets = json.load(urllib.request.urlopen(f"http://127.0.0.1:{PORT}/json/list", timeout=2))
                page = next(t for t in targets if t["type"] == "page")
                break
            except Exception:
                time.sleep(1)
        else:
            raise SystemExit("Edge DevTools endpoint did not start")
        self.ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=60, suppress_origin=True)
        self.next_id = 0
        self.call("Page.enable")
        self.call("Network.enable")
        self.call("Emulation.setDeviceMetricsOverride", {"width": WIDTH, "height": HEIGHT,
                                                          "deviceScaleFactor": 1, "mobile": False})

    def call(self, method, params=None):
        self.next_id += 1
        mid = self.next_id
        self.ws.send(json.dumps({"id": mid, "method": method, "params": params or {}}))
        while True:
            msg = json.loads(self.ws.recv())
            if msg.get("id") == mid:
                if "error" in msg:
                    raise RuntimeError(f"{method}: {msg['error']}")
                return msg.get("result", {})

    def set_cookie(self, name, value, url):
        self.call("Network.setCookie", {"name": name, "value": value, "url": url})

    def navigate(self, url, settle=6.0, script=None):
        self.call("Page.navigate", {"url": url})
        time.sleep(settle)
        if script:
            self.call("Runtime.evaluate", {"expression": script, "awaitPromise": True})
            time.sleep(settle)

    def screenshot(self, path: Path):
        data = self.call("Page.captureScreenshot", {"format": "png", "captureBeyondViewport": False})["data"]
        path.write_bytes(base64.b64decode(data))
        print("saved", path.relative_to(ROOT).as_posix(), flush=True)

    def close(self):
        try:
            self.ws.close()
        finally:
            self.proc.terminate()


def login_grafana(url):
    pw = local_access()["grafana_password"]
    req = urllib.request.Request(f"{url}/login", data=json.dumps({"user": "admin", "password": pw}).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=30) as resp:
        for header in resp.headers.get_all("Set-Cookie") or []:
            if header.startswith("grafana_session="):
                return header.split(";")[0].split("=", 1)[1]
    raise SystemExit("Grafana login did not return a session cookie")


def login_form(browser, login_url, username, password, settle=6.0):
    """Fill the username/password form in the page and submit it (works for Airflow, Superset and MinIO)."""
    browser.navigate(login_url, settle=settle)
    js = """(() => {
      const u = document.querySelector('input[name=username],input[name=user],input#username,input[autocomplete=username],input[type=text]');
      const p = document.querySelector('input[type=password]');
      if (!u || !p) return 'no form';
      const set = (el, v) => { const s = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set;
                               s.call(el, v); el.dispatchEvent(new Event('input', {bubbles: true})); };
      set(u, %s); set(p, %s);
      (p.form ? p.form : document.querySelector('form')).requestSubmit();
      return 'submitted';
    })()""" % (json.dumps(username), json.dumps(password))
    result = browser.call("Runtime.evaluate", {"expression": js}).get("result", {}).get("value")
    if result != "submitted":
        # No form: the browser profile may already hold a session. The page is checked by eye in the saved image.
        print(f"no login form at {login_url} (session may already exist); continuing")
        return
    time.sleep(settle)


def superset_password():
    for line in (ROOT / "runtime" / "superset" / "credentials.env").read_text(encoding="utf-8").splitlines():
        if line.startswith("SUPERSET_ADMIN_PASSWORD="):
            return line.split("=", 1)[1].strip()
    raise SystemExit("SUPERSET_ADMIN_PASSWORD not found")


def dotenv(key):
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if line.startswith(key + "="):
            return line.split("=", 1)[1].strip()
    raise SystemExit(f"{key} not found in .env")


# name: (kind, url, settle seconds)
#   kind: "page" = open url; "grafana" = session cookie; "airflow", "superset", "minio" = login form first
# Portal views whose category chart sits below the first screen: the capture scrolls it into view.
SCROLL_TO_CHART = {"product-overview"}

JOBS = {
    # The portal keeps its view in memory (no URL hash), so portal pages are opened with "portal-view": the view id
    # is passed to the portal's navigate() function.
    "portal-finance": ("portal-view", "finance", 8),
    "portal-settlement": ("portal-view", "settlement", 8),
    "portal-logistics": ("portal-view", "logistics", 8),
    "portal-customers": ("portal-view", "customer-overview", 8),
    "portal-product": ("portal-view", "product-overview", 8),
    "portal-inventory": ("portal-view", "inventory", 8),
    "portal-data-quality": ("portal-view", "data-quality", 8),
    "portal-quality": ("portal-view", "quality", 8),
    "portal-streaming": ("portal-view", "streaming", 8),
    "prometheus-targets": ("page", "http://127.0.0.1:19090/targets", 5),
    "grafana-pipeline": ("grafana", "http://127.0.0.1:13000/d/shopvn-operations/shopvn-e28094-pipeline-and-data-quality", 10),
    "airflow-dashboard": ("airflow", "http://127.0.0.1:18081/", 8),
    "airflow-dags": ("airflow", "http://127.0.0.1:18081/dags", 8),
    "superset-home": ("superset", "http://127.0.0.1:18088/superset/welcome/", 8),
    "minio-buckets": ("minio", "http://127.0.0.1:9001/browser", 8),
    "trino-ui": ("trino", "http://127.0.0.1:18080/ui/", 6),
}


FIGURES = ROOT / "docs" / "reports" / "figures"
# Vector figures rendered to PNG at 2x for the report: name -> (svg file, output png)
SVG_FIGURES = {
    "pipeline-overview": (FIGURES / "pipeline-overview.svg", FIGURES / "pipeline-overview.png"),
}


def render_svg(browser, svg_path: Path, out_png: Path, scale=2):
    browser.call("Emulation.setDeviceMetricsOverride", {"width": 1600, "height": 900,
                                                         "deviceScaleFactor": scale, "mobile": False})
    browser.navigate(svg_path.as_uri(), settle=2)
    browser.screenshot(out_png)
    browser.call("Emulation.setDeviceMetricsOverride", {"width": WIDTH, "height": HEIGHT,
                                                         "deviceScaleFactor": 1, "mobile": False})


def main(names):
    chosen = names or list(JOBS)
    browser = Browser()
    try:
        for name in chosen:
            if name in SVG_FIGURES:
                render_svg(browser, *SVG_FIGURES[name])
                continue
            kind, url, settle = JOBS[name]
            if kind == "grafana":
                session = login_grafana("http://127.0.0.1:13000")
                browser.set_cookie("grafana_session", session, "http://127.0.0.1:13000")
                browser.navigate(url, settle=settle)
            elif kind == "airflow":
                acc = local_access()
                login_form(browser, "http://127.0.0.1:18081/", acc["username"], acc["airflow_password"])
                browser.navigate(url, settle=settle)
            elif kind == "superset":
                login_form(browser, "http://127.0.0.1:18088/login/", "admin", superset_password())
                browser.navigate(url, settle=settle)
            elif kind == "minio":
                login_form(browser, "http://127.0.0.1:9001/login", dotenv("SPIKE_MINIO_USER"),
                           dotenv("SPIKE_MINIO_PASSWORD"))
                browser.navigate(url, settle=settle)
                # MinIO shows a licence dialog on first use; acknowledge it so the bucket list is visible.
                browser.call("Runtime.evaluate", {"expression": (
                    "(() => { const b = [...document.querySelectorAll('button')].find(x => /acknowledge/i.test(x.textContent)); "
                    "if (b) b.click(); return !!b; })()")})
                time.sleep(2)
            elif kind == "portal-view":
                # The portal keeps the current view in memory (no URL hash): open it, then call its navigate().
                browser.navigate("http://127.0.0.1:18110/", settle=6)
                browser.call("Runtime.evaluate", {"expression": f"navigate({url!r})", "awaitPromise": True})
                time.sleep(settle)
                if url in SCROLL_TO_CHART:
                    browser.call("Runtime.evaluate", {"expression": "document.getElementById('chart')?.scrollIntoView({block: 'start'})"})
                    time.sleep(1)
            elif kind == "trino":
                # Trino runs without a password (insecure authentication): the login form only takes a user name.
                browser.navigate("http://127.0.0.1:18080/ui/", settle=5)
                browser.call("Runtime.evaluate", {"expression": (
                    "(() => { const u = document.querySelector('input'); const s = Object.getOwnPropertyDescriptor("
                    "HTMLInputElement.prototype, 'value').set; s.call(u, 'readiness'); "
                    "u.dispatchEvent(new Event('input', {bubbles: true})); "
                    "const b = [...document.querySelectorAll('button')].find(x => /log in/i.test(x.textContent)); "
                    "if (b) b.click(); return !!b; })()")})
                time.sleep(settle)
                browser.navigate(url, settle=settle)
            else:
                browser.navigate(url, settle=settle)
            browser.screenshot(OUT / f"{name}.png")
    finally:
        browser.close()


if __name__ == "__main__":
    main(sys.argv[1:])
