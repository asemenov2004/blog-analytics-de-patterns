"""Скриншоты UI для отчёта по лабе 2 → reports/lab-02/img/*.png (Playwright + установленный Edge)."""
from __future__ import annotations

from pathlib import Path

from playwright.sync_api import sync_playwright

IMG = Path(__file__).resolve().parent / "img"
AIRFLOW = "http://localhost:18088"
CONSOLE = "http://localhost:18080"
SHOTS = {
    "airflow_static": f"{AIRFLOW}/dags/visits_stats_static",
    "airflow_dynamic": f"{AIRFLOW}/dags/visits_stats_dynamic",
    "console_dlq": f"{CONSOLE}/topics/visits_lab02_dlq",
}


def main() -> None:
    IMG.mkdir(exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 1600, "height": 900})
        page.goto(f"{AIRFLOW}/auth/login", wait_until="load")
        page.wait_for_selector("input[name=username]", timeout=60000)
        page.fill("input[name=username]", "admin")
        page.fill("input[name=password]", "admin")
        page.keyboard.press("Enter")
        page.wait_for_url(lambda url: "login" not in url, timeout=60000)
        for name, url in SHOTS.items():
            page.goto(url, wait_until="load", timeout=60000)
            page.wait_for_timeout(4000)
            page.screenshot(path=str(IMG / f"{name}.png"))
            print("ok", name)
        browser.close()


if __name__ == "__main__":
    main()
