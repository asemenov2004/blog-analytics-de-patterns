"""Скриншоты UI для отчёта по лабе 4 → reports/lab-04/img/*.png (Playwright + установленный Edge).

Airflow: DAG visits_value_daily после бэкфилла. Redpanda Console: сообщение топика lab04_visits_enriched
с раскрытыми заголовками (Metadata Decorator).
"""
from __future__ import annotations

from pathlib import Path

from playwright.sync_api import sync_playwright

IMG = Path(__file__).resolve().parent / "img"
AIRFLOW = "http://localhost:18088"
CONSOLE = "http://localhost:18080"


def airflow(page) -> None:
    page.goto(f"{AIRFLOW}/auth/login", wait_until="load")
    page.wait_for_selector("input[name=username]", timeout=60000)
    page.fill("input[name=username]", "admin")
    page.fill("input[name=password]", "admin")
    page.keyboard.press("Enter")
    page.wait_for_url(lambda url: "login" not in url, timeout=60000)
    page.goto(f"{AIRFLOW}/dags/visits_value_daily", wait_until="load", timeout=60000)
    page.wait_for_timeout(5000)
    page.screenshot(path=str(IMG / "airflow_value_daily.png"))
    print("ok airflow_value_daily")


def console(page) -> None:
    page.goto(f"{CONSOLE}/topics/lab04_visits_enriched?p=-1&s=50&o=-2#messages", wait_until="load", timeout=60000)
    page.wait_for_timeout(5000)
    row = page.locator("table tbody tr").first
    row.locator("button").first.click()
    page.wait_for_timeout(1500)
    tab = page.get_by_role("tab", name="Headers")
    if tab.count():
        tab.first.click()
        page.wait_for_timeout(1000)
    page.screenshot(path=str(IMG / "console_headers.png"))
    print("ok console_headers")


def main() -> None:
    IMG.mkdir(exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 1600, "height": 1150})
        airflow(page)
        console(page)
        browser.close()


if __name__ == "__main__":
    main()
