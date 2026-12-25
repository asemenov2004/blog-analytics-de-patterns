"""Скриншоты UI для отчёта по лабе 5 → reports/lab-05/img/*.png (Playwright + установленный Edge).

Airflow: DAG visits_quality_daily после пяти запусков (два зелёных, три остановлены аудитом) и задачи
упавшего запуска. Redpanda Console: субъект lab05-visits-value в Schema Registry (две версии схемы).
"""
from __future__ import annotations

from pathlib import Path

from playwright.sync_api import sync_playwright

IMG = Path(__file__).resolve().parent / "img"
AIRFLOW = "http://localhost:18088"
CONSOLE = "http://localhost:18080"


def login(page) -> None:
    page.goto(f"{AIRFLOW}/auth/login", wait_until="load")
    page.wait_for_selector("input[name=username]", timeout=60000)
    page.fill("input[name=username]", "admin")
    page.fill("input[name=password]", "admin")
    page.keyboard.press("Enter")
    page.wait_for_url(lambda url: "login" not in url, timeout=60000)


def airflow(page) -> None:
    login(page)
    page.goto(f"{AIRFLOW}/dags/visits_quality_daily", wait_until="load", timeout=60000)
    page.wait_for_timeout(5000)
    page.screenshot(path=str(IMG / "airflow_quality_daily.png"))
    print("ok airflow_quality_daily")
    page.goto(f"{AIRFLOW}/dags/visits_observer_offline", wait_until="load", timeout=60000)
    page.wait_for_timeout(5000)
    page.screenshot(path=str(IMG / "airflow_observer_offline.png"))
    print("ok airflow_observer_offline")


def registry(page) -> None:
    page.goto(f"{CONSOLE}/schema-registry/subjects/lab05-visits-value?version=latest", wait_until="load",
              timeout=60000)
    page.wait_for_timeout(5000)
    page.screenshot(path=str(IMG / "console_schema_registry.png"))
    print("ok console_schema_registry")


def main() -> None:
    IMG.mkdir(exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page(viewport={"width": 1600, "height": 1150})
        airflow(page)
        registry(page)
        browser.close()


if __name__ == "__main__":
    main()
