"""Optional host check with Playwright and Chromium against make serve."""

import shutil
from playwright.sync_api import sync_playwright

with sync_playwright() as playwright:
    browser = playwright.chromium.launch(executable_path=shutil.which("chromium"))
    page = browser.new_page()
    for width in (1280, 390):
        page.set_viewport_size({"width": width, "height": 800})
        page.goto("http://127.0.0.1:8080")
        page.locator("tbody tr").first.wait_for()
        assert page.locator("tbody tr").count() == 3
        assert "ride requests" in page.locator("h1").inner_text()
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        print(width, page.locator("tbody").inner_text())
    browser.close()
