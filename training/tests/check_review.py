"""Independent browser acceptance checks for the offline human review HTML.

Uses existing Data_label_review/v1 pages and immutable source files. All browser
state and exports are isolated in temporary storage; never writes labels or sources.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
REVIEW = DATA / "Data_label_review" / "v1"
LIVES = tuple(f"live_{n:03d}" for n in range(1, 8))


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def test_live(browser, live: str, temp: Path) -> dict:
    page_path = REVIEW / f"{live}.html"
    check(page_path.is_file(), f"Missing review page: {page_path}")
    context = browser.new_context(accept_downloads=True)
    page = context.new_page()
    requests: list[str] = []
    page.on("request", lambda request: requests.append(request.url))
    page.goto(page_path.as_uri(), wait_until="load")
    check(page.locator("#status").inner_text() == "", f"{live}: unexpected startup status")
    check(page.locator("#meta").inner_text().find("reviewed 0") >= 0,
          f"{live}: human decisions were prefilled")
    check(page.locator("#meta").inner_text().find("legacy positive:") >= 0,
          f"{live}: legacy hint not identified")
    check(page.locator("#text").inner_text() != "", f"{live}: no initial segment rendered")
    external = [url for url in requests if not url.startswith("file:")]
    check(not external, f"{live}: page attempted network access: {external}")

    original = page.locator("#meta").inner_text()
    page.keyboard.press("j")
    check(page.locator("#meta").inner_text() != original, f"{live}: j did not navigate")
    page.keyboard.press("k")
    check(page.locator("#meta").inner_text() == original, f"{live}: k did not return")
    row_data = page.evaluate("P.rows[pos]")
    has_product = any(item["type"] == "product" for item in row_data["intervals"])
    if has_product:
        page.keyboard.press("1")
        check(page.locator("#decision").input_value() == "positive", f"{live}: 1 shortcut failed")
    else:
        page.keyboard.press("2")
        check(page.locator("#decision").input_value() == "negative", f"{live}: 2 shortcut failed")
        page.locator("#hard").check()
    page.locator("#reviewer").fill("Acceptance Tester")
    page.locator("#version").fill("test-v1")
    page.locator("#evidence").fill("Synthetic acceptance-test evidence")
    page.locator("#evidence").press("Control+Enter")
    check("reviewed 1" in page.locator("#meta").inner_text(), f"{live}: Ctrl+Enter did not save")
    check("legacy positive: " in page.locator("#meta").inner_text(),
          f"{live}: legacy/human provenance display missing")

    with page.expect_download() as download_info:
        page.locator("#export").click()
    download = download_info.value
    export = temp / f"{live}.json"
    download.save_as(export)
    document = json.loads(export.read_text(encoding="utf-8"))
    check(document["reviewer"] == "Acceptance Tester" and len(document["decisions"]) == 1,
          f"{live}: export did not contain exactly the synthetic human decision")
    check(document["decisions"][0]["evidence"] == "Synthetic acceptance-test evidence",
          f"{live}: exported evidence mismatch")
    check(document["decisions"][0]["decision"] == ("positive" if has_product else "negative"),
          f"{live}: synthetic decision does not match product eligibility")
    check(document["decisions"][0]["hard_negative"] is (not has_product),
          f"{live}: hard-negative synthetic label mismatch")

    # Verify positive outside product is rejected independently of valid save.
    if not has_product:
        page.locator("#decision").select_option("positive")
        page.locator("#hard").uncheck()
        page.locator("#save").click()
        check("Positive outside product" in page.locator("#status").inner_text(),
              f"{live}: positive outside product was not rejected")
        page.locator("#decision").select_option("negative")
        page.locator("#hard").check()
        page.locator("#save").click()
        check("reviewed 1" in page.locator("#meta").inner_text(),
              f"{live}: valid negative could not be restored after rejection")

    # A fresh isolated context proves explicit export resume works independently
    # of localStorage and that conflicting/malformed exports fail closed.
    context2 = browser.new_context()
    resumed = context2.new_page()
    resumed.goto(page_path.as_uri(), wait_until="load")
    resumed.locator("#import").set_input_files(str(export))
    check("reviewed 1" in resumed.locator("#meta").inner_text(), f"{live}: export resume failed")
    expected_decision = "positive" if has_product else "negative"
    check(resumed.locator("#decision").input_value() == expected_decision,
          f"{live}: resumed label lost")
    check("legacy positive:" in resumed.locator("#meta").inner_text(),
          f"{live}: legacy hint is not separately presented")

    malformed = temp / f"{live}-bad.json"
    malformed.write_text('{"review_version":"x","review_version":"y"}', encoding="utf-8")
    resumed.locator("#import").set_input_files(str(malformed))
    check("Import rejected" in resumed.locator("#status").inner_text(),
          f"{live}: duplicate-key invalid export was accepted")
    stale = json.loads(export.read_text(encoding="utf-8"))
    stale["manifest_sha256"] = "stale"
    malformed.write_text(json.dumps(stale), encoding="utf-8")
    resumed.locator("#import").set_input_files(str(malformed))
    check("Import rejected" in resumed.locator("#status").inner_text(),
          f"{live}: stale export was accepted")
    context2.close()
    context.close()
    return {"live": live, "usable_segments": int(original.split(";")[0].split("/")[1]),
            "export_decisions": len(document["decisions"]), "network_requests": len(requests)}


def main() -> int:
    sources = sorted((DATA / "Data_processed").rglob("*"))
    protected = [p for p in sources if p.is_file()]
    before = {p: digest(p) for p in protected}
    with tempfile.TemporaryDirectory(prefix="review-acceptance-") as directory:
        temp = Path(directory)
        with sync_playwright() as playwright:
            executable = os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")
            browser = playwright.chromium.launch(headless=True, executable_path=executable)
            try:
                reports = [test_live(browser, live, temp) for live in LIVES]
            finally:
                browser.close()
        check(not list(temp.glob("**/*-review.json")), "Unexpected persistent review exports")
    after = {p: digest(p) for p in protected if p.exists()}
    check(before == after and len(before) == len(after), "Original processed source files changed")
    print(json.dumps({"result": "PASS", "pages": reports, "human_decisions_prefilled": 0,
                      "source_files_unchanged": True, "persistent_test_exports": 0}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
