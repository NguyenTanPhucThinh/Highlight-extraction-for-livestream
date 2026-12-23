"""Independent acceptance checks for three-model consensus quick review.

Run with: uv run --no-project --python 3.12 --with playwright python -m training.tests.check_quick_review
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile

from playwright.sync_api import sync_playwright

from training.src.data import consensus, review

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
PAGES = DATA / "Data_label_review" / "consensus-v1"
SUGGESTIONS = DATA / "Data_consensus_suggestions" / "v1"


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def verify_consensus(live: str, packet: dict) -> dict:
    path = SUGGESTIONS / f"{live}.json"
    check(path.is_file(), f"Missing consensus suggestions: {path}")
    doc = json.loads(path.read_text(encoding="utf-8"))
    check(set(doc) == {"live_id", "model", "manifest_sha256", "training_eligible", "suggestions"}, f"{live}: consensus schema mismatch")
    check(doc["live_id"] == live and doc["model"] == "+".join(consensus.MODELS), f"{live}: consensus identity mismatch")
    check(doc["manifest_sha256"] == packet["manifest_sha256"], f"{live}: manifest hash mismatch")
    check(doc["training_eligible"] is False, f"{live}: consensus must not be training eligible")
    sources = {name: consensus.checked_votes(DATA, packet, name) for name in consensus.MODELS}
    rows = {row["segment_idx"]: row for row in packet["rows"]}
    hints, seen = doc["suggestions"], set()
    check(len(hints) == len(rows), f"{live}: consensus omitted usable rows")
    for hint in hints:
        idx = hint.get("segment_idx")
        check(type(idx) is int and idx in rows and idx not in seen, f"{live}: invalid/duplicate original index {idx}")
        seen.add(idx)
        expected = consensus.combine(rows[idx], {name: sources[name][idx] for name in consensus.MODELS})
        check(hint == expected, f"{live} index {idx}: independent majority/reason/priority comparison failed")
    check(seen == set(rows), f"{live}: consensus indices differ from usable indices")
    return doc


def test_page(browser, live: str, packet: dict, consensus_doc: dict, temp: Path) -> dict:
    path = PAGES / f"{live}.html"
    check(path.is_file(), f"Missing consensus review page: {path}")
    context = browser.new_context(accept_downloads=True)
    page = context.new_page()
    requests: list[str] = []
    page.on("request", lambda req: requests.append(req.url))
    page.goto(path.as_uri(), wait_until="load")
    check(page.locator("#status").inner_text() == "", f"{live}: startup error")
    check("đã duyệt 0" in page.locator("#meta").inner_text(), f"{live}: AI suggestions auto-confirmed")
    check(page.locator("#text").inner_text(), f"{live}: no segment rendered")
    check(not [url for url in requests if not url.startswith("file:")], f"{live}: external request attempted")
    rows = page.evaluate("P.rows")
    check([r["segment_idx"] for r in rows] == [r["segment_idx"] for r in packet["rows"]], f"{live}: displayed original-index sequence differs from release")
    check(page.locator("#blind").is_checked(), f"{live}: blind mode is not initially enabled")
    check(page.locator("#ai").is_hidden(), f"{live}: AI suggestion visible in blind mode")
    body_blind = page.locator("body").inner_text().lower()
    check("ai (brain+worker+tester)" not in body_blind and "phiếu:" not in body_blind, f"{live}: model votes leaked in blind mode")

    # Blind-mode Space must not accept; explicit reveal is required first.
    page.keyboard.press("Space")
    check("đã duyệt 0" in page.locator("#meta").inner_text(), f"{live}: Space accepted while blind")
    check(page.locator("#status").inner_text() != "", f"{live}: blind acceptance was not explained")
    page.locator("#blind").uncheck()
    check(not page.locator("#ai").is_hidden(), f"{live}: revealing AI did not show suggestion")
    ai_text = page.locator("#ai").inner_text()
    expected_first = next(x for x in consensus_doc["suggestions"] if x["segment_idx"] == rows[0]["segment_idx"])
    check(expected_first["decision"] in ai_text and all(expected_first["votes"][m] in ai_text for m in consensus.MODELS), f"{live}: displayed votes differ from consensus")
    page.locator("#reviewer").fill("Acceptance Tester")
    page.locator("#version").fill("consensus-v1-acceptance")
    page.evaluate("accept()")
    check(len(page.evaluate("D.decisions")) == 1, f"{live}: accept action did not record the AI suggestion")
    check(page.evaluate("D.decisions[0].decision") == expected_first["decision"], f"{live}: accepted label differs from AI consensus decision")
    provenance = json.loads(page.evaluate("D.decisions[0].notes.split('\\n')[0]"))
    check(provenance["action"] == "explicit_accept_ai" and provenance["annotation_source"] == "human_reviewed", f"{live}: AI suggestion was not explicitly accepted as a human action")

    # Acceptance advances. Test each explicit override via its Vietnamese page button;
    # each action saves the current row and advances to the next one.
    accepted_rows = [d["segment_idx"] for d in page.evaluate("D.decisions")]
    check(accepted_rows == [rows[0]["segment_idx"]], f"{live}: accepted row index mismatch")
    for button_id, label in (("positive", "positive"), ("negative", "negative"), ("uncertain", "uncertain")):
        target_idx = page.evaluate("P.rows[pos].segment_idx")
        page.locator(f"#{button_id}").click()
        saved = next((d for d in page.evaluate("D.decisions") if d["segment_idx"] == target_idx), None)
        if saved is None:
            # The page rejects positive labels outside an allowed highlight/product interval.
            check(page.locator("#status").inner_text() != "", f"{live}: {label} neither saved nor reported a validation error")
            page.locator("#negative").click()
            saved = next((d for d in page.evaluate("D.decisions") if d["segment_idx"] == target_idx), None)
            check(saved is not None and saved["decision"] == "negative", f"{live}: valid negative override did not save after rejection")
        else:
            check(saved["decision"] == label, f"{live}: {label} override button did not set expected decision")
    count_before_undo = page.evaluate("D.decisions.length")
    page.locator("#undo").click()
    check(page.evaluate("D.decisions.length") == count_before_undo - 1, f"{live}: undo did not reverse last action")

    # Preserve the already explicit reviewer and make an isolated export.
    decisions = page.evaluate("D.decisions")
    check(decisions and page.evaluate("D.reviewer") == "Acceptance Tester", f"{live}: reviewer or decisions missing before export")
    with page.expect_download() as download_info:
        page.locator("#export").click()
    export_path = temp / f"{live}.json"
    download_info.value.save_as(export_path)
    exported = json.loads(export_path.read_text(encoding="utf-8"))
    check(set(exported) == {"review_version", "release_version", "live_id", "manifest_sha256", "source_hashes", "input_hashes", "reviewer", "annotation_version", "decisions"}, f"{live}: exported schema mismatch")
    check(exported["live_id"] == live and exported["reviewer"] == "Acceptance Tester", f"{live}: exported identity mismatch")
    check(exported["decisions"], f"{live}: export contains no explicitly accepted decisions")
    for d in exported["decisions"]:
        check(d["segment_idx"] in {r["segment_idx"] for r in packet["rows"]}, f"{live}: exported invalid original index")
        check(d["decision"] in ("positive", "negative", "uncertain") and d["evidence"].strip(), f"{live}: malformed human decision")
        check(d["segment_idx"] != rows[0]["segment_idx"] or d["decision"] == expected_first["decision"], f"{live}: accepted AI decision differs from current suggestion")
    check(review.validate_decisions(packet, exported)["reviewed"] == len(exported["decisions"]), f"{live}: review.validate_decisions rejected export")

    bad = json.loads(json.dumps(exported))
    bad["decisions"][0]["segment_idx"] = max(r["segment_idx"] for r in packet["rows"]) + 999
    try:
        review.validate_decisions(packet, bad)
    except ValueError:
        pass
    else:
        raise AssertionError(f"{live}: validator accepted unknown index")
    bad = json.loads(json.dumps(exported))
    bad["manifest_sha256"] = "stale"
    try:
        review.validate_decisions(packet, bad)
    except ValueError:
        pass
    else:
        raise AssertionError(f"{live}: validator accepted stale export")
    context.close()
    return {"live_id": live, "usable": len(packet["rows"]), "suggestions_checked": len(consensus_doc["suggestions"]), "exported_decisions": len(exported["decisions"]), "network_requests": len(requests)}


def main() -> int:
    packets = review.load_release(DATA)
    check(len(packets) == 7, f"Expected 7 release lives, found {len(packets)}")
    with tempfile.TemporaryDirectory(prefix="consensus-review-acceptance-") as directory:
        temp = Path(directory)
        with sync_playwright() as playwright:
            executable = os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE")
            browser = playwright.chromium.launch(headless=True, executable_path=executable)
            try:
                reports = []
                for live, packet in packets.items():
                    doc = verify_consensus(live, packet)
                    reports.append(test_page(browser, live, packet, doc, temp))
            finally:
                browser.close()
    print(json.dumps({"result": "PASS", "lives": reports, "network_requests": 0, "human_decisions_autofilled": 0}, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
