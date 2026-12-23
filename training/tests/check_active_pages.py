"""Exercise an actual annotation round in a disposable, offline Chromium profile."""
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from playwright.sync_api import sync_playwright

from training.src.data.review import load_release, validate_decisions


def check(plan_path, name):
    root = Path('data')
    packets = load_release(root)
    plan = json.loads(plan_path.read_bytes())
    expected = {(r['live_id'], r['segment_idx']) for r in plan['queue']}
    seen = set()
    with sync_playwright() as p, TemporaryDirectory() as tmp:
        browser = p.chromium.launch()
        for live in sorted({live for live, idx in expected}):
            page = browser.new_page(offline=True, accept_downloads=True)
            errors = []
            page.on('pageerror', lambda err: errors.append(str(err)))
            page.goto((root / 'Data_label_review' / name / f'{live}.html').resolve().as_uri())
            assert not errors, errors
            assert page.locator('#blind').is_checked()
            assert page.evaluate('D.decisions.length') == 0
            page.fill('#reviewer', 'synthetic-only')
            page.fill('#version', 'test')
            page.locator('#text').click()
            page.keyboard.press('Space')
            assert page.evaluate('D.decisions.length') == 0
            if sum(a == live for a, _ in expected) > 1:
                page.keyboard.press('j')
                current = page.evaluate('pos')
                page.click('#reveal')
                assert page.evaluate('pos') == current
                page.click('#reveal')
                page.locator('#text').click()
                page.keyboard.press('k')
            page.keyboard.press('2')
            page.keyboard.press('u')
            assert page.evaluate('D.decisions.length') == 0
            for _ in range(sum(a == live for a, _ in expected)):
                key = live, page.evaluate('P.rows[pos].segment_idx')
                assert key in expected and key not in seen, key
                seen.add(key)
                page.keyboard.press('3')
            assert page.evaluate('pos') == -1
            page.keyboard.press('j')
            assert page.evaluate('pos') == -1
            with page.expect_download() as download:
                page.click('#export')
            target = Path(tmp) / (live + '.json')
            download.value.save_as(target)
            export = json.loads(target.read_bytes())
            validate_decisions(packets[live], export)
            assert {(live, d['segment_idx']) for d in export['decisions']} == {i for i in expected if i[0] == live}
            assert not errors, errors
            page.close()
        browser.close()
    assert seen == expected
    print('PASS: offline round, undo, no prefill, export, exact queue coverage:', len(seen))


if __name__ == '__main__':
    check(Path(sys.argv[1]), sys.argv[2])
