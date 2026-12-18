"""Generate a dedicated offline blind-only live_003 workspace, never labels."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from training.src.data import quick_review, review
from training.src.data.prepare import strict_json

LIVE = 'live_003'
KEYS = ('review_version', 'release_version', 'live_id', 'manifest_sha256',
        'source_hashes', 'input_hashes')


def _replace_between(text, start, end, replacement):
    left, rest = text.split(start, 1)
    _, right = rest.split(end, 1)
    return left + replacement + end + right


def template():
    """Derive the original export/navigation UI, removing all hint code paths."""
    page = quick_review.PAGE
    page = page.replace('Duyệt nhanh Brain + Worker + Tester', 'Blind-only review')
    page = _replace_between(page, '<p>Chỉ văn bản', '<label>Bí danh',
                            '<p>Offline blind-only review. No training certification.</p>\n<label>Bí danh')
    # The end marker is retained by the helper.
    page = page.replace('<label>Bí danh<label>Bí danh', '<label>Bí danh')
    page = _replace_between(page, '<label>Bộ lọc', '<p id="status"',
                            '<label>Bộ lọc <select id="filter"><option value="all">All</option><option value="pending">Pending</option></select></label>\n')
    page = page.replace('<pre id="ai" hidden></pre>', '')
    page = page.replace('Nguồn và khoảng sản phẩm', 'Source binding')
    page = page.replace('<button id="accept">Chấp nhận AI [Space]</button>', '')
    page = _replace_between(page, '<p>Mỗi phím', '<script>',
                            '<p>Manual decisions only. Space does nothing. Export frequently.</p>\n')
    page = page.replace('const hints=new Map(B.suggestions.map(s=>[s.segment_idx,s]));', '')
    page = page.replace('offline-quick-review:consensus-v1:', 'offline-blind-test:blind-test-v1:')
    page = _replace_between(page, 'function eligible(r){', 'function render(){',
                            "function eligible(r){return $('filter').value!=='pending'||!D.decisions.some(d=>d.segment_idx===r.segment_idx);}\n")
    page = _replace_between(page, " const blind=$('blind').checked;", ' if(!r)', '')
    page = page.replace(", 'ai'", '')
    page = page.replace("'human','ai','provenance'", "'human','provenance'")
    page = page.replace("$('ai').hidden=true;", '')
    page = page.replace(', h=hints.get(r.segment_idx)', '')
    page = _replace_between(page, ' const visible=!blind;', " $('human').textContent", '')
    page = page.replace("JSON.stringify(blind?base:{...base,intervals:r.intervals,products:P.products},null,2)", 'JSON.stringify(base,null,2)')
    page = page.replace('function decide(label,acceptAI=false)', 'function decide(label)')
    page = _replace_between(page, " if(acceptAI&&", ' next.reviewer=',
                            ' const next=JSON.parse(JSON.stringify(D));\n')
    page = page.replace("action:acceptAI?'explicit_accept_ai':'human_override'", "action:'human_override'")
    page = page.replace("review_mode:$('blind').checked?'blind':'ai_assisted'", "review_mode:'blind'")
    page = _replace_between(page, " if(!$('blind').checked)", ' const x=', '')
    page = _replace_between(page, 'function accept(){', "for(const label of", '')
    page = _replace_between(page, "$('reveal').onclick=", "$('filter').onchange=", '')
    page = page.replace("if(e.key===' '){e.preventDefault();accept();}", "if(e.key===' '){e.preventDefault();return;}")
    # Fail closed for imports AND autosave, using exactly blind_validation._blind fields.
    marker = "  if(x.hard_negative&&"
    check = """   let provenance;
   try{provenance=strictParse(x.notes.split('\\n',1)[0]);}catch(e){throw Error('Blind provenance required');}
   const expected={annotation_source:'human_reviewed',action:'human_override',model:B.model,
    suggestion_sha256:B.suggestion_sha256,manifest_sha256:P.manifest_sha256,review_mode:'blind',
    reviewer:d.reviewer,annotation_version:d.annotation_version,evidence_quote:row.text};
   if(!same(provenance,expected)||x.evidence!==row.text)throw Error('Only bound blind decisions may be imported');
"""
    page = page.replace(marker, check + marker)
    page = page.replace(', revealed=false', '').replace('revealed=false;', '')
    return page


def load_packet(data_dir):
    """Read target transcript and product constraints, never decode legacy labels."""
    root = Path(data_dir).resolve()
    release = root / 'Data_text_release' / 'v1'
    manifest_path = release / 'dataset_manifest.json'
    if manifest_path.resolve() != manifest_path:
        raise ValueError('Redirected release')
    raw = manifest_path.read_bytes()
    manifest = strict_json(raw.decode('utf-8'))
    if (manifest.get('release_version') != 'v1' or manifest.get('text_only_review_ready') is not True
            or manifest.get('source_parity_verified') is not True or manifest.get('training_eligible') is not False):
        raise ValueError('Not an accepted review-only release')
    names = [f'{kind}/{LIVE}.{suffix}' for kind, suffix in
             [('annotations', 'json'), ('transcripts', 'jsonl'), ('reviews', 'jsonl')]]
    hashes, content = {}, {}
    for name in names:
        entries = [e for e in manifest['artifacts'] if e['path'] == name]
        path = release / name
        if len(entries) != 1 or path.resolve() != path:
            raise ValueError('Missing or redirected target artifact')
        data = path.read_bytes()
        hashes[name] = review.digest(data)
        if hashes[name] != entries[0]['sha256']:
            raise ValueError('Stale target artifact')
        if not name.startswith('reviews/'):
            content[name] = data
    annotation = strict_json(content[names[0]].decode('utf-8'))
    products = [s for s in annotation['segments'] if s['type'] == 'product']
    rows, seen = [], set()
    excluded = annotation['quarantined_segment_indices']
    for line in content[names[1]].decode('utf-8').splitlines():
        row = strict_json(line)
        idx = row['segment_idx']
        if type(idx) is not int or idx in seen or idx in excluded or row['live_id'] != LIVE:
            raise ValueError('Invalid target inventory')
        seen.add(idx)
        clean = {k: row[k] for k in ('segment_idx', 'text', 'start', 'end', 'context_run_id')}
        clean['intervals'] = [{'type': 'product'}] if any(s['start_idx'] <= idx <= s['end_idx'] for s in products) else []
        rows.append(clean)
    return dict(review_version=review.REVIEW_VERSION, release_version='v1', live_id=LIVE,
                manifest_sha256=review.digest(raw), source_hashes=annotation['source_hashes'],
                input_hashes=hashes, rows=rows, quarantined_segment_indices=excluded)


def generate(data_dir):
    root = Path(data_dir).resolve()
    packet = load_packet(root)
    source = root / 'Data_consensus_suggestions' / 'v1' / f'{LIVE}.json'
    target = root / 'Data_label_review' / 'blind-test-v1' / f'{LIVE}.html'
    if source.resolve() != source or target.resolve() != target:
        raise ValueError('Redirected blind workspace or source')
    # Opaque source binding only: no suggestions or legacy decisions are decoded.
    binding = dict(model=quick_review.MODEL, suggestion_sha256=review.digest(source.read_bytes()))
    review.validate_decisions(packet, dict({k: packet[k] for k in KEYS},
                                         reviewer='schema-check', annotation_version='schema-check', decisions=[]))
    import re
    literals = {'__PACKET__': quick_review.safe_json(packet), '__BRAIN__': quick_review.safe_json(binding), '__LIVE__': LIVE}
    page = re.sub(r'__PACKET__|__BRAIN__|__LIVE__', lambda m: literals[m.group()], template()).encode('utf-8')
    if target.exists():
        if target.read_bytes() != page:
            raise ValueError('Existing blind page differs; refusing overwrite')
    else:
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open('xb') as stream:
            stream.write(page)
    return dict(live_id=LIVE, usable_segments=len(packet['rows']), human_decisions_prefilled=0,
                training_eligible=False, output=str(target))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    print(json.dumps(generate(args.data_dir)))


if __name__ == '__main__':
    main()
