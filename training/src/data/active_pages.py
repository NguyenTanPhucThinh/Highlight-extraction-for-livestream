"""Render a fixed training-only review round from the selector output (no scores shown)."""
import argparse
from pathlib import Path
import json
import re

from training.src.data import quick_review, review, review_progress


ROUND_SCRIPT = '''
const roundIndices = new Set(__INDICES__);
const roundPending = row => roundIndices.has(row.segment_idx) && !D.decisions.some(x=>x.segment_idx===row.segment_idx);
const originalRender = render;
render = function(){
  originalRender();
  const pending = P.rows.filter(roundPending);
  $('roundStatus').textContent = `Còn ${pending.length}/${roundIndices.size} đoạn trong vòng này.`;
  if(!pending.length) $('roundStatus').textContent += ' Đã xong. Hãy xuất JSON.';
};
const originalEligible=eligible;
eligible = row => roundPending(row) && originalEligible(row);
function firstPending(){pos=P.rows.findIndex(eligible);render();}
$('filter').value='all';
$('filter').parentElement.hidden=true;
$('blind').onchange=()=>{revealed=false;render();};
const originalDecide=decide;
decide = (label, acceptAI=false) => {
  if(!P.rows[pos] || !roundPending(P.rows[pos]))return;
  originalDecide(label,acceptAI);
  if(P.rows[pos]&&!roundPending(P.rows[pos]))firstPending();
};
const originalImport=$('import').onchange;
$('import').onchange=async e=>{await originalImport(e);firstPending();};
firstPending();
'''


def generate(data_dir, plan, name):
    if not re.fullmatch(r'round-[0-9]+', name):
        raise ValueError('Use round-N')
    root = data_dir.resolve()
    packets = review.load_release(root)
    progress = review_progress.collect_progress(root)
    reserved = {plan['test_live'], plan['validation_live']}
    train = set(packets) - reserved
    if len(reserved) != 2 or not reserved <= packets.keys() or set(plan['train_lives']) != train:
        raise ValueError('Invalid group split')
    if plan['training_eligible'] is not False or not plan['queue']:
        raise ValueError('Not a review queue')
    reviewed = set()
    for info in progress['exports']:
        raw = (root / 'Data_label_review' / info['path']).read_bytes()
        if review.digest(raw) != info['sha256']:
            raise ValueError('Review changed during round generation')
        doc = review.strict_json(raw.decode('utf-8-sig'))
        reviewed.update((doc['live_id'], r['segment_idx']) for r in doc['decisions'])
    groups = {}
    for item in plan['queue']:
        live, idx = item['live_id'], item['segment_idx']
        if live not in train or type(idx) is not int or (live, idx) in reviewed:
            raise ValueError('Reserved live, invalid or reviewed index')
        if idx not in {r['segment_idx'] for r in packets[live]['rows']} or idx in groups.setdefault(live, []):
            raise ValueError('Duplicate or unavailable index')
        groups[live].append(idx)
    if plan.get('blockers') or not plan.get('positive_count') or not plan.get('negative_count'):
        raise ValueError('Both confirmed classes required')
    from training.src.data.active_review import select_queue
    options = {}
    if 'mixed_seed' in plan:
        if type(plan['mixed_seed']) is not int:
            raise ValueError('Invalid mixed seed')
        options['mixed_seed'] = plan['mixed_seed']
    if select_queue(root, plan['test_live'], plan['validation_live'], len(plan['queue']), **options) != plan:
        raise ValueError('Selection changed or plan invalid; regenerate the queue')
    quick_review.generate(root)
    pages = root / 'Data_label_review'
    dest = pages / name
    if dest.resolve() != dest:
        raise ValueError('Redirected round')
    files = {}
    for live, indices in sorted(groups.items()):
        html = (pages / 'consensus-v1' / f'{live}.html').read_text(encoding='utf-8')
        html = html.replace('offline-quick-review:consensus-v1:', f'offline-quick-review:{name}:', 1)
        html = html.replace('<h1>', '<h2 id="roundStatus"></h2><h1>', 1)
        script = ROUND_SCRIPT.replace('__INDICES__', json.dumps(sorted(indices)))
        html = html.replace('</script></html>', script + '</script></html>')
        if script not in html:
            raise ValueError('Unexpected review page template')
        files[f'{live}.html'] = html.encode('utf-8')
    links = ''.join(f'<li><a href="{live}.html">{live}</a>: {len(groups[live])} đoạn</li>' for live in sorted(groups))
    files['index.html'] = (f'<!doctype html><meta charset="utf-8"><title>{name}</title>'
                           f'<h1>Chọn mẫu để duyệt: {len(plan["queue"])} đoạn</h1><ul>{links}</ul>'
                           'Dùng cùng bí danh và phiên bản như lần trước. Xuất JSON sau mỗi live. '
                           'Chỉ các đoạn được chọn mới xuất hiện để duyệt; câu bên cạnh chỉ là ngữ cảnh.').encode()
    if dest.exists() and {f.name: f.read_bytes() for f in dest.iterdir()} != files:
        raise ValueError('Existing round differs; use a new round number')
    if not dest.exists():
        dest.mkdir()
        for filename, content in files.items():
            with (dest / filename).open('xb') as f:
                f.write(content)
    return {live: sorted(v) for live, v in groups.items()}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('plan', type=Path)
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    parser.add_argument('--name', required=True)
    args = parser.parse_args()
    print(generate(args.data_dir, review.strict_json(args.plan.read_text(encoding='utf-8-sig')), args.name))
