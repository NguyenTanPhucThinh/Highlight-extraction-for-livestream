"""Offline independent pilot for AI agreement; exports are NOT training inputs."""
from hashlib import sha256
import json
from pathlib import Path

from training.src.data.representative_round import select
from training.src.data.group_generalization import load, TRAIN, SNAPSHOT


def packet(root):
    groups = load(root)
    lookup = {}
    for live in TRAIN:
        for block in groups[live]:
            for i, row in enumerate(block):
                if row['label'] == -1:
                    lookup[live,row['segment_idx']] = dict(
                        text=row['text_raw'], before=block[i-1]['text_raw'] if i else '',
                        after=block[i+1]['text_raw'] if i+1 < len(block) else '')
    rows = [dict(**key, **lookup[key['live_id'],key['segment_idx']]) for key in select(root)['queue']]
    if len(rows) != 50 or len({(r['live_id'],r['segment_idx']) for r in rows}) != 50:
        raise ValueError('Invalid sample')
    return dict(rows=rows, snapshot=SNAPSHOT,
                sample=sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest())


PAGE = '''<!doctype html><html lang="vi"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Duyệt mù 50 đoạn</title><style>body{max-width:780px;margin:4vh auto;padding:15px;font:18px/1.55 system-ui;color:#192737}p{color:#546375}article{background:#edf6ff;padding:18px}button{padding:10px;margin:4px;font-size:16px}button.on{background:#163d65;color:white}</style>
<h2>Duyệt mù 50 đoạn</h2>Chỉ đánh giá đoạn nền xanh theo tiêu chí highlight bán hàng. Hai đoạn màu xám là ngữ cảnh. Mỗi người dùng một trình duyệt riêng.
<h3 id="status"></h3><p id="before"></p><article id="text"></article><p id="after"></p>
<button data-v="positive">1 Highlight</button><button data-v="negative">2 Không</button><button data-v="uncertain">3 Chưa chắc</button><br>
<button id="prev">Trước</button><button id="next">Sau</button><button id="save">Xuất JSON</button><p id="note"></p>
<script>
const P=__PACKET__, key='pilot-blind:'+P.sample, $=id=>document.getElementById(id), buttons=document.querySelectorAll('[data-v]');
let pos=0,answers={};
try{answers=JSON.parse(localStorage.getItem(key)||'{}')}catch{answers={}}
function show(){const r=P.rows[pos];$('status').textContent=`${pos+1}/50 · ${r.live_id} · Đã duyệt ${Object.keys(answers).length}/50`;
for(const k of ['before','text','after'])$(k).textContent=r[k]||'—';
buttons.forEach(b=>b.classList.toggle('on',answers[pos]===b.dataset.v));$('prev').disabled=!pos;$('next').disabled=pos===49;}
buttons.forEach(b=>b.onclick=()=>{answers[pos]=b.dataset.v;
try{localStorage.setItem(key,JSON.stringify(answers))}catch{$('note').textContent='Không lưu tự động được. Hãy xuất JSON trước khi đóng.'}
if(pos<49)pos++;else if(Object.keys(answers).length===50)$('note').textContent='Đã xong. Hãy xuất JSON.';show()});
$('prev').onclick=()=>{pos--;show()};$('next').onclick=()=>{pos++;show()};
document.onkeydown=e=>{if(!e.repeat&&['1','2','3'].includes(e.key))buttons[Number(e.key)-1].click()};
$('save').onclick=()=>{const doc={sample:P.sample,snapshot:P.snapshot,review_mode:'blind',training_eligible:false,
decisions:P.rows.flatMap((r,i)=>answers[i]?[{live_id:r.live_id,segment_idx:r.segment_idx,decision:answers[i]}]:[])};
const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([JSON.stringify(doc)],{type:'application/json'}));a.download='pilot-blind-'+Date.now()+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000)};show();
</script></html>'''


def render(data):
    return PAGE.replace('__PACKET__',json.dumps(data).replace('<',r'\u003c'))


if __name__ == '__main__':
    root = Path('data')
    page = render(packet(root))
    with (root/'Data_reports/pilot-blind-v1.html').open('x',encoding='utf8') as out:
        out.write(page)
