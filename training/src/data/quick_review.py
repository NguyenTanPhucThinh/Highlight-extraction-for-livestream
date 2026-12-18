"""Offline Vietnamese human review of consensus suggestions, never automatic labels.

python -m training.src.data.quick_review --data-dir data
Suggestions belong in Data_consensus_suggestions/v1, not the human workspace.
"""
from __future__ import annotations

import argparse
import html
import json
from pathlib import Path
import re

from training.src.data import review
from training.src.data.prepare import strict_json

MODEL = "Brain+Worker+Tester"


def validate_suggestions(packet: dict, document: dict) -> None:
    """Require exactly one AI hint per usable original index, bound to the release."""
    if not isinstance(document, dict) or set(document) != {
        "live_id", "model", "manifest_sha256", "training_eligible", "suggestions"
    }:
        raise ValueError("Invalid suggestion document fields")
    if (document["live_id"] != packet["live_id"] or document["model"] != MODEL
            or document["manifest_sha256"] != packet["manifest_sha256"]):
        raise ValueError("Stale or mismatched consensus suggestions")
    if document["training_eligible"] is not False:
        raise ValueError("Consensus is not training eligible")
    if not isinstance(document["suggestions"], list):
        raise ValueError("Suggestions must be an array")
    rows = {r["segment_idx"]: r for r in packet["rows"]}
    seen = set()
    for suggestion in document["suggestions"]:
        if not isinstance(suggestion, dict) or set(suggestion) != {
            "segment_idx", "decision", "reason", "annotation_source", "votes", "priority"
        }:
            raise ValueError("Invalid suggestion fields")
        idx = suggestion["segment_idx"]
        if type(idx) is not int or idx not in rows or idx in seen:
            raise ValueError("Duplicate, quarantined or unknown suggestion index")
        seen.add(idx)
        if suggestion["decision"] not in ("positive", "negative", "uncertain"):
            raise ValueError("Invalid suggested decision")
        if not isinstance(suggestion["reason"], str) or not suggestion["reason"].strip():
            raise ValueError("Brain reason required")
        votes = suggestion["votes"]
        if (not isinstance(votes, dict) or set(votes) != {"Brain", "Worker", "Tester"}
                or any(v not in ("positive", "negative", "uncertain") for v in votes.values())):
            raise ValueError("Invalid consensus votes")
        choices = list(votes.values())
        majority = next((value for value in choices if choices.count(value) >= 2), 'uncertain')
        if suggestion['decision'] != majority:
            raise ValueError('Suggested decision differs from majority')
        priority = (len(set(choices)) > 1 or majority == 'uncertain'
                    or (rows[idx]['legacy_positive'] and majority != 'positive'))
        if type(suggestion["priority"]) is not bool or suggestion["priority"] != priority:
            raise ValueError("Invalid consensus priority")
        if suggestion["annotation_source"] != "ai_suggested":
            raise ValueError("Suggestions must remain ai_suggested")
        if suggestion["decision"] == "positive" and not any(
            interval["type"] == "product" for interval in rows[idx]["intervals"]
        ):
            raise ValueError("Positive suggestion outside product interval")
    if seen != set(rows):
        raise ValueError("Suggestion indices must exactly match usable release indices")


PAGE = r'''<!doctype html><html lang="vi"><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'none'; img-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'">
<title>Duyệt nhanh Brain + Worker + Tester - __LIVE__</title>
<style>
body{font:18px system-ui;max-width:1050px;margin:24px auto;padding:16px;background:#fafafa;color:#222}
button,input,select{font:inherit;padding:7px;margin:4px}pre{white-space:pre-wrap;overflow-wrap:anywhere}
#text{display:block;background:#fff2b4;border:2px solid #765;padding:22px;font-size:23px;white-space:pre-wrap}
#before,#after{color:#555}#status{color:#a20}#ai{background:#e7efff;padding:12px}textarea{width:96%;min-height:55px}
</style><h1>Duyệt nhanh Brain + Worker + Tester: __LIVE__</h1>
<p>Chỉ văn bản, ngoại tuyến. AI và nhãn cũ chỉ là gợi ý, không phải quyết định của người.
Không có âm thanh để xác minh. Không tự chứng nhận dữ liệu huấn luyện.</p>
<label>Bí danh người duyệt <input id="reviewer" autocomplete="off"></label>
<label>Phiên bản gán nhãn <input id="version" autocomplete="off"></label>
<p><button id="export">Xuất JSON dự phòng</button><label>Nhập review_progress JSON <input id="import" type="file" accept=".json"></label></p>
<p>Lưu cục bộ có thể bị trình duyệt chặn hoặc xóa. Hãy xuất JSON thường xuyên.
Nhập chỉ gộp quyết định không xung đột. Không ghi đè công việc của người khác.</p>
<label>Bộ lọc <select id="filter"><option value="all">Tất cả</option><option value="pending">Chưa duyệt</option><option value="uncertain">AI hoặc người chưa chắc</option><option value="priority">Ưu tiên: bất đồng / chưa chắc / khác nhãn cũ</option></select></label>
<label><input id="blind" type="checkbox" checked> Duyệt mù (ẩn AI)</label>
<button id="reveal">Bật / tắt gợi ý AI</button>
<p id="status" role="status"></p><p id="meta"></p>
<pre id="before"></pre><mark id="text"></mark><pre id="after"></pre>
<pre id="ai" hidden></pre><p id="human"></p>
<details><summary>Nguồn và khoảng sản phẩm</summary><pre id="provenance"></pre></details>
<label>Ghi chú bổ sung (bằng chứng trích tự động từ đoạn hiện tại)</label><textarea id="notes"></textarea>
<p><button id="accept">Chấp nhận AI [Space]</button><button id="positive">1: Highlight</button><button id="negative">2: Không phải highlight</button><button id="uncertain">3: Chưa chắc</button></p>
<p><button id="prev">Trước [K]</button><button id="next">Sau [J]</button><button id="undo">Hoàn tác [U]</button></p>
<p>Mỗi phím chỉ lưu đoạn đang hiển thị rồi chuyển tiếp. Space chỉ dùng khi tắt chế độ mù.
Không có duyệt hàng loạt. Hoàn tác chỉ áp dụng thao tác trong phiên này.</p>
<script>
'use strict';
const P=__PACKET__, B=__BRAIN__, $=id=>document.getElementById(id);
const keys=['review_version','release_version','live_id','manifest_sha256','source_hashes','input_hashes'];
const base=Object.fromEntries(keys.map(k=>[k,P[k]]));
const hints=new Map(B.suggestions.map(s=>[s.segment_idx,s]));
let D={...base,reviewer:'',annotation_version:'',decisions:[]}, pos=0, revealed=false, history=[];
const storageKey='offline-quick-review:consensus-v1:'+P.manifest_sha256+':'+P.live_id;
function message(s){$('status').textContent=s;}
function same(a,b){
 if(a===b)return true;
 if(!a||!b||typeof a!=='object'||typeof b!=='object'||Array.isArray(a)!==Array.isArray(b))return false;
 const ak=Object.keys(a).sort(),bk=Object.keys(b).sort();
 return JSON.stringify(ak)===JSON.stringify(bk)&&ak.every(k=>same(a[k],b[k]));
}
function strictParse(text){
 const value=JSON.parse(text), tokens=text.match(/"(?:\\.|[^"\\])*"|[{}\[\]:,]|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null/g)||[], stack=[];
 for(let i=0;i<tokens.length;i++){
  const t=tokens[i];
  if(t==='{')stack.push(new Set());else if(t==='[')stack.push(null);
  else if(t==='}'||t===']')stack.pop();
  else if(t.startsWith('"')&&tokens[i+1]===':'){
   const k=JSON.parse(t), ks=stack[stack.length-1];
   if(!ks||ks.has(k))throw Error('Khóa JSON trùng: '+k);ks.add(k);
  }
 }
 return value;
}
function validate(d){
 if(!d||!same(Object.keys(d).sort(),[...keys,'reviewer','annotation_version','decisions'].sort()))throw Error('Sai trường dữ liệu');
 for(const k of keys)if(!same(d[k],P[k]))throw Error('Nguồn hoặc phiên bản đã thay đổi: '+k);
 if(typeof d.reviewer!=='string'||!d.reviewer.trim()||typeof d.annotation_version!=='string'||!d.annotation_version.trim())throw Error('Cần bí danh người duyệt và phiên bản');
 if(!Array.isArray(d.decisions))throw Error('Quyết định phải là danh sách');
 const seen=new Set();
 for(const x of d.decisions){
  if(!x||!same(Object.keys(x).sort(),['segment_idx','decision','notes','evidence','hard_negative'].sort()))throw Error('Sai trường quyết định');
  const row=P.rows.find(r=>r.segment_idx===x.segment_idx);
  if(!Number.isInteger(x.segment_idx)||!row||seen.has(x.segment_idx))throw Error('Chỉ số trùng hoặc ngoài tập');
  seen.add(x.segment_idx);
  if(!['positive','negative','uncertain'].includes(x.decision)||typeof x.notes!=='string'||typeof x.evidence!=='string'||!x.evidence.trim()||typeof x.hard_negative!=='boolean')throw Error('Cần quyết định và bằng chứng');
  if(x.hard_negative&&x.decision!=='negative')throw Error('Hard negative mâu thuẫn');
  if(x.decision==='positive'&&!row.intervals.some(s=>s.type==='product'))throw Error('Positive ngoài khoảng sản phẩm');
 }
}
function persist(){try{localStorage.setItem(storageKey,JSON.stringify(D));message('Đã lưu cục bộ. Hãy xuất JSON dự phòng.');}catch(e){message('Không lưu cục bộ được. XUẤT JSON NGAY.');}}
function eligible(r){
 const h=hints.get(r.segment_idx),d=D.decisions.find(x=>x.segment_idx===r.segment_idx);
 switch($('filter').value){
  case 'pending':return !d;
  case 'uncertain':return $('blind').checked?d?.decision==='uncertain':h.decision==='uncertain'||d?.decision==='uncertain';
  case 'priority':return $('blind').checked?true:h.priority;
  default:return true;
 }
}
function render(){
 const r=P.rows[pos];
 $('reviewer').value=D.reviewer;$('version').value=D.annotation_version;
 $('reviewer').disabled=$('version').disabled=D.decisions.length>0;
 $('undo').disabled=!history.length;
 const blind=$('blind').checked;
 for(const option of $('filter').options||[])if(['priority','uncertain'].includes(option.value))option.disabled=blind;
 if(blind&&['priority','uncertain'].includes($('filter').value))$('filter').value='all';
 if(!r){$('text').textContent='Không có đoạn phù hợp bộ lọc.';for(const id of ['before','after','meta','human','ai','provenance'])$(id).textContent='';$('ai').hidden=true;return;}
 const d=D.decisions.find(x=>x.segment_idx===r.segment_idx), h=hints.get(r.segment_idx);
 $('meta').textContent=`${pos+1}/${P.rows.length}; chỉ số gốc ${r.segment_idx}; ${r.start} - ${r.end}s; đã duyệt ${D.decisions.length}; cách ly ${P.quarantined_segment_indices.length}`;
 $('text').textContent=r.text;
 for(const [id,i] of [['before',pos-1],['after',pos+1]]){const n=P.rows[i];$(id).textContent=n&&n.context_run_id===r.context_run_id?`${n.segment_idx}: ${n.text}`:'[Ranh giới ngữ cảnh]';}
 const visible=!blind;
 $('ai').hidden=!visible;
 $('ai').textContent=visible?`AI (${B.model}): ${h.decision}\nPhiếu: ${JSON.stringify(h.votes)}\nLý do: ${h.reason}\nPositive cũ: ${r.legacy_positive}`:'';
 $('accept').disabled=!visible;
 $('human').textContent=d?`Người duyệt: ${d.decision}`:'Chưa có quyết định của người.';
 $('provenance').textContent=JSON.stringify(blind?base:{...base,intervals:r.intervals,products:P.products},null,2);
 $('notes').value='';
}
function move(delta){
 if($('notes').value.trim()&&!confirm('Bỏ ghi chú chưa lưu?'))return;
 const start=pos<0?(delta>0?-1:P.rows.length):pos;
 for(let i=start+delta;i>=0&&i<P.rows.length;i+=delta)if(eligible(P.rows[i])){pos=i;revealed=false;render();return;}
 message('Đã hết đoạn theo hướng này. Đổi bộ lọc để xem thêm.');
}
function decide(label,acceptAI=false){
 const r=P.rows[pos];if(!r)return;
 if(acceptAI&&$('blind').checked){message('Hãy hiện và đọc AI trước khi chấp nhận bằng Space.');return;}
 const h=hints.get(r.segment_idx),next=JSON.parse(JSON.stringify(D));
 next.reviewer=$('reviewer').value.trim();next.annotation_version=$('version').value.trim();
 const old=D.decisions.find(d=>d.segment_idx===r.segment_idx);
 if(old&&!confirm('Thay quyết định đã duyệt ở đoạn này?'))return;
 const provenance={annotation_source:'human_reviewed',action:acceptAI?'explicit_accept_ai':'human_override',model:B.model,
  suggestion_sha256:B.suggestion_sha256,manifest_sha256:P.manifest_sha256,
  review_mode:$('blind').checked?'blind':'ai_assisted',
  reviewer:next.reviewer,annotation_version:next.annotation_version,evidence_quote:r.text};
 if(!$('blind').checked)Object.assign(provenance,{ai_decision:h.decision,ai_reason:h.reason,votes:h.votes});
 const x={segment_idx:r.segment_idx,decision:label,evidence:r.text,hard_negative:false,
  notes:JSON.stringify(provenance)+'\n'+$('notes').value};
 next.decisions=next.decisions.filter(d=>d.segment_idx!==r.segment_idx);next.decisions.push(x);
 try{validate(next);}catch(e){message(e.message);return;}
 history.push({document:JSON.parse(JSON.stringify(D)),pos});D=next;persist();$('notes').value='';
 // Never wrap around or accept a row merely because a filter changed.
 const candidates=P.rows.map((r,i)=>({r,i})).filter(x=>x.i>pos&&eligible(x.r));
 if(candidates.length)pos=candidates[0].i;
 revealed=false;render();
}
function accept(){const r=P.rows[pos];if(r)decide(hints.get(r.segment_idx).decision,true);}
$('accept').onclick=accept;
for(const label of ['positive','negative','uncertain'])$(label).onclick=()=>decide(label);
$('prev').onclick=()=>move(-1);$('next').onclick=()=>move(1);
$('undo').onclick=()=>{if(!history.length)return;const old=history.pop();D=old.document;pos=old.pos;revealed=false;persist();render();};
for(const id of ['reviewer','version'])$(id).oninput=()=>{if(!D.decisions.length){D.reviewer=$('reviewer').value;D.annotation_version=$('version').value;}};
$('reveal').onclick=()=>{$('blind').checked=!$('blind').checked;$('blind').onchange();};$('blind').onchange=()=>{revealed=false;$('filter').value='all';pos=Math.max(0,pos);render();};
$('filter').onchange=()=>{if($('notes').value.trim()&&!confirm('Bỏ ghi chú chưa lưu?'))return;pos=P.rows.findIndex(eligible);revealed=false;render();};
$('export').onclick=()=>{
 try{validate(D);}catch(e){message(e.message);return;}
 const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([JSON.stringify(D,null,2)],{type:'application/json'}));
 a.download=P.live_id+'-'+Date.now()+'-review_progress.json';a.click();URL.revokeObjectURL(a.href);
};
$('import').onchange=async e=>{
 try{
  if($('notes').value.trim())throw Error('Lưu ghi chú trước khi nhập');
  if(!e.target.files.length)return;
  const next=strictParse(await e.target.files[0].text());validate(next);
  if(D.decisions.length&&(D.reviewer!==next.reviewer||D.annotation_version!==next.annotation_version))throw Error('Xung đột người duyệt / phiên bản');
  const merged=JSON.parse(JSON.stringify(next));
  for(const old of D.decisions){const x=merged.decisions.find(d=>d.segment_idx===old.segment_idx);if(x&&!same(x,old))throw Error('Quyết định xung đột; hãy xuất cả hai để đối chiếu');if(!x)merged.decisions.push(old);}
  validate(merged);history.push({document:JSON.parse(JSON.stringify(D)),pos});D=merged;persist();render();
 }catch(err){message('Từ chối nhập: '+err.message);}finally{e.target.value='';}
};
document.addEventListener('keydown',e=>{
 if(e.repeat && (e.key===' '||e.key==='Enter') && e.target.tagName==='BUTTON'){e.preventDefault();return;}
 if(['INPUT','TEXTAREA','SELECT','BUTTON'].includes(e.target.tagName)||e.ctrlKey||e.metaKey||e.altKey||e.repeat)return;
 if(e.key===' '){e.preventDefault();accept();}
 if(['1','2','3'].includes(e.key)){e.preventDefault();decide(['positive','negative','uncertain'][Number(e.key)-1]);}
 if(e.key==='j')move(1);if(e.key==='k')move(-1);if(e.key==='u')$('undo').click();
});
window.addEventListener('beforeunload',e=>{if($('notes').value.trim()){e.preventDefault();e.returnValue='';}});
try{const cached=localStorage.getItem(storageKey);if(cached){const d=strictParse(cached);validate(d);D=d;}}catch(e){message('Không khôi phục được: '+e.message+'. Hãy nhập bản dự phòng.');}
render();
</script></html>'''


def safe_json(value: dict) -> str:
    """Prevent transcript or AI text from escaping the inline data literal."""
    return json.dumps(value, ensure_ascii=True).replace("<", "\\u003c").replace(
        ">", "\\u003e").replace("&", "\\u0026")


def generate(data_dir: Path) -> dict:
    """Validate all inputs before publishing; never replace any existing human file."""
    packets = review.load_release(data_dir)
    root = data_dir.resolve()
    suggestions_root = root / "Data_consensus_suggestions" / "v1"
    output = root / "Data_label_review" / "consensus-v1"
    if output.resolve() != output or suggestions_root.resolve() != suggestions_root:
        raise ValueError("Redirected suggestion or review destination")
    contents = {}
    for live, packet in packets.items():
        if not re.fullmatch(r"live_[0-9]+", live):
            raise ValueError("Unsafe live identifier")
        source = suggestions_root / f"{live}.json"
        if source.resolve() != source:
            raise ValueError("Redirected consensus suggestions")
        raw = source.read_bytes()
        document = strict_json(raw.decode("utf-8-sig"))
        validate_suggestions(packet, document)
        # Explicitly verify that an empty human export is valid, not seeded from AI.
        empty = {k: packet[k] for k in (
            "review_version", "release_version", "live_id", "manifest_sha256", "source_hashes", "input_hashes")}
        review.validate_decisions(packet, dict(empty, reviewer="schema-check", annotation_version="schema-check", decisions=[]))
        brain = dict(document, suggestion_sha256=review.digest(raw))
        # Substitute data last so literal placeholder strings inside source text survive.
        page = PAGE.replace("__LIVE__", html.escape(live))
        literals = {"__BRAIN__": safe_json(brain), "__PACKET__": safe_json(packet)}
        page = re.sub(r"__BRAIN__|__PACKET__", lambda match: literals[match.group()], page)
        contents[f"{live}.html"] = page.encode("utf-8")
    for name, content in contents.items():
        target = output / name
        if target.is_symlink() or (target.exists() and (target.resolve() != target or target.read_bytes() != content)):
            raise ValueError(f"Existing review differs; refusing overwrite: {target}")
    output.mkdir(parents=True, exist_ok=True)
    for name, content in contents.items():
        target = output / name
        if not target.exists():
            with target.open("xb") as stream:
                stream.write(content)
    return {"output": str(output), "lives": len(packets),
            "usable_segments": sum(len(p["rows"]) for p in packets.values()),
            "human_decisions_prefilled": 0, "training_eligible": False}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--import-json", type=Path, help="Validate review_progress without modifying any data")
    args = parser.parse_args(argv)
    try:
        if args.import_json:
            document = strict_json(args.import_json.read_text(encoding="utf-8-sig"))
            packets = review.load_release(args.data_dir)
            result = review.validate_decisions(packets[document["live_id"]], document)
        else:
            result = generate(args.data_dir)
        print(json.dumps(result, ensure_ascii=True, sort_keys=True))
        return 0
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"Quick review failed safely: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
