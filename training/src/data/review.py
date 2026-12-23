"""Offline human review of accepted Data_text_release/v1 only.

Generate: python -m training.src.data.review --data-dir data
Validate/progress: python -m training.src.data.review --data-dir data --import-json export.json
Exports are review evidence, never training inputs or automatic certification.
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
from pathlib import Path

from training.src.data.prepare import strict_json

REVIEW_VERSION = "human-review-v1"


def digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def load_release(data_dir: Path) -> dict[str, dict]:
    """Verify immutable release hashes before constructing review packets."""
    root = data_dir.resolve() / "Data_text_release" / "v1"
    raw = (root / "dataset_manifest.json").read_bytes()
    manifest = strict_json(raw.decode("utf-8"))
    if (manifest.get("release_version") != "v1"
            or manifest.get("text_only_review_ready") is not True
            or manifest.get("source_parity_verified") is not True
            or manifest.get("training_eligible") is not False):
        raise ValueError("Not an accepted review-only text release")
    artifacts = {}
    for entry in manifest["artifacts"]:
        name = entry["path"]
        path = root / name
        if name in artifacts or path.resolve() != path or not path.is_relative_to(root) or ".." in Path(name).parts:
            raise ValueError("Duplicate or redirected release artifact")
        content = path.read_bytes()
        if digest(content) != entry["sha256"]:
            raise ValueError(f"Stale release artifact: {name}")
        artifacts[name] = content
    packets = {}
    for live in manifest["lives"]:
        live_id = live["live_id"]
        if live_id in packets:
            raise ValueError("Duplicate live")
        annotation = strict_json(artifacts[f"annotations/{live_id}.json"].decode("utf-8"))
        rows = [strict_json(s) for s in artifacts[f"transcripts/{live_id}.jsonl"].decode("utf-8").splitlines()]
        seeds = {r["segment_idx"]: r for r in (
            strict_json(s) for s in artifacts[f"reviews/{live_id}.jsonl"].decode("utf-8").splitlines())}
        excluded = annotation["quarantined_segment_indices"]
        seen = set()
        for row in rows:
            idx = row["segment_idx"]
            if idx in seen or idx in excluded or row["live_id"] != live_id:
                raise ValueError("Invalid usable segment inventory")
            seen.add(idx)
            row["legacy_positive"] = seeds[idx]["label"] == 1
            row["intervals"] = [s for s in annotation["segments"] if s["start_idx"] <= idx <= s["end_idx"]]
        packets[live_id] = {
            "review_version": REVIEW_VERSION, "release_version": "v1", "live_id": live_id,
            "manifest_sha256": digest(raw), "source_hashes": annotation["source_hashes"],
            "input_hashes": {name: digest(artifacts[name]) for name in (
                f"annotations/{live_id}.json", f"transcripts/{live_id}.jsonl", f"reviews/{live_id}.jsonl")},
            "rows": rows, "products": annotation["products"], "intervals": annotation["segments"],
            "quarantined_segment_indices": excluded,
        }
    return packets


def validate_decisions(packet: dict, document: dict) -> dict:
    """Fail closed on stale, ambiguous, conflicting, or out-of-product decisions."""
    expected = {"review_version", "release_version", "live_id", "manifest_sha256", "source_hashes", "input_hashes"}
    if set(document) != expected | {"reviewer", "annotation_version", "decisions"}:
        raise ValueError("Unexpected or missing export fields")
    if any(document[key] != packet[key] for key in expected):
        raise ValueError("Stale release, source, live, or review version")
    for key in ("reviewer", "annotation_version"):
        if not isinstance(document[key], str) or not document[key].strip():
            raise ValueError("Explicit human reviewer and annotation version required")
    rows = {r["segment_idx"]: r for r in packet["rows"]}
    seen = set()
    counts = dict(positive=0, negative=0, uncertain=0, hard_negative=0)
    if not isinstance(document["decisions"], list):
        raise ValueError("Decisions must be an array")
    for d in document["decisions"]:
        if not isinstance(d, dict) or set(d) != {"segment_idx", "decision", "notes", "evidence", "hard_negative"}:
            raise ValueError("Invalid decision fields")
        idx = d["segment_idx"]
        if type(idx) is not int or idx not in rows or idx in seen:
            raise ValueError("Duplicate, quarantined, or unknown original index")
        seen.add(idx)
        label = d["decision"]
        if label not in ("positive", "negative", "uncertain"):
            raise ValueError("Invalid human decision")
        if not isinstance(d["notes"], str) or not isinstance(d["evidence"], str) or not d["evidence"].strip():
            raise ValueError("Text evidence required for every decision")
        if type(d["hard_negative"]) is not bool or (d["hard_negative"] and label != "negative"):
            raise ValueError("Conflicting hard negative")
        if label == "positive" and not any(s["type"] == "product" for s in rows[idx]["intervals"]):
            raise ValueError("Positive outside product interval")
        counts[label] += 1
        counts["hard_negative"] += int(d["hard_negative"])
    return {"live_id": packet["live_id"], "reviewed": len(seen), "total": len(rows),
            "remaining": len(rows) - len(seen), "counts": counts,
            "quarantined_excluded": len(packet["quarantined_segment_indices"]),
            "review_complete": len(seen) == len(rows),
            "resolved_review_complete": len(seen) == len(rows) and not counts["uncertain"],
            "training_eligible": False, "event_scoring_eligible": False}


PAGE = r'''<!doctype html><html lang="en"><meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'none'; img-src 'none'">
<title>Offline human review</title><style>
body{font:17px system-ui;max-width:1050px;margin:24px auto;padding:12px;background:#fafafa;color:#202020}
textarea{width:96%;min-height:65px}button,input,select{font:inherit;margin:5px;padding:6px}pre{white-space:pre-wrap}
#text{border:2px solid #555;padding:18px;font-size:21px}#status{color:#234} .warn{color:#a20}
</style><h1>Text-only human review: __LIVE__</h1>
<p>No audio or ASR candidates. Legacy positives are hints, not human decisions.
Original indices are zero-based, interval ends inclusive. Context never crosses a run boundary.
Quarantined rows cannot be reviewed here. Nothing here certifies training eligibility.</p>
<label>Human reviewer <input id="reviewer" autocomplete="off"></label>
<label>Annotation version <input id="version" autocomplete="off"></label>
<p><button id="export">Export JSON backup</button><label>Resume JSON <input id="import" type="file" accept=".json"></label></p>
<p class="warn">Export frequently. Browser autosave may be unavailable for local files or cleared.
Imports merge only non-conflicting decisions; a conflict never overwrites your work.
To revise identity/version after decisions, export first and start a separate review copy.</p>
<p id="status"></p><p id="meta"></p><pre id="before"></pre><div id="text"></div><pre id="after"></pre>
<details><summary>Source hashes and interval boundaries</summary><pre id="provenance"></pre></details>
<label>Decision <select id="decision"><option value="">Not reviewed</option><option>positive</option><option>negative</option><option>uncertain</option></select></label>
<label><input type="checkbox" id="hard">Hard negative</label>
<p>Evidence / rationale (required; quote relevant text or explain uncertainty)</p><textarea id="evidence"></textarea>
<p>Notes</p><textarea id="notes"></textarea>
<p><button id="prev">Previous [K]</button><button id="save">Save decision [Ctrl+Enter]</button><button id="next">Next [J]</button></p>
<p>When not typing: 1 positive, 2 negative, 3 uncertain. Save explicitly before moving.</p>
<script>
'use strict';
const P=__PACKET__, $=id=>document.getElementById(id);
const keys=['review_version','release_version','live_id','manifest_sha256','source_hashes','input_hashes'];
const base=Object.fromEntries(keys.map(k=>[k,P[k]]));
let D={...base,reviewer:'',annotation_version:'',decisions:[]}, pos=0, dirty=false;
const storageKey='offline-review:'+P.manifest_sha256+':'+P.live_id;
function message(s){$('status').textContent=s;}
function same(a,b){return JSON.stringify(a)===JSON.stringify(b);}
function strictParse(text){
 const value=JSON.parse(text), tokens=text.match(/"(?:\\.|[^"\\])*"|[{}\[\]:,]|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null/g)||[], stack=[];
 for(let i=0;i<tokens.length;i++){
  const t=tokens[i];
  if(t==='{')stack.push(new Set());else if(t==='[')stack.push(null);
  else if(t==='}'||t===']')stack.pop();
  else if(t.startsWith('"')&&tokens[i+1]===':'){
   const k=JSON.parse(t), keys=stack[stack.length-1];
   if(!keys||keys.has(k))throw Error('Duplicate JSON key: '+k);keys.add(k);
  }
 }
 return value;
}
function validate(d){
 if(!same(Object.keys(d).sort(),[...keys,'reviewer','annotation_version','decisions'].sort()))throw Error('Invalid fields');
 for(const k of keys)if(!same(d[k],P[k]))throw Error('Stale input/version: '+k);
 if(typeof d.reviewer!=='string'||!d.reviewer.trim()||typeof d.annotation_version!=='string'||!d.annotation_version.trim())throw Error('Human identity and annotation version required');
 if(!Array.isArray(d.decisions))throw Error('Invalid decisions');
 const seen=new Set();
 for(const x of d.decisions){
  if(!same(Object.keys(x).sort(),['segment_idx','decision','notes','evidence','hard_negative'].sort()))throw Error('Invalid decision fields');
  const row=P.rows.find(r=>r.segment_idx===x.segment_idx);
  if(!row||seen.has(x.segment_idx))throw Error('Duplicate, unknown or quarantined index');
  seen.add(x.segment_idx);
  if(!['positive','negative','uncertain'].includes(x.decision)||typeof x.notes!=='string'||typeof x.evidence!=='string'||!x.evidence.trim()||typeof x.hard_negative!=='boolean')throw Error('Decision and evidence required');
  if(x.hard_negative&&x.decision!=='negative')throw Error('Conflicting hard negative');
  if(x.decision==='positive'&&!row.intervals.some(s=>s.type==='product'))throw Error('Positive outside product');
 }
}
function persist(){try{localStorage.setItem(storageKey,JSON.stringify(D));message('Autosaved locally. Export a JSON backup.');}catch(e){message('Autosave unavailable. EXPORT NOW to preserve work.');}}
function render(){
 const r=P.rows[pos], d=D.decisions.find(x=>x.segment_idx===r.segment_idx);
 $('reviewer').value=D.reviewer;$('version').value=D.annotation_version;
 $('reviewer').disabled=$('version').disabled=D.decisions.length>0;
 $('meta').textContent=`${pos+1}/${P.rows.length}; original index ${r.segment_idx}; ${r.start} - ${r.end}s; legacy positive: ${r.legacy_positive}; run ${r.context_run_id}; reviewed ${D.decisions.length}; excluded ${P.quarantined_segment_indices.length}`;
 $('text').textContent=r.text;
 for(const [id,i] of [['before',pos-1],['after',pos+1]]){const n=P.rows[i];$(id).textContent=n&&n.context_run_id===r.context_run_id?`${n.segment_idx}: ${n.text}`:'[context boundary]';}
 $('provenance').textContent=JSON.stringify({...base,products:P.products,intervals:r.intervals},null,2);
 $('decision').value=d?.decision||'';$('evidence').value=d?.evidence||'';$('notes').value=d?.notes||'';$('hard').checked=d?.hard_negative||false;dirty=false;
}
function save(){
 const next=JSON.parse(JSON.stringify(D));next.reviewer=$('reviewer').value.trim();next.annotation_version=$('version').value.trim();
 const x={segment_idx:P.rows[pos].segment_idx,decision:$('decision').value,evidence:$('evidence').value,notes:$('notes').value,hard_negative:$('hard').checked};
 next.decisions=next.decisions.filter(d=>d.segment_idx!==x.segment_idx);next.decisions.push(x);
 try{validate(next);D=next;persist();render();return true;}catch(e){message(e.message);return false;}
}
function move(delta){if(dirty&&!save())return;pos=Math.max(0,Math.min(P.rows.length-1,pos+delta));render();}
for(const id of ['decision','evidence','notes','hard','reviewer','version'])$(id).addEventListener('input',()=>dirty=true);
$('save').onclick=save;$('prev').onclick=()=>move(-1);$('next').onclick=()=>move(1);
$('export').onclick=()=>{
 if(dirty&&!save())return;
 D.reviewer=$('reviewer').value.trim();D.annotation_version=$('version').value.trim();
 try{validate(D);}catch(e){message(e.message);return;}
 const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([JSON.stringify(D,null,2)],{type:'application/json'}));
 a.download=P.live_id+'-'+Date.now()+'-review.json';a.click();URL.revokeObjectURL(a.href);
};
$('import').onchange=async e=>{
 try{
  if(dirty)throw Error('Save current edits before importing');
  const next=strictParse(await e.target.files[0].text());validate(next);
  if(D.decisions.length&&(D.reviewer!==next.reviewer||D.annotation_version!==next.annotation_version))throw Error('Identity/version conflict');
  const merged=JSON.parse(JSON.stringify(next));
  for(const old of D.decisions){const x=merged.decisions.find(d=>d.segment_idx===old.segment_idx);if(x&&!same(x,old))throw Error('Conflicting decision; export both versions for adjudication');if(!x)merged.decisions.push(old);}
  validate(merged);D=merged;persist();render();
 }catch(err){message('Import rejected: '+err.message);}
 e.target.value='';
};
document.addEventListener('keydown',e=>{
 if(e.ctrlKey&&e.key==='Enter'){e.preventDefault();save();return;}
 if(['INPUT','TEXTAREA','SELECT'].includes(e.target.tagName))return;
 if(e.key==='j')move(1);if(e.key==='k')move(-1);
 if(['1','2','3'].includes(e.key)){$('decision').value=['positive','negative','uncertain'][Number(e.key)-1];dirty=true;}
});
window.addEventListener('beforeunload',e=>{if(dirty){e.preventDefault();e.returnValue='';}});
try{const cached=localStorage.getItem(storageKey);if(cached){const d=JSON.parse(cached);validate(d);D=d;}}catch(e){message('Autosave not restored: '+e.message+'. Import an exported backup.');}
render();
</script></html>'''


def generate(data_dir: Path) -> dict:
    """Publish self-contained HTML without ever overwriting a review workspace."""
    packets = load_release(data_dir)
    output = data_dir.resolve() / "Data_label_review" / "v1"
    if output.resolve() != output:
        raise ValueError("Redirected review destination")
    contents = {}
    for live, packet in packets.items():
        safe_json = json.dumps(packet, ensure_ascii=True).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
        contents[f"{live}.html"] = PAGE.replace("__LIVE__", html.escape(live)).replace("__PACKET__", safe_json).encode("utf-8")
    # Check all existing outputs before publishing any new files. No overwrite.
    for name, content in contents.items():
        path = output / name
        if path.exists() and (path.resolve() != path or path.read_bytes() != content):
            raise ValueError(f"Existing review differs; refusing overwrite: {path}")
    output.mkdir(parents=True, exist_ok=True)
    for name, content in contents.items():
        path = output / name
        if not path.exists():
            with path.open("xb") as stream:
                stream.write(content)
    return {"output": str(output), "lives": len(packets),
            "usable_segments": sum(len(p["rows"]) for p in packets.values()),
            "quarantined_excluded": sum(len(p["quarantined_segment_indices"]) for p in packets.values()),
            "human_decisions_prefilled": 0, "training_eligible": False}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--import-json", type=Path, help="Validate export and report progress; never modifies sources")
    args = parser.parse_args(argv)
    try:
        if args.import_json:
            document = strict_json(args.import_json.read_text(encoding="utf-8-sig"))
            packets = load_release(args.data_dir)
            if document.get("live_id") not in packets:
                raise ValueError("Unknown live")
            result = validate_decisions(packets[document["live_id"]], document)
        else:
            result = generate(args.data_dir)
        print(json.dumps(result, sort_keys=True))
        return 0
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"Review failed safely: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
