"""Synthetic blind-only workspace tests; no real test labels are accessed."""
import json
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest

from training.src.data import blind_test_page as page, quick_review, review
from training.src.data.blind_validation import _blind


class BlindTestPageTests(unittest.TestCase):
    def fixture(self, root):
        release = root / 'Data_text_release/v1'
        release.mkdir(parents=True)
        artifacts = {
            'annotations/live_003.json': json.dumps(dict(
                source_hashes={'transcript': 'source'}, products=[],
                quarantined_segment_indices=[9], segments=[
                    dict(type='product', start_idx=0, end_idx=0),
                    dict(type='highlight', start_idx=0, end_idx=0, secret='HIDDEN_INTERVAL')])).encode(),
            'transcripts/live_003.jsonl': '\n'.join(json.dumps(dict(
                live_id='live_003', segment_idx=i, text='synthetic </script> '+str(i),
                start=i, end=i+1, context_run_id='run', secret='HIDDEN_ROW')) for i in range(2)).encode(),
            # Deliberately not JSON: legacy source must be hashed, never parsed.
            'reviews/live_003.jsonl': b'HIDDEN_LEGACY_NOT_JSON',
        }
        for name, raw in artifacts.items():
            path = release / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
        manifest = dict(release_version='v1', text_only_review_ready=True,
                        source_parity_verified=True, training_eligible=False,
                        artifacts=[dict(path=k, sha256=review.digest(v)) for k, v in artifacts.items()])
        (release / 'dataset_manifest.json').write_text(json.dumps(manifest), encoding='utf8')
        source = root / 'Data_consensus_suggestions/v1/live_003.json'
        source.parent.mkdir(parents=True)
        source.write_bytes(b'HIDDEN_SUGGESTION_VOTES_NOT_JSON')
        return source

    def test_generation_minimal_data_binding_safe_and_no_overwrite(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = self.fixture(root)
            result = page.generate(root)
            target = Path(result['output'])
            raw = target.read_bytes()
            text = raw.decode()
            self.assertEqual(result['usable_segments'], 2)
            self.assertEqual(result['human_decisions_prefilled'], 0)
            for forbidden in ('HIDDEN_', 'legacy_positive', 'hints', 'votes',
                              'ai_decision', 'ai_reason', "$('blind')", "$('reveal')",
                              'function accept(', 'acceptAI', 'explicit_accept_ai',
                              'offline-quick-review:consensus-v1:'):
                self.assertNotIn(forbidden, text)
            self.assertIn(review.digest(source.read_bytes()), text)
            self.assertIn('offline-blind-test:blind-test-v1:', text)
            self.assertIn("if(e.key===' '){e.preventDefault();return;}", text)
            self.assertEqual(text.count('</script>'), 1)
            self.assertEqual(page.generate(root), result)
            self.assertEqual(target.read_bytes(), raw)
            target.write_bytes(b'prior human workspace')
            with self.assertRaises(ValueError):
                page.generate(root)
            self.assertEqual(target.read_bytes(), b'prior human workspace')

    def test_stale_release_rejected_without_output(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.fixture(root)
            (root / 'Data_text_release/v1/transcripts/live_003.jsonl').write_bytes(b'changed')
            with self.assertRaises(ValueError):
                page.generate(root)
            self.assertFalse((root / 'Data_label_review').exists())

    @unittest.skipUnless(shutil.which('node'), 'Node required for browser logic test')
    def test_browser_manual_provenance_imports_hotkeys_and_product_constraints(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = self.fixture(root)
            packet = page.load_packet(root)
            result = page.generate(root)
            text = Path(result['output']).read_text(encoding='utf8')
            script = re.search(r'<script>(.*?)</script>', text, re.S).group(1)
            harness = r"""
const assert=require('node:assert/strict');
const elements=new Map(), events={}, cache=new Map();
function element(id){if(!elements.has(id))elements.set(id,{value:'',textContent:'',disabled:false,options:[],click(){if(this.onclick)this.onclick();}});return elements.get(id);}
const document={getElementById:element,addEventListener:(name,fn)=>events[name]=fn,createElement:()=>({click(){}})};
const window={addEventListener(){}};
const localStorage={getItem:k=>cache.get(k),setItem:(k,v)=>cache.set(k,v)};
const confirm=()=>true;
"""
            checks = r"""
$('reviewer').value='synthetic-reviewer';$('version').value='blind-v1';
const before=JSON.stringify(D);
events.keydown({key:' ',target:{tagName:'BODY'},preventDefault(){}});
assert.equal(JSON.stringify(D),before);
assert.equal(pos,0);
$('positive').click();
assert.equal(D.decisions.length,1);assert.equal(pos,1);
$('positive').click(); // outside product: refuse without changing state
assert.equal(D.decisions.length,1);
$('negative').click();assert.equal(D.decisions.length,2);
validate(D);
const valid=JSON.parse(JSON.stringify(D));
for(const mutation of [
 d=>{d.decisions[0].notes='legacy';},
 d=>{let p=JSON.parse(d.decisions[0].notes.split('\n')[0]);p.review_mode='ai_assisted';d.decisions[0].notes=JSON.stringify(p);},
 d=>{let p=JSON.parse(d.decisions[0].notes.split('\n')[0]);p.votes={};d.decisions[0].notes=JSON.stringify(p);},
 d=>{d.decisions[0].evidence='other';},
 d=>{d.reviewer='other';},
 d=>{d.decisions[0].segment_idx=9;},
 d=>{d.decisions[1].decision='positive';}
]){const bad=JSON.parse(JSON.stringify(valid));mutation(bad);assert.throws(()=>validate(bad));}
(async()=>{
 const bad=JSON.parse(JSON.stringify(valid));bad.decisions[0].notes='nonblind';
 const event={target:{files:[{text:async()=>JSON.stringify(bad)}],value:'file'}};
 await $('import').onchange(event);assert.deepEqual(D,valid);
 assert.match($('status').textContent,/Từ chối nhập/);
 assert.ok(cache.has(storageKey));
 console.log(JSON.stringify(valid));
})().catch(e=>{console.error(e);process.exitCode=1;});
"""
            run = subprocess.run(['node', '-e', harness + script + checks],
                                 capture_output=True, text=True, encoding='utf8', check=True)
            document = json.loads(run.stdout)
            review.validate_decisions(packet, document)
            identity = {k: document[k] for k in ('reviewer', 'annotation_version')}
            for decision, row in zip(document['decisions'], packet['rows']):
                self.assertTrue(_blind(decision, row, identity, packet, review.digest(source.read_bytes())))


if __name__ == '__main__':
    unittest.main()
