"""Synthetic-only Brain review validation, preservation and browser interaction tests."""
import copy
import json
from pathlib import Path
import shutil
import subprocess
import unittest

from training.src.data import quick_review, review
from training.tests import test_review


class QuickReviewTests(unittest.TestCase):
    def setUp(self):
        # Reuse the release fixture only, without touching the real data directory.
        fixture = test_review.ReviewTests(methodName='test_progress_never_promotes_to_training')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.root = fixture.root
        self.packet = fixture.packet
        self.export = fixture.document
        self.suggestions = {
            'live_id': 'live_001', 'model': 'Brain+Worker+Tester', 'training_eligible': False,
            'manifest_sha256': self.packet['manifest_sha256'],
            'suggestions': [
                {'segment_idx': 0, 'decision': 'positive', 'reason': 'Sản phẩm </script> __PACKET__',
                 'annotation_source': 'ai_suggested', 'votes': {'Brain': 'positive', 'Worker': 'positive', 'Tester': 'positive'}, 'priority': False},
                {'segment_idx': 2, 'decision': 'uncertain', 'reason': 'Chưa đủ bằng chứng',
                 'annotation_source': 'ai_suggested', 'votes': {'Brain': 'uncertain', 'Worker': 'negative', 'Tester': 'uncertain'}, 'priority': True}]}
        self.source = self.root / 'Data_consensus_suggestions/v1/live_001.json'
        self.source.parent.mkdir(parents=True)
        self.write_suggestions()
        self.output = self.root / 'Data_label_review/consensus-v1/live_001.html'

    def write_suggestions(self):
        self.source.write_text(json.dumps(self.suggestions), encoding='utf-8')

    def test_validation_exact_inventory_and_product_boundary(self):
        quick_review.validate_suggestions(self.packet, self.suggestions)
        cases = []
        for key, value in [('model', 'other'), ('manifest_sha256', 'stale'),
                           ('live_id', 'live_002'), ('suggestions', {})]:
            cases.append(dict(self.suggestions, **{key: value}))
        cases.append(dict(self.suggestions, decisions=[]))
        cases.append(dict(self.suggestions, suggestions=self.suggestions['suggestions'][:1]))
        cases.append(dict(self.suggestions, suggestions=self.suggestions['suggestions'] * 2))
        for key, value in [('segment_idx', True), ('segment_idx', 1), ('segment_idx', 99),
                           ('decision', 'unlabeled'), ('reason', ''), ('reason', 12),
                           ('annotation_source', 'human_reviewed'), ('votes', {}),
                           ('votes', {'Brain': 'positive', 'Worker': 'negative', 'Tester': 'bad'}),
                           ('priority', 0), ('priority', True)]:
            doc = copy.deepcopy(self.suggestions)
            doc['suggestions'][0][key] = value
            cases.append(doc)
        doc = copy.deepcopy(self.suggestions)
        doc['suggestions'][1]['decision'] = 'positive'
        cases.append(doc)
        for doc in cases:
            with self.subTest(doc=doc), self.assertRaises(ValueError):
                quick_review.validate_suggestions(self.packet, doc)

    def test_generation_is_offline_escaped_separate_and_idempotent(self):
        old = self.root / 'Data_label_review/v1/live_001.html'
        old.parent.mkdir(parents=True)
        old.write_bytes(b'old human workspace')
        before = self.source.read_bytes()
        result = quick_review.generate(self.root)
        self.assertEqual(result['human_decisions_prefilled'], 0)
        self.assertFalse(result['training_eligible'])
        content = self.output.read_bytes()
        self.assertIn(b'lang="vi"', content)
        self.assertIn(b"connect-src 'none'", content)
        self.assertNotIn(b'</script><img', content)
        self.assertIn(b'\\u003c/script\\u003e', content)
        self.assertIn(b'__PACKET__', content)  # Literal in AI reason remains literal.
        self.assertIn(b'decisions:[]', content)
        quick_review.generate(self.root)
        self.assertEqual(self.output.read_bytes(), content)
        self.assertEqual(old.read_bytes(), b'old human workspace')
        self.assertEqual(self.source.read_bytes(), before)
        self.output.write_bytes(b'modified human workspace')
        with self.assertRaisesRegex(ValueError, 'refusing overwrite'):
            quick_review.generate(self.root)
        self.assertEqual(self.output.read_bytes(), b'modified human workspace')

    def test_missing_duplicate_stale_inputs_publish_nothing(self):
        self.source.unlink()
        with self.assertRaises(OSError):
            quick_review.generate(self.root)
        self.assertFalse(self.output.parent.exists())
        self.source.write_text('{"live_id":"live_001","live_id":"live_001"}', encoding='utf-8')
        with self.assertRaises(ValueError):
            quick_review.generate(self.root)
        self.write_suggestions()
        transcript = self.root / 'Data_text_release/v1/transcripts/live_001.jsonl'
        transcript.write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'Stale release'):
            quick_review.generate(self.root)
        self.assertFalse(self.output.parent.exists())

    def test_cli_compatible_read_only_progress_and_source_hashes(self):
        path = self.root / 'review_progress.json'
        for field in ('manifest_sha256', 'source_hashes', 'input_hashes'):
            doc = dict(self.export, **{field: 'stale'})
            path.write_text(json.dumps(doc), encoding='utf-8')
            self.assertEqual(quick_review.main(['--data-dir', str(self.root), '--import-json', str(path)]), 1)
        self.export['decisions'] = [dict(segment_idx=0, decision='positive', hard_negative=False,
                                         evidence=self.packet['rows'][0]['text'], notes='human accepted AI')]
        path.write_text(json.dumps(self.export), encoding='utf-8')
        before = path.read_bytes()
        self.assertEqual(quick_review.main(['--data-dir', str(self.root), '--import-json', str(path)]), 0)
        self.assertEqual(path.read_bytes(), before)
        self.assertFalse(self.output.parent.exists())

    @unittest.skipUnless(shutil.which('node'), 'Node is needed for inline browser logic checks')
    def test_browser_actions_exports_imports_and_undo(self):
        quick_review.generate(self.root)
        script = self.output.read_text(encoding='utf-8').split('<script>')[1].split('</script>')[0]
        # Minimal offline DOM harness executes the actual generated JS, not a copy.
        harness = r'''
const assert=require('node:assert/strict');
const elements=new Map(),events={};let downloaded;
function element(id){if(!elements.has(id))elements.set(id,{value:'',checked:false,disabled:false,hidden:false,textContent:'',tagName:'DIV',click(){if(this.onclick)this.onclick();}});return elements.get(id);}
element('blind').checked=true;element('filter').value='all';
global.document={getElementById:element,addEventListener:(k,f)=>events[k]=f,createElement:()=>({click(){}})};
global.window={addEventListener(){}};global.confirm=()=>true;
global.localStorage={setItem(k,v){this[k]=v},getItem(k){return this[k]||null}};
global.URL={createObjectURL(blob){downloaded=blob;return 'blob:offline'},revokeObjectURL(){}};
'''
        assertions = r'''
(async()=>{
assert.equal(D.decisions.length,0);
assert.equal($('ai').hidden,true);assert.equal($('ai').textContent,'');
accept();assert.equal(D.decisions.length,0); // blind Space cannot silently accept
$('reveal').click();accept();assert.equal(D.decisions.length,0); // identity required
$('reviewer').value='Người A';$('reviewer').oninput();
$('version').value='human-1';$('version').oninput();
// Space is explicit acceptance of the displayed row only.
events.keydown({key:' ',target:{tagName:'BODY'},preventDefault(){}});
assert.equal(D.decisions.length,1);assert.equal(D.decisions[0].segment_idx,0);
assert.equal(pos,1);assert.equal($('ai').hidden,false);
$('blind').checked=true;$('blind').onchange();
assert.equal($('ai').textContent,'');
assert.ok(!$('provenance').textContent.includes('intervals'));
assert.ok(!$('provenance').textContent.includes('products'));
assert.ok(!$('human').textContent.includes('ai_reason'));
$('filter').value='priority';render();assert.equal($('filter').value,'all');
accept();assert.equal(D.decisions.length,1);
assert.equal(D.decisions[0].evidence,P.rows[0].text);
assert.match(D.decisions[0].notes,/human_reviewed/);
assert.match(D.decisions[0].notes,/explicit_accept_ai/);
assert.match(D.decisions[0].notes,/suggestion_sha256/);
assert.equal($('reviewer').disabled,true);
// Repeated keydown must never auto-review the next row.
events.keydown({key:'2',repeat:true,target:{tagName:'BODY'},preventDefault(){}});
assert.equal(D.decisions.length,1);
$('notes').value='Tự quyết định';$('negative').click();
assert.equal(D.decisions.length,2);assert.equal(D.decisions[1].decision,'negative');
assert.match(D.decisions[1].notes,/human_override/);
assert.match(D.decisions[1].notes,/blind/);
assert.ok(!D.decisions[1].notes.includes('ai_reason'));
assert.ok(!D.decisions[1].notes.includes('votes'));
assert.ok(!D.decisions[1].notes.includes('legacy_positive'));
$('undo').click();assert.equal(D.decisions.length,1);assert.equal(pos,1);
$('filter').value='pending';$('filter').onchange();assert.equal(pos,1);
$('blind').checked=false;$('blind').onchange();
$('filter').value='uncertain';$('filter').onchange();assert.equal(pos,1);
$('filter').value='priority';$('filter').onchange();assert.equal(pos,1);
$('positive').click();assert.equal(D.decisions.length,1); // outside product prohibited
$('uncertain').click();assert.equal(D.decisions.length,2);
$('export').click();const exported=JSON.parse(await downloaded.text());
validate(exported);assert.equal(exported.decisions.length,2);
const original=JSON.stringify(D),conflict=JSON.parse(original);
conflict.decisions[0].notes='conflicting imported human work';
await $('import').onchange({target:{files:[{text:async()=>JSON.stringify(conflict)}],value:'x'}});
assert.equal(JSON.stringify(D),original);
const stale=JSON.parse(original);stale.source_hashes={};
await $('import').onchange({target:{files:[{text:async()=>JSON.stringify(stale)}],value:'x'}});
assert.equal(JSON.stringify(D),original);
await $('import').onchange({target:{files:[{text:async()=>original}],value:'x'}});
assert.equal(JSON.stringify(D),original);
assert.throws(()=>strictParse('{"a":1,"a":2}'));
assert.equal(same({a:1,b:2},{b:2,a:1}),true);
console.log(JSON.stringify(exported));
})().catch(e=>{console.error(e);process.exitCode=1});
'''
        js = self.root / 'browser-test.cjs'
        js.write_text(harness + script + assertions, encoding='utf-8')
        result = subprocess.run(['node', str(js)], capture_output=True, text=True, encoding='utf-8')
        self.assertEqual(result.returncode, 0, result.stderr)
        exported = json.loads(result.stdout)
        progress = review.validate_decisions(self.packet, exported)
        self.assertTrue(progress['review_complete'])
        self.assertFalse(progress['resolved_review_complete'])
        self.assertFalse(progress['training_eligible'])


if __name__ == '__main__':
    unittest.main()
