"""Synthetic-only coverage for the blind pilot export boundary."""
from copy import deepcopy
from hashlib import sha256
import json
import unittest

from training.src.data.m3_inputs import TRAIN
from training.src.data.pilot_validation import validate


def fixture():
    rows = [dict(live_id=live, segment_idx=i, text='Synthetic đoạn', before='', after='Next')
            for live in TRAIN for i in range(10)]
    packet = dict(rows=rows, snapshot='synthetic-snapshot',
                  sample=sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest())
    document = dict(sample=packet['sample'], snapshot=packet['snapshot'], review_mode='blind',
                    training_eligible=False,
                    decisions=[dict(live_id=r['live_id'], segment_idx=r['segment_idx'],
                                    decision=('positive', 'negative', 'uncertain')[i % 3])
                               for i, r in enumerate(rows)])
    return packet, document


def encode(document):
    return json.dumps(document).encode()


class PilotValidationTests(unittest.TestCase):
    def test_complete_export_and_order_independence(self):
        packet, document = fixture()
        original = deepcopy((packet, document))
        expected = {(r['live_id'], r['segment_idx']): r['decision']
                    for r in document['decisions']}
        self.assertEqual(validate(encode(document), packet), expected)
        self.assertEqual((packet, document), original)
        document['decisions'].reverse()
        self.assertEqual(validate(encode(document), packet), expected)
        self.assertIn('uncertain', expected.values())

    def test_document_fields_and_types(self):
        _, base = fixture()
        for field in base:
            for replacement in (None, [], {}, 0, True):
                with self.subTest(field=field, replacement=replacement):
                    packet, document = fixture()
                    document[field] = replacement
                    with self.assertRaises(ValueError):
                        validate(encode(document), packet)
            packet, document = fixture()
            del document[field]
            with self.assertRaises(ValueError):
                validate(encode(document), packet)
        for field, value in [('extra', 1), ('training_eligible', 'false'),
                             ('review_mode', 'assisted'), ('sample', 'wrong'),
                             ('snapshot', 'wrong')]:
            packet, document = fixture()
            document[field] = value
            with self.assertRaises(ValueError):
                validate(encode(document), packet)

    def test_decision_fields_and_exact_keys(self):
        for field, value in [('live_id', 'live_003'), ('live_id', []),
                             ('segment_idx', True), ('segment_idx', 1.0),
                             ('segment_idx', '1'), ('segment_idx', -1),
                             ('segment_idx', 999), ('decision', 'skip'),
                             ('decision', 1), ('decision', []), ('extra', False)]:
            packet, document = fixture()
            document['decisions'][0][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                validate(encode(document), packet)
        for field in ('live_id', 'segment_idx', 'decision'):
            packet, document = fixture()
            del document['decisions'][0][field]
            with self.assertRaises(ValueError):
                validate(encode(document), packet)
        for change in ('missing', 'extra', 'duplicate', 'nonobject'):
            packet, document = fixture()
            rows = document['decisions']
            if change == 'missing':
                rows.pop()
            elif change == 'extra':
                rows.append(deepcopy(rows[0]))
            elif change == 'duplicate':
                rows[0] = deepcopy(rows[1])
            else:
                rows[0] = []
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate(encode(document), packet)

    def test_strict_json(self):
        packet, document = fixture()
        raw = encode(document)
        invalid = [b'', b'\xff', b'null', b'[]', raw + b'{}',
                   raw.replace(b'"training_eligible": false', b'"training_eligible": 0'),
                   raw.replace(b'"review_mode": "blind"',
                               b'"review_mode": "blind", "review_mode": "blind"'),
                   raw.replace(b'"segment_idx": 0', b'"segment_idx": 0, "segment_idx": 0', 1)]
        for constant in (b'NaN', b'Infinity', b'-Infinity'):
            invalid.append(raw.replace(b'"training_eligible": false',
                                       b'"training_eligible": ' + constant))
        for value in invalid + [raw.decode(), bytearray(raw)]:
            with self.subTest(raw=value), self.assertRaises(ValueError):
                validate(value, packet)

    def test_packet_integrity(self):
        for change in ('digest', 'text', 'duplicate', 'imbalance', 'unknown_live',
                       'boolean_index', 'negative_index', 'extra', 'missing', 'row_extra',
                       'row_missing', 'context_type', 'count', 'rows_type', 'snapshot_type'):
            packet, document = fixture()
            rows = packet['rows']
            if change == 'digest':
                packet['sample'] = 'wrong'
            elif change == 'text':
                rows[0]['text'] = 'Changed after sampling'
            elif change == 'duplicate':
                rows[0] = deepcopy(rows[1])
            elif change == 'imbalance':
                rows[0].update(live_id=TRAIN[1], segment_idx=100)
            elif change == 'unknown_live':
                rows[0]['live_id'] = 'live_004'
            elif change == 'boolean_index':
                rows[0]['segment_idx'] = False
            elif change == 'negative_index':
                rows[0]['segment_idx'] = -1
            elif change == 'extra':
                packet['extra'] = True
            elif change == 'missing':
                del packet['snapshot']
            elif change == 'row_extra':
                rows[0]['label'] = -1
            elif change == 'row_missing':
                del rows[0]['before']
            elif change == 'context_type':
                rows[0]['after'] = None
            elif change == 'count':
                rows.pop()
            elif change == 'rows_type':
                packet['rows'] = {}
            else:
                packet['snapshot'] = False
            # Rehash structural corruptions so digest mismatch cannot mask checks.
            if change not in ('digest', 'text'):
                packet['sample'] = sha256(json.dumps(packet['rows'], sort_keys=True).encode()).hexdigest()
                document['sample'] = packet['sample']
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate(encode(document), packet)


if __name__ == '__main__':
    unittest.main()
