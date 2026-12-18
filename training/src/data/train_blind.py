"""Generate or validate the first supplementary blind training review offline."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from training.src.data import silver_blind
from training.src.data.pilot_validation import validate
from training.src.data.train_round import packet


def render(data):
    # Adapt only the static template, never substitute inside transcript text.
    template = silver_blind.PAGE.replace('pilot-blind', 'train-blind-r1').replace(
        'Duyệt mù 50 đoạn', 'Bổ sung nhãn train · Vòng 1 · 50 đoạn').replace(
        'Mỗi người dùng một trình duyệt riêng.',
        'Ưu tiên lợi ích cụ thể, demo, hướng dẫn, so sánh hoặc nội dung có giá trị độc lập. '
        'Giá, chốt đơn hoặc từ khóa công dụng không tự động là Highlight. '
        'Nếu ngữ cảnh chưa đủ, chọn 3. Duyệt đủ 50 đoạn rồi xuất JSON.')
    if 'train-blind-r1:' not in template or "a.download='train-blind-r1-'" not in template:
        raise ValueError('Review template changed')
    return template.replace('__PACKET__',json.dumps(data).replace('<',r'\u003c'))


def intake(raw, data):
    decisions = validate(raw,data)
    return dict(status='validated_only',training_eligible=False,sample=data['sample'],
                export_sha256=sha256(raw).hexdigest(),counts=dict(Counter(decisions.values())))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check',type=Path)
    args = parser.parse_args()
    data = packet(Path('data'))
    if args.check:
        print(json.dumps(intake(args.check.read_bytes(),data),indent=2))
    else:
        path = Path('data/Data_reports/train-blind-r1.html')
        html = render(data)
        with path.open('x',encoding='utf8') as out:
            out.write(html)
        print(path,data['sample'])
