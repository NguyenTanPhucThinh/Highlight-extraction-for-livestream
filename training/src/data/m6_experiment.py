"""Nested grouped M6 development diagnostics. Never export a fitted model."""
from hashlib import sha256
import json
import os
from pathlib import Path
from statistics import mean

from training.src.data.group_generalization import TRAIN, load, INPUT_SHA256, SNAPSHOT
from training.src.data.m2_encoder import FrozenEncoder, ARTIFACT_SHA256
from training.src.data.pilot_gold import EXPORT
from training.src.data.pilot_intake import SAMPLE, packet
from training.src.data.pilot_validation import validate
from training.src.data.review_diagnostic import metrics

NAMES = ('M6.1','M6.2','M6.3','M6.4')
PROTOTYPES = (
    ('Chào cả nhà mới vào xem livestream, nhớ theo dõi và chia sẻ nhé.',
     'Giá hôm nay đang giảm, còn vài suất thôi, nhanh tay chốt đơn.',
     'Mọi người bấm vào giỏ hàng đặt mã này và để lại bình luận.',
     'Cảm ơn các bạn đã mua, mình chuyển sang sản phẩm tiếp theo nhé.',
     'Shop nhắc lại tên sản phẩm và số thứ tự trong giỏ hàng.'),
    ('Để mình làm thử trực tiếp cho mọi người xem sản phẩm hoạt động như thế nào.',
     'Đây là kết quả trước và sau khi sử dụng, các bạn nhìn sự khác biệt này.',
     'Tính năng này giúp khắc phục vấn đề thường gặp khi sử dụng hàng ngày.',
     'Mình hướng dẫn từng bước sử dụng sản phẩm đúng cách để đạt hiệu quả tốt nhất.',
     'Điểm khác biệt của thiết kế này so với loại thông thường là lợi ích sau đây.'),
)


def threshold(inner):
    def rank(i):
        scores = [metrics(pairs,i/20) for pairs in inner]
        return (mean(m['f1'] for m in scores), mean(m['precision'] for m in scores), -abs(i-10), i)
    return max(range(1,20),key=rank)/20


def prepare(data, pilot, encoder):
    import numpy as np
    if set(data) != set(TRAIN):
        raise ValueError('Unexpected live')
    gold, blind = {}, {}
    for live in TRAIN:
        xs, ys, zs, ids = [], [], [], []
        cache = {}
        for run in data[live]:
            for i, row in enumerate(run):
                key = live,row['segment_idx']
                y = row['label']
                if row['live_id'] != live or (key in pilot and y != -1):
                    raise ValueError('Wrong cohort')
                if key not in pilot and y not in (0,1):
                    continue
                context = []
                for j in (i-1,i,i+1):
                    if not 0 <= j < len(run) or (key not in pilot and (live,run[j]['segment_idx']) in pilot):
                        context.append(None)
                        continue
                    text = run[j]['text_raw']
                    if text not in cache:
                        cache[text] = encoder.encode([text])[0]
                    context.append(cache[text])
                vector = np.stack([v if v is not None else np.zeros_like(context[1]) for v in context])
                if key in pilot:
                    zs.append(vector)
                    ids.append(key)
                else:
                    xs.append(vector)
                    ys.append(y)
        if len(set(ids)) != 10 or len(ids) != 10 or set(ys) != {0,1}:
            raise ValueError('Invalid fold inventory')
        gold[live] = np.stack(xs),np.array(ys)
        blind[live] = np.stack(zs),ids
    return gold,blind


def grouped(gold,blind,labels,predict,*,trace=False,names=NAMES):
    import numpy as np
    folds = {}
    pooled = {name:{'assisted':[], 'pilot':[]} for name in names}
    for held in TRAIN:
        fit = [l for l in TRAIN if l != held]
        def infer(excluded,query):
            source = [gold[l] for l in fit if l != excluded]
            x,y = (np.concatenate(arrays) for arrays in zip(*source))
            return predict(x,y,query)
        inner = {v:infer(v,gold[v][0]) for v in fit}
        cuts = {name:threshold([list(zip(gold[v][1].tolist(),inner[v][name],strict=True))
                                for v in fit]) for name in names}
        x,y = gold[held]
        z,keys = blind[held]
        scores = infer(None,np.concatenate([x,z]))
        folds[held] = dict(fit=fit,fit_n=sum(len(gold[l][1]) for l in fit),thresholds=cuts)
        if trace:
            folds[held]['audit'] = dict(inner=inner,outer=scores,assisted=y.tolist(),
                                        pilot=[labels[k] for k in keys])
        for name in names:
            for cohort,truth,values in [('assisted',y.tolist(),scores[name][:len(y)]),
                                        ('pilot',[labels[k] for k in keys],scores[name][len(y):])]:
                pooled[name][cohort].extend((t,p,cuts[name]) for t,p in zip(truth,values,strict=True))
    result = {}
    for name,cohorts in pooled.items():
        result[name] = {}
        for cohort,rows in cohorts.items():
            fixed = metrics([(y,p) for y,p,_ in rows],.5)
            nested = metrics([(y,float(p>=cut)) for y,p,cut in rows])
            # AP describes the original continuous ranking, not thresholded decisions.
            nested.pop('ap')
            result[name][cohort] = dict(n=len(rows),fixed=fixed,nested=nested)
    return dict(folds=folds,models=result)


def run(root,folder):
    return run_encoder(root,FrozenEncoder(folder),ARTIFACT_SHA256)


def pilot_labels(root):
    page = packet(root)
    if page['sample'] != SAMPLE or page['snapshot'] != SNAPSHOT:
        raise ValueError('Changed sample')
    path = root/'Data_reports/pilot-blind-1797528423332.json'
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != EXPORT:
        raise ValueError('Changed pilot')
    decisions = validate(raw,page)
    if set(decisions.values()) != {'positive','negative'}:
        raise ValueError('Expected resolved pilot')
    return {k:int(v=='positive') for k,v in decisions.items()}


def run_encoder(root,encoder,artifacts,*,trace=False,r1=False,ranking=False,experiment=None):
    """Shared protocol for frozen encoders and fold-local prediction heads."""
    import numpy as np
    from training.src.data.m6_models import predict
    root = root.resolve()
    labels = pilot_labels(root)
    if experiment and (not r1 or ranking):
        raise ValueError('Custom context heads require R1')
    if ranking and not r1:
        raise ValueError('Ranking requires R1')
    if r1:
        from training.src.data.r1_cohort import cohort
        data, manifest = cohort(root)
        if manifest != json.loads((root/'Data_reports/train-r1-v1.json').read_bytes()):
            raise ValueError('Changed R1 manifest')
    else:
        data = load(root)
    gold,blind = prepare(data,labels.keys(),encoder)
    if ranking:
        from training.src.data.m8_experiment import tag_groups
        from training.src.data.m8_rank import predict as rank
        tagged, queries, pairs = tag_groups(data,gold,blind)
        report = grouped(tagged,queries,labels,rank,trace=True,names=('M8.1','M8.2'))
        report.update(pairs=pairs,primary_head='M8.2',primary_threshold=.5)
    else:
        protos = np.stack([encoder.encode(group) for group in PROTOTYPES])
        if experiment:
            report = experiment(root,data,gold,blind,labels,protos)
        else:
            report = grouped(gold,blind,labels,lambda x,y,z:predict(x,y,z,protos),trace=trace or r1)
    if r1:
        report['cohort'] = manifest
        for scores in report['models'].values():
            scores['mixed'] = scores.pop('assisted')
        for fold in report['folds'].values():
            audit = fold['audit']
            audit['mixed'] = audit.pop('assisted')
    return dict(scope='nested_train_development_only',deployment_approved=False,silver_used=False,
                pilot_in_fit=False,input_sha256=manifest['input_sha256'] if r1 else INPUT_SHA256,
                export_sha256=EXPORT,encoder=artifacts,
                prototypes_sha256=None if ranking else sha256(json.dumps(PROTOTYPES).encode()).hexdigest(),**report)


if __name__ == '__main__':
    print(json.dumps(run(Path('data'),Path(os.environ['LOCALAPPDATA'])/'highlight-m2'),indent=2,allow_nan=False))
