"""Reconstruct development candidates in private temporary storage; no test or export."""
import json
from pathlib import Path
from shutil import copyfile

from training.src.data import m3_inputs, m3_experiment as ph, m4_experiment as ctx
from training.src.data.assisted_comparison import sweep
from training.src.data.m2_diagnostic import fit_logistic, score_logistic
from training.src.data.m2_encoder import FrozenEncoder, ARTIFACT_SHA256

CANDIDATES = ('M2', 'M3.3', 'M3.4', 'M4.2')


def expected(root, name):
    def read(stem):
        return json.loads((root / 'Data_reports' / (stem + '.json')).read_bytes())
    if name == 'M2':
        return read('assisted-comparison-v1')['models']['M2']
    if name == 'M4.2':
        return read('m4-context-v1')['models']['M4_16_balanced']
    variant = {'M3.3': 'full', 'M3.4': 'full-balanced'}[name]
    return read(f'm3-phobert-{variant}-v1')['validation']


def prepare(root, cache, folder, name):
    import torch
    from safetensors.torch import save_file
    torch.set_num_threads(2)
    torch.manual_seed(363)
    x, y, v, w = m3_inputs.load(root)
    folder.mkdir()
    if name in ('M2', 'M4.2'):
        source = cache / 'highlight-m2'
        encoder = FrozenEncoder(source)
        for file in ARTIFACT_SHA256:
            copyfile(source / file, folder / file)
        if name == 'M2':
            import numpy as np
            weights, bias = fit_logistic(encoder.encode(x), y, False)
            np.savez(folder / 'head.npz', weights=weights, bias=bias)
            scores = score_logistic(encoder.encode(v), weights, bias)
        else:
            from training.src.data.m4_training import train
            fit, val = ctx.load(root)
            model, scores, _ = train(ctx.embeddings(encoder, fit), ctx.embeddings(encoder, val),
                                     balanced=True, device='cuda')
    else:
        from training.src.data.m3_training import train
        source = cache / 'highlight-m3' / ph.REVISION
        encoder, tokenizer = ph.prepare(source)
        for file in ph.BLOBS:
            copyfile(source / file, folder / file)
        model, scores, _ = train(encoder, ph.encode(x, tokenizer), y, ph.encode(v, tokenizer), w,
                                 mode='full', epochs=5, balanced=name == 'M3.4', device='cuda')
    if name != 'M2':
        save_file({k: t.detach().cpu().contiguous() for k, t in model.state_dict().items()},
                  str(folder / 'weights.safetensors'))
    if sweep(w, scores)['grid'] != expected(root, name)['grid']:
        raise ValueError(f'{name} did not reproduce the accepted 19 thresholds')
    return scores


def load_cpu(folder, name):
    if name == 'M2':
        import numpy as np
        encoder = FrozenEncoder(folder)
        with np.load(folder / 'head.npz', allow_pickle=False) as data:
            weights, bias = data['weights'], data['bias'].item()
        return lambda texts: score_logistic(encoder.encode(texts), weights, bias)

    import torch
    from safetensors.torch import load_file
    torch.set_num_threads(2)
    if name == 'M4.2':
        from training.src.data.m4_training import HighlightBiGRU, _windows, _evaluate
        encoder = FrozenEncoder(folder)
        model = HighlightBiGRU(384)

        def predict(texts):
            # One continuous run per request. Labels are dummy placeholders only.
            runs = [(torch.tensor(encoder.encode(texts), dtype=torch.float32),
                     torch.zeros(len(texts), dtype=torch.long))]
            return _evaluate(model, runs, _windows(runs, 16, 8), 'cpu')[1]
    else:
        from transformers import PhobertTokenizer, RobertaConfig, RobertaModel
        from training.src.data.m3_training import HighlightClassifier
        tokenizer = PhobertTokenizer(vocab_file=str(folder / 'vocab.txt'), merges_file=str(folder / 'bpe.codes'))
        config = RobertaConfig.from_json_file(str(folder / 'config.json'))
        with torch.device('meta'):
            model = HighlightClassifier(RobertaModel(config, add_pooling_layer=False), 'full')
        model.to_empty(device='cpu')
        # Non-persistent RoBERTa buffers must be initialized after meta construction.
        model.encoder.embeddings.position_ids.copy_(torch.arange(config.max_position_embeddings)[None, :])
        model.encoder.embeddings.token_type_ids.zero_()

        @torch.inference_mode()
        def predict(texts):
            batch = ph.encode(texts, lambda t: tokenizer.encode(t, truncation=True, max_length=128))
            return [p for i in range(0, len(texts), 8)
                    for p in model(**{k: x[i:i+8] for k, x in batch.items()}).sigmoid().tolist()]
    model.load_state_dict(load_file(str(folder / 'weights.safetensors'), device='cpu'), strict=True)
    model.eval()
    return predict
