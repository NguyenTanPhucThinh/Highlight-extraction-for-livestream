"""M3 development only: random tiny smoke or verified local PhoBERT, never test."""
import argparse
from hashlib import sha1, sha256
import json
import math
from pathlib import Path
import unicodedata

from training.src.data import m3_inputs

REVISION = '5fa53c5412ff8eaa68ac485d9ed891a35441e83d'
WEIGHTS = '7ba09eb4c244a5b3a49ad76d52d129ac085b61f5c6287de7f99508b02be589f9'
BLOBS = {'config.json': 'e800588c3293ac52317fecd3cec98e36cdfcfae8',
         'bpe.codes': 'b9a70c1a314ef0c6d97dffd98b34a1c60b988a6e',
         'vocab.txt': '0dbdec11459dd9d1f6e985bf6c58dbcf6adaeabd'}


def verify(folder):
    for name, expected in BLOBS.items():
        raw = (folder / name).read_bytes()
        if sha1(f'blob {len(raw)}\0'.encode() + raw).hexdigest() != expected:
            raise ValueError(f'Wrong PhoBERT revision: {name}')
    checksum = sha256()
    with (folder / 'pytorch_model.bin').open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            checksum.update(chunk)
    if checksum.hexdigest() != WEIGHTS:
        raise ValueError('Wrong PhoBERT checkpoint hash')


def tiny_ids(text):
    # Byte IDs avoid fitting even a tokenizer on validation text.
    return [0, *(b + 4 for b in text.encode('utf8')[:126]), 2]


def prepare(folder):
    from transformers import PhobertTokenizer, RobertaConfig, RobertaModel
    if folder is None:
        config = RobertaConfig(vocab_size=260, hidden_size=32, num_hidden_layers=2,
                               num_attention_heads=4, intermediate_size=64, max_position_embeddings=132)
        return RobertaModel(config, add_pooling_layer=False), tiny_ids
    verify(folder)
    tokenizer = PhobertTokenizer(vocab_file=str(folder / 'vocab.txt'), merges_file=str(folder / 'bpe.codes'))
    config = RobertaConfig.from_json_file(str(folder / 'config.json'))
    encoder, info = RobertaModel.from_pretrained(
        str(folder), config=config, local_files_only=True, weights_only=True,
        add_pooling_layer=False, output_loading_info=True, use_safetensors=False)
    if info['missing_keys'] or info['mismatched_keys'] or info['error_msgs']:
        raise ValueError('Incomplete encoder checkpoint')
    return encoder, lambda text: tokenizer.encode(text, truncation=True, max_length=128)


def encode(texts, to_ids):
    import torch
    from underthesea import word_tokenize
    ids = torch.full((len(texts), 128), 1, dtype=torch.long)
    mask = torch.zeros_like(ids)
    for i, text in enumerate(texts):
        tokens = to_ids(word_tokenize(unicodedata.normalize('NFC', text), format='text'))
        if not 2 <= len(tokens) <= 128 or tokens[0] != 0 or tokens[-1] != 2:
            raise ValueError('Invalid RoBERTa sequence')
        ids[i, :len(tokens)] = torch.tensor(tokens)
        mask[i, :len(tokens)] = 1
    return {'input_ids': ids, 'attention_mask': mask}


def run(root, folder=None, device='cpu', mode='head', epochs=3, balanced=False):
    import torch
    from training.src.data.m3_training import train
    if device == 'cuda' and not torch.cuda.is_available():
        raise RuntimeError('CUDA requested but unavailable')
    torch.set_num_threads(2)
    torch.manual_seed(363)
    x, y, v, w = m3_inputs.load(root)
    encoder, tokenizer = prepare(folder)
    train_inputs, val_inputs = encode(x, tokenizer), encode(v, tokenizer)
    _, scores, history = train(encoder, train_inputs, y, val_inputs, w, mode=mode,
                              epochs=epochs, batch_size=8, seed=363, device=device, balanced=balanced)
    if (len(scores) != len(w) or not all(math.isfinite(p) and 0 <= p <= 1 for p in scores)
            or not history or not all(math.isfinite(h[k]) for h in history for k in ('train_loss', 'val_loss'))):
        raise ValueError('Invalid run outputs')
    report = dict(scope='random_smoke' if folder is None else 'assisted_validation',
                  checkpoint_revision=None if folder is None else REVISION, train_n=len(y), val_n=len(w),
                  train_hash=m3_inputs.INPUT_SHA256, validation_hash=m3_inputs.VALIDATION_SHA256,
                  device=device, mode=mode, balanced=balanced, seed=363, torch_version=torch.__version__,
                  history=history, best_epoch=min(history, key=lambda h: h['val_loss'])['epoch'],
                  finite_scores=len(scores), independent_evaluation=False, training_eligible=False)
    if folder is not None:
        from training.src.data.assisted_comparison import sweep
        report['validation'] = sweep(w, scores)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--smoke', action='store_true')
    source.add_argument('--checkpoint', type=Path)
    parser.add_argument('--device', choices=['cpu', 'cuda'], default='cpu')
    parser.add_argument('--mode', choices=['head', 'last', 'full'], default='head')
    parser.add_argument('--epochs', type=int, choices=range(3, 11), default=3)
    parser.add_argument('--balanced', action='store_true')
    parser.add_argument('--data-dir', type=Path, default=Path('data'))
    args = parser.parse_args()
    print(json.dumps(run(args.data_dir, args.checkpoint, args.device, args.mode, args.epochs,
                         args.balanced), allow_nan=False))
