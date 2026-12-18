"""Pinned official multilingual E5 Small and Base releases, model card license MIT."""
import hashlib
import os
from pathlib import Path

MODEL = 'intfloat/multilingual-e5-small'
REVISION = '614241f622f53c4eeff9890bdc4f31cfecc418b3'
SHA256 = {
    'config.json': '69137736cab8b8903a07fe8afaafdda25aac55415a12a55d1bffa9f581abf959',
    'tokenizer_config.json': 'a1d6bc8734a6f635dc158508bef000f8e2e5a759c7d92f984b2c86e5ff53425b',
    'special_tokens_map.json': 'd05497f1da52c5e09554c0cd874037a083e1dc1b9cfd48034d1c717f1afc07a7',
    'tokenizer.json': '0b44a9d7b51c3c62626640cda0e2c2f70fdacdc25bbbd68038369d14ebdf4c39',
    'model.safetensors': '1a55775f53449dac10a2bcbc312469fac40b96d53198c407081a831f81c98477',
    'sentencepiece.bpe.model': 'cfc8146abe2a0488e9e2a0c56de7952f7c11ab059eca145a0a727afce0db2865',
}


BASE_MODEL = 'intfloat/multilingual-e5-base'
BASE_REVISION = 'd128750597153bb5987e10b1c3493a34e5a4502a'
BASE_SHA256 = {
    'config.json': '9dab198f24c8c0879e481cf7822005d5ecbceedbacb390ffafa594e28d31bac4',
    'tokenizer_config.json': 'efb5c0d09722e5fe59a462cd2a9976ee216d55b037597d997cd3fe833216da15',
    'special_tokens_map.json': '06e405a36dfe4b9604f484f6a1e619af1a7f7d09e34a8555eb0b77b66318067f',
    'tokenizer.json': '62c24cdc13d4c9952d63718d6c9fa4c287974249e16b7ade6d5a85e7bbb75626',
    'model.safetensors': 'a18a44fad1d0b46ded15928144138cff1135d5cc8233bdd90be5f18822de09a7',
    'sentencepiece.bpe.model': SHA256['sentencepiece.bpe.model'],
}


def verify_base(folder):
    _verify(folder, BASE_SHA256)


def verify(folder):
    _verify(folder, SHA256)


def _verify(folder, hashes):
    folder = Path(folder).absolute()
    if folder.resolve() != folder or {p.name for p in folder.iterdir()} - {'.cache'} != set(hashes):
        raise ValueError('Unexpected E5 inventory')
    for name, expected in hashes.items():
        path = folder/name
        if not path.is_file() or path.resolve() != path:
            raise ValueError('Invalid E5 path')
        with path.open('rb') as stream:
            if hashlib.file_digest(stream,'sha256').hexdigest() != expected:
                raise ValueError(f'E5 SHA256 mismatch: {name}')


if __name__ == '__main__':
    from huggingface_hub import snapshot_download
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--base', action='store_true')
    base = parser.parse_args().base
    model, rev, hashes = (BASE_MODEL, BASE_REVISION, BASE_SHA256) if base else (MODEL, REVISION, SHA256)
    folder = Path(os.environ['LOCALAPPDATA'])/('highlight-e5-base-v1' if base else 'highlight-e5-small-v1')
    snapshot_download(model, revision=rev, local_dir=folder, allow_patterns=list(hashes), token=False)
    _verify(folder, hashes)
    print('Verified six E5 artifacts:', rev)
