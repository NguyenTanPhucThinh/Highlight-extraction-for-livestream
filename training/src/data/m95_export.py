"""Build the development-only M9.5 string-to-score ONNX graph offline."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import onnx
from onnx import TensorProto as T, helper as h, numpy_helper

from training.src.data.m95_head import fit


def build(folder, params):
    import onnxruntime as ort
    # Freeze the same CPU fusions ORT applies to the standalone quantized encoder.
    with TemporaryDirectory() as tmp:
        options = ort.SessionOptions()
        options.intra_op_num_threads = 2
        options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_EXTENDED
        options.optimized_model_filepath = str(Path(tmp)/'encoder.onnx')
        ort.InferenceSession(str(folder/'model_quint8_avx2.onnx'),options,providers=['CPUExecutionProvider'])
        enc = onnx.load(options.optimized_model_filepath)
    for opset in enc.opset_import:
        if not opset.domain:
            opset.version = 17  # ORT fused LayerNormalization
    value = h.make_tensor_value_info
    nodes, constants = [], []

    def const(name, raw, dtype=np.int64):
        constants.append(numpy_helper.from_array(np.asarray(raw,dtype=dtype),name))
        return name

    def op(kind, args, out, **kwargs):
        nodes.append(h.make_node(kind,args,[out],**kwargs))
        return out

    const('zero',0)
    const('one',1)
    const('axis0',[0])
    const('axis1',[1])
    const('yes',True,bool)
    op('Shape',['texts'],'batch')
    op('Gather',['batch','zero'],'count')
    # Dynamic quantization must see only one sentence at a time, as in FrozenEncoder.
    body = []
    def step(kind, args, out, **kwargs):
        body.append(h.make_node(kind,args,[out],**kwargs))

    step('Identity',['keep'],'again')
    step('Unsqueeze',['iteration','axis0'],'idx')
    step('Gather',['texts','idx'],'sentence')
    no = const('no',[False],bool)
    body.append(h.make_node('SentencepieceTokenizer',
        ['sentence','axis0',const('alpha',[0.],np.float32),no,no,no,no],
        ['pieces','splits','offsets'],domain='ai.onnx.contrib',
        model=(folder/'sentencepiece.bpe.model').read_bytes()))
    step('Slice',['pieces','axis0',const('limit',[126])],'short')
    step('Cast',['short'],'ids',to=T.INT64)
    step('Equal',['ids','zero'],'unknown')
    step('Add',['ids','one'],'shifted')
    step('Where',['unknown',const('unk',3),'shifted'],'mapped')
    step('Concat',['axis0','mapped',const('eos',[2])],'tokens',axis=0)
    step('Unsqueeze',['tokens','axis0'],'input_ids')
    step('Shape',['input_ids'],'dims')
    for name,n in [('attention_mask',1),('token_type_ids',0)]:
        step('ConstantOfShape',['dims'],name,value=h.make_tensor('v',T.INT64,[1],[n]))
    body.extend(enc.graph.node)
    step('ReduceMean',['last_hidden_state'],'pooled',axes=[0,1],keepdims=0)
    step('Cast',['pooled'],'vec',to=T.DOUBLE)
    step('ReduceL2',['vec'],'norm',axes=[0],keepdims=0)
    step('Div',['vec','norm'],'embedding')
    loop = h.make_graph(body,'encode_one',
        [value('iteration',T.INT64,[]),value('keep',T.BOOL,[])],
        [value('again',T.BOOL,[]),value('embedding',T.DOUBLE,[384])],enc.graph.initializer)
    op('Loop',['count','yes'],'current',body=loop)
    # Prepend/append a zero vector and average only available adjacent rows.
    const('padding',np.zeros((1,384)),np.float64)
    op('Concat',['padding','current','padding'],'padded',axis=0)
    op('Range',['zero','count','one'],'indices')
    op('Add',['indices',const('two',2)],'following')
    op('Gather',['padded','indices'],'prev')
    op('Gather',['padded','following'],'next')
    op('Add',['prev','next'],'sum')
    op('Greater',['indices','zero'],'left')
    op('Sub',['count','one'],'last')
    op('Less',['indices','last'],'right')
    op('And',['left','right'],'both')
    op('Where',['both','two','one'],'divisors')
    op('Unsqueeze',['divisors','axis1'],'column')
    op('Cast',['column'],'denom',to=T.DOUBLE)
    op('Div',['sum','denom'],'context')
    op('ReduceL2',['context'],'length',axes=[1],keepdims=1)
    op('Max',['length',const('eps',1e-30,np.float64)],'safe')
    op('Div',['context','safe'],'unit')
    const('proto',params['prototypes'].T,np.float64)
    op('MatMul',['current','proto'],'sim')
    op('MatMul',['unit','proto'],'near')
    op('Concat',['current','sim','context','near'],'features',axis=1)
    for key in ('mean','scale','weights','bias'):
        const(key,params[key],np.float64)
    op('Sub',['features','mean'],'centered')
    op('Div',['centered','scale'],'scaled')
    op('MatMul',['scaled','weights'],'linear')
    op('Add',['linear','bias'],'logits')
    op('Sigmoid',['logits'],'scores')
    graph = h.make_graph(nodes,'m95_demo',[value('texts',T.STRING,['batch_size'])],
                         [value('scores',T.DOUBLE,['batch_size'])],constants)
    model = h.make_model(graph,ir_version=9,opset_imports=[*enc.opset_import,h.make_opsetid('ai.onnx.contrib',1)])
    onnx.checker.check_model(model)
    return model


def export(root,folder,dest):
    import onnxruntime as ort
    from onnxruntime_extensions import get_library_path
    if dest.exists():
        raise FileExistsError(dest)
    params, reference = fit(root.resolve(),folder)
    with TemporaryDirectory(dir=dest.parent) as tmp:
        path = Path(tmp)/'model.onnx'
        onnx.save(build(folder,params),path)
        options = ort.SessionOptions()
        options.intra_op_num_threads = 2
        options.register_custom_ops_library(get_library_path())
        session = ort.InferenceSession(str(path),options,providers=['CPUExecutionProvider'])
        errors = {}
        for size in (1,2,5,64):
            texts = (['Xin chào cả nhà!', 'Mình thử trực tiếp sản phẩm nhé.', 'Giá hôm nay là 99 nghìn.',
                      'Đây là kết quả sau khi dùng. '*40, 'Ưu đãi 🎁']*13)[:size]
            expected = np.asarray(reference(texts))
            result = session.run(None,{'texts':np.array(texts,dtype=object)})[0]
            np.testing.assert_allclose(result,expected,atol=1e-5,rtol=0)
            errors[size] = float(np.max(np.abs(result-expected)))
        config = dict(model_version='m95-r1-dev',model_format='onnx',artifact_filename=path.name,
                      window_segments=64,window_stride=32,tokenizer_or_encoder='embedded',
                      requires_word_segmentation=False,onnx_extension='sentencepiece',
                      artifact_sha256=sha256(path.read_bytes()).hexdigest(),deployment_approved=False)
        path.with_name('config.json').write_text(json.dumps(config,indent=2))
        Path(tmp).rename(dest)
    return dict(config=config,bytes=(dest/path.name).stat().st_size,max_abs_error=errors)


if __name__ == '__main__':
    home = Path(os.environ['LOCALAPPDATA'])
    parser = argparse.ArgumentParser()
    parser.add_argument('--dest',type=Path,default=home/'highlight-m95-r1-dev')
    print(json.dumps(export(Path('data'),home/'highlight-m2',parser.parse_args().dest),indent=2))
