import base64

import numpy as np
import onnxruntime as ort
from fastapi import FastAPI
from pydantic import BaseModel
from tokenizers import Tokenizer

app = FastAPI()
tokenizer = Tokenizer.from_file("/models/tokenizer.json")
tokenizer.enable_padding(pad_id=1, pad_token="<pad>")
tokenizer.enable_truncation(max_length=512)
opts = ort.SessionOptions()
opts.intra_op_num_threads = 2
model = ort.InferenceSession("/models/encoder.onnx", opts, providers=["CPUExecutionProvider"])


class Batch(BaseModel):
    input: list[str] | str
    encoding_format: str = "float"


@app.post("/v1/embeddings")
def encode(body: Batch):
    texts = [body.input] if isinstance(body.input, str) else body.input
    batch = tokenizer.encode_batch(texts)
    args = {
        k: np.array([getattr(x, attr) for x in batch], dtype=np.int64)
        for k, attr in [
            ("input_ids", "ids"),
            ("attention_mask", "attention_mask"),
            ("token_type_ids", "type_ids"),
        ]
    }
    states = model.run(None, {x.name: args[x.name] for x in model.get_inputs()})[0]
    mask = args["attention_mask"][:, :, None].astype(np.float32)
    vectors = (states * mask).sum(1) / mask.sum(1)
    vectors /= np.linalg.norm(vectors, axis=1, keepdims=True).clip(min=1e-9)
    n = int(mask.sum())

    def fmt(v):
        return (
            base64.b64encode(v.tobytes()).decode()
            if body.encoding_format == "base64"
            else v.tolist()
        )

    return dict(
        object="list",
        model="embed",
        usage=dict(prompt_tokens=n, total_tokens=n),
        data=[dict(index=i, object="embedding", embedding=fmt(v)) for i, v in enumerate(vectors)],
    )
