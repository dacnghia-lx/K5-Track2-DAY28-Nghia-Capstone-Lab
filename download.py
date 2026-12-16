"""Offline weights for the internal model network."""

import pathlib
import subprocess
import sys


def fetch(repo, name, dest):
    path = pathlib.Path("models", dest)
    path.parent.mkdir(exist_ok=True)
    if path.exists():
        return
    temp = path.with_suffix(".part")
    subprocess.run(
        [
            "curl",
            "-fLsS",
            "--retry",
            "4",
            "-o",
            str(temp),
            f"https://huggingface.co/{repo}/resolve/main/{name}?download=true",
        ],
        check=True,
    )
    if temp.stat().st_size < (100000000 if dest.endswith(("gguf", "onnx")) else 10000):
        raise ValueError(f"Incomplete download: {dest}")
    temp.replace(path)


def models(local):
    repo = "Xenova/paraphrase-multilingual-MiniLM-L12-v2"
    fetch(repo, "tokenizer.json", "tokenizer.json")
    fetch(repo, "onnx/model_quantized.onnx", "encoder.onnx")
    if local:
        fetch("Qwen/Qwen2.5-1.5B-Instruct-GGUF", "qwen2.5-1.5b-instruct-q4_k_m.gguf", "chat.gguf")


if __name__ == "__main__":
    models("--local" in sys.argv)
