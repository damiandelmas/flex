"""What runs on a person's Modal account: flex's own model and encoder, on a card.

Modal sends the flex package along, so the encoder, the way a long text is cut
and the model's fingerprint are the very ones used on this computer
(flex/onnx). FLEX_HOME is the person's Modal volume there, so the model is
fetched into it once, checked as on any computer, and found by later runs.
"""
from __future__ import annotations

import time

import modal

app = modal.App("flex-first-history")
volume = modal.Volume.from_name("flex-embedding-model", create_if_missing=True)

# onnxruntime's program for the card needs CUDA 12 and cuDNN whole, which this image has.
image = (
    modal.Image.from_registry("nvidia/cuda:12.4.1-cudnn-runtime-ubuntu22.04", add_python="3.12")
    .pip_install("onnxruntime-gpu==1.19.2", "tokenizers==0.22.2", "numpy==1.26.4")
    .env({"FLEX_HOME": "/data"})
)
CARDS = 4


@app.function(image=image, volumes={"/data": volume}, timeout=1800, cpu=2.0)
def fetch_model() -> bool:
    """Put the model into the volume unless it is there; its fingerprint is checked either way."""
    from flex.onnx import fetch
    if fetch.model_ready():
        return False
    fetch.download_model()
    volume.commit()
    return True


def encoder(card: bool = True):
    from flex.onnx import fetch
    from flex.onnx.embed import ONNXEmbedder

    class OnTheCard(ONNXEmbedder):
        @property
        def session(self):
            if self._session is None:
                import onnxruntime as ort
                options = ort.SessionOptions()
                options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_EXTENDED
                provider = "CUDAExecutionProvider" if card else "CPUExecutionProvider"
                session = ort.InferenceSession(str(self.model_path), sess_options=options, providers=[provider])
                if provider not in session.get_providers():
                    raise RuntimeError("the card was not found")
                # Batches of many shapes fill the card with memory that is kept; it is given back after each.
                give_back = ort.RunOptions()
                if card:
                    give_back.add_run_config_entry("memory.enable_memory_arena_shrinkage", "gpu:0")

                class Session:
                    get_inputs = staticmethod(session.get_inputs)
                    run = staticmethod(lambda names, feed: session.run(names, feed, give_back))

                self._session = Session
            return self._session

    folder = fetch.MODEL_DIR / fetch.MODEL_SUBDIR
    return OnTheCard(model_path=folder / "model.onnx", tokenizer_path=folder / "tokenizer.json")


_loaded = None          # one model for each container


def vectors(texts, window, card: bool = True) -> dict:
    """The vector of each whole text, and for one longer than a window those of all its windows."""
    global _loaded
    import numpy as np
    began = time.time()
    if _loaded is None:
        _loaded = encoder(card)
    pooled, windows = _loaded.encode(texts, prefix="search_document: ", matryoshka_dim=768, batch_size=128,
                                     return_windows=True, window_tokens=window)
    return {"vectors": np.asarray(pooled, dtype=np.float32),
            "windows": {i: np.asarray(w, dtype=np.float32) for i, w in enumerate(windows) if len(w) > 1},
            "seconds": time.time() - began}


@app.function(image=image, gpu="A10G", volumes={"/data": volume}, timeout=600, max_containers=CARDS,
              scaledown_window=20)
def encode(texts, window) -> dict:
    return vectors(texts, window)
