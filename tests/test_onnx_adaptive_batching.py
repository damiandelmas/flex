from pathlib import Path

import numpy as np

import flex.onnx.embed as embed_module


class _Encoding:
    def __init__(self, length: int):
        # [CLS] + body + [SEP]; `length` is the whole window length.
        self.ids = [1] + [7] * (length - 2) + [2]


class _Tokenizer:
    def __init__(self, lengths: dict[str, int]):
        self.lengths = lengths

    def no_truncation(self):
        pass

    def no_padding(self):
        pass

    def encode(self, sentence, add_special_tokens=True):
        return _Encoding(self.lengths[sentence])


class _RecordingEmbedder(embed_module.ONNXEmbedder):
    def __init__(self, tokenizer):
        super().__init__(model_path=Path("unused-model.onnx"), window_tokens=512)
        self._tokenizer = tokenizer
        self.batches = []

    def _run_windows(self, windows, normalize):
        self.batches.append([len(w) for w in windows])
        return np.asarray([[float(len(w)), 1.0, 2.0] for w in windows], dtype=np.float32)


def test_adaptive_batching_groups_by_length_and_restores_order(monkeypatch):
    sentences = [
        "long-0", "short-1", "medium-2",
        "short-3", "long-4", "medium-5",
    ]
    tokenizer = _Tokenizer({
        "long-0": 500,
        "short-1": 4,
        "medium-2": 80,
        "short-3": 6,
        "long-4": 450,
        "medium-5": 70,
    })
    embedder = _RecordingEmbedder(tokenizer)
    admitted_lengths = []

    def safe_batch_size(seq_len):
        admitted_lengths.append(seq_len)
        return 1 if seq_len >= 400 else 2

    monkeypatch.setattr(embed_module, "_safe_batch_size", safe_batch_size)

    result = embedder.encode(
        sentences,
        batch_size=2,
        normalize=False,
        prefix="",
        matryoshka_dim=3,
    )

    # Short and medium windows batch together; long windows are admitted alone.
    assert embedder.batches == [[4, 6], [70, 80], [450], [500]]
    assert admitted_lengths == [6, 80, 500, 500]
    assert result[:, 0].tolist() == [500.0, 4.0, 80.0, 6.0, 450.0, 70.0]


def test_a_text_longer_than_the_window_is_split_not_cut(monkeypatch):
    embedder = _RecordingEmbedder(_Tokenizer({"huge": 1500}))
    result = embedder.encode(
        ["huge"], batch_size=8, normalize=False, prefix="", matryoshka_dim=3)
    covered = sum(length - 2 for batch in embedder.batches for length in batch)
    assert covered == 1498            # every body token is in some window
    assert max(length for batch in embedder.batches for length in batch) <= 512
    assert result.shape == (1, 3)
