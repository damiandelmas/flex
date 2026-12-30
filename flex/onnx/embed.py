"""
ONNX-based embedding model — Nomic embed-text-v1.5 fp32 (768-dim, Matryoshka).

Drop-in replacement for sentence-transformers. Uses ONNX runtime.
No PyTorch dependency. ~547MB fp32 model.

Task prefixes (mandatory for Nomic):
  search_document:  — index time (default)
  search_query:     — query time
  clustering:       — clustering tasks
  classification:   — classification tasks

Memory-safe adaptive batching:
  Attention is O(seq_len²). One long text in a batch pads the entire batch
  to max_seq_len, spiking memory. We sort by tokenized length and scale
  batch_size inversely with sequence length. Budget: 512MB attention ceiling.

Performance:
    Adaptive batching: sorts inputs by tokenized length so short texts batch
    together (fast, low padding) and long texts batch together (predictable).
    Attention memory stays under 512MB at any input mix. Results returned in
    original order.

Usage:
    from flex.onnx import ONNXEmbedder

    model = ONNXEmbedder()
    embeddings = model.encode(["text1", "text2"])                    # index
    embeddings = model.encode(["query"], prefix='search_query: ')    # search
"""
import os
import numpy as np
from pathlib import Path
from typing import List, Optional, Union

# Lazy imports
_ort = None
_tokenizer = None

ONNX_DIR = Path(__file__).parent

# Legacy fallback dimension for callers that do not provide a per-cell
# Matryoshka target. New fp32 cells explicitly store 768 and serve 256 through
# their vec:* metadata; pre-0.52 MiniLM cells remain 128.
STORE_DIM = 128


def _resolve_model_path() -> Path:
    """Resolve the pinned public fp32 model installed by ``flex init``.

    Verifies SHA256 checksum at load time to detect tampering.
    """
    import os
    flex_home = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex"))

    # Known-good checksum (same as fetch.py).
    _EXPECTED_HASH = "147d5aa88c2101237358e17796cf3a227cead1ec304ec34b465bb08e9d952965"

    def _verify(p: Path) -> bool:
        if not p.exists():
            return False
        import hashlib
        h = hashlib.sha256()
        with open(p, 'rb') as f:
            while True:
                chunk = f.read(65536)
                if not chunk:
                    break
                h.update(chunk)
        return h.hexdigest() == _EXPECTED_HASH

    user = flex_home / "models" / "nomic-v1.5-fp32" / "model.onnx"
    if user.exists():
        if not _verify(user):
            raise RuntimeError(
                f"Model integrity check failed: {user}\n"
                "  The model file may have been tampered with.\n"
                "  Delete it and run 'flex init' to re-download."
            )
        return user
    raise RuntimeError(
        "Embedding model not found.\n"
        f"  Checked: {user}\n"
        "  Run 'flex init' to download it."
    )


def _resolve_tokenizer_path() -> Path:
    """Resolve the tokenizer paired with the pinned fp32 artifact."""
    flex_home = Path(os.environ.get("FLEX_HOME", Path.home() / ".flex"))
    path = flex_home / "models" / "nomic-v1.5-fp32" / "tokenizer.json"
    if not path.exists():
        raise RuntimeError(
            f"Embedding tokenizer not found: {path}\n"
            "  Run 'flex init' to download it."
        )
    return path


# Attention memory budget: batch × 12_heads × seq² × 4_bytes ≤ ATTN_BUDGET_BYTES
# 512MB keeps us safe on 8GB machines with headroom for hidden states + OS.
ATTN_BUDGET_BYTES = 512 * 1024 * 1024
ATTN_HEADS = 12
MAX_BATCH = 256
# Window size. The model's own declared input limit is 8,192 tokens
# (nomic-embed-text-v1.5: sentence_bert_config.json max_seq_length 8192,
# tokenizer_config.json model_max_length 8192, config.json n_positions 8192;
# max_trained_positions is 2048). A text longer than one window is
# tiled into several windows; none of it is dropped. The window is a declared,
# adjustable value: FLEX_EMBED_WINDOW_TOKENS, default the model's trained
# length, never above the declared limit. (One 8,192-token window measured
# ~9.7 GB resident and 35 s on CPU; a 2,048-token window ~1.5 GB and 5 s.)
MODEL_MAX_TOKENS = 8192
DEFAULT_WINDOW_TOKENS = 2048


def window_tokens_setting() -> int:
    """The declared window size in tokens, within the model's declared limit."""
    raw = os.environ.get("FLEX_EMBED_WINDOW_TOKENS")
    if raw is None or not raw.strip():
        return DEFAULT_WINDOW_TOKENS
    value = int(raw)
    if not 8 <= value <= MODEL_MAX_TOKENS:
        raise ValueError(
            f"FLEX_EMBED_WINDOW_TOKENS={value} is outside 8..{MODEL_MAX_TOKENS}, "
            "the embedding model's declared input limit"
        )
    return value


def _safe_batch_size(seq_len: int) -> int:
    """Max batch size that keeps attention intermediates under budget."""
    if seq_len <= 0:
        return MAX_BATCH
    max_bs = ATTN_BUDGET_BYTES // (ATTN_HEADS * seq_len * seq_len * 4)
    return max(1, min(max_bs, MAX_BATCH))


def _get_onnxruntime():
    global _ort
    if _ort is None:
        import onnxruntime as ort
        _ort = ort
    return _ort


def has_gpu() -> bool:
    """Return True if CUDAExecutionProvider is available."""
    try:
        ort = _get_onnxruntime()
        return "CUDAExecutionProvider" in ort.get_available_providers()
    except Exception:
        return False


def _get_tokenizer():
    global _tokenizer
    if _tokenizer is None:
        from tokenizers import Tokenizer
        _tokenizer = Tokenizer.from_file(str(_resolve_tokenizer_path()))
    return _tokenizer


class ONNXEmbedder:
    """ONNX-based sentence embedder compatible with sentence-transformers API."""

    def __init__(self, model_path: Path = None, tokenizer_path: Path = None,
                 window_tokens: Optional[int] = None):
        self.model_path = model_path or _resolve_model_path()
        self.window_tokens = int(window_tokens) if window_tokens else window_tokens_setting()
        # An explicit tokenizer_path is used for non-default (registered) models
        # whose WordPiece/BPE vocab differs from the installed default. None uses
        # the tokenizer fetched alongside the pinned model by `flex init`.
        self._tokenizer_path = tokenizer_path
        self._session = None
        self._tokenizer = None

    @property
    def session(self):
        if self._session is None:
            ort = _get_onnxruntime()
            opts = ort.SessionOptions()
            # ORT_ENABLE_EXTENDED (not ALL): ALL's SimplifiedLayerNormFusion pass
            # crashes on the Nomic fp16 ONNX export (references a cast node an
            # earlier fusion already removed). EXTENDED keeps the safe fusions
            # (QKV attention, GELU, most layer-norm) and loads BOTH the int8 and
            # fp16 models cleanly. Negligible perf delta on this model.
            opts.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_EXTENDED
            # Thread pool size is configurable via FLEX_ONNX_THREADS.
            # Default 4 keeps the always-on worker a quiet background citizen
            # (0 = all cores spawns 50+ threads that spin-wait ~20% CPU idle).
            # Bulk paths (flex init, backfill, cold catch-up) raise it — or set
            # 0 for all physical cores. Measured ~1.4x on real long chunks
            # (4->12 threads; flat beyond ~12 — long sequences cap it). GPU is
            # NOT faster on real data; sequence length is the wall, not matmul.
            opts.intra_op_num_threads = int(os.environ.get("FLEX_ONNX_THREADS", "4"))
            opts.inter_op_num_threads = 1
            # Disable thread spin-wait to prevent idle CPU burn in daemon mode
            opts.add_session_config_entry("session.intra_op.allow_spinning", "0")
            # Prefer CUDA if available, fall back to CPU transparently
            available = ort.get_available_providers()
            providers = (
                ["CUDAExecutionProvider", "CPUExecutionProvider"]
                if "CUDAExecutionProvider" in available
                else ["CPUExecutionProvider"]
            )
            self._session = ort.InferenceSession(
                str(self.model_path),
                sess_options=opts,
                providers=providers,
            )
        return self._session

    @property
    def tokenizer(self):
        if self._tokenizer is None:
            if self._tokenizer_path is not None:
                from tokenizers import Tokenizer
                self._tokenizer = Tokenizer.from_file(str(self._tokenizer_path))
            else:
                self._tokenizer = _get_tokenizer()
        return self._tokenizer

    def _run_windows(self, windows: list, normalize: bool) -> np.ndarray:
        """Run inference on one pre-sorted batch of token-id windows.

        Each window is a complete id sequence ([CLS] ... [SEP]); padding is
        done here so no tokenizer state (truncation, padding) is shared.
        """
        longest = max(len(w) for w in windows)
        input_ids = np.zeros((len(windows), longest), dtype=np.int64)
        attention_mask = np.zeros((len(windows), longest), dtype=np.int64)
        for row, ids in enumerate(windows):
            input_ids[row, :len(ids)] = ids
            attention_mask[row, :len(ids)] = 1

        feed = {"input_ids": input_ids, "attention_mask": attention_mask}
        # token_type_ids is optional — only send if the model expects it
        if any(i.name == "token_type_ids" for i in self.session.get_inputs()):
            feed["token_type_ids"] = np.zeros_like(input_ids)
        outputs = self.session.run(None, feed)

        # Mean pooling
        last_hidden = outputs[0]
        mask_expanded = np.expand_dims(attention_mask, -1).astype(np.float32)
        sum_embeddings = np.sum(last_hidden * mask_expanded, axis=1)
        sum_mask = np.sum(mask_expanded, axis=1)
        embeddings = sum_embeddings / np.maximum(sum_mask, 1e-9)

        if normalize:
            norms = np.linalg.norm(embeddings, axis=1, keepdims=True)
            embeddings = embeddings / np.maximum(norms, 1e-9)

        return embeddings

    def split_windows(self, text: str, prefix: str = '',
                     window_tokens: Optional[int] = None) -> list:
        """Split one text into token-id windows covering every token of it.

        Nothing is cut: the text is tokenized whole and tiled into consecutive,
        non-overlapping windows of at most ``self.window_tokens`` ids each,
        including [CLS], [SEP] and the task prefix, which every window repeats
        so each is a valid input on its own. A text that fits is one window.
        ``window_tokens`` is the cell's declared window (``_meta``
        ``vec:window_tokens``); unset, the embedder's own.
        """
        tok = self.tokenizer
        tok.no_truncation()
        tok.no_padding()
        body = tok.encode(text)
        ids = list(body.ids)
        cls_id, sep_id = ids[0], ids[-1]
        inner = ids[1:-1]
        lead = list(tok.encode(prefix, add_special_tokens=False).ids) if prefix else []
        window = int(window_tokens) if window_tokens else self.window_tokens
        room = window - 2 - len(lead)
        if room < 1:
            raise ValueError(
                f"window_tokens={window} leaves no room after the prefix"
            )
        pieces = [inner[i:i + room] for i in range(0, len(inner), room)] or [[]]
        return [[cls_id] + lead + piece + [sep_id] for piece in pieces]

    def encode(
        self,
        sentences: Union[str, List[str]],
        batch_size: int = 32,
        normalize: bool = True,
        prefix: str = 'search_document: ',
        show_progress_bar: bool = False,  # noqa: ARG002 — sentence-transformers API compat
        matryoshka_dim: Optional[int] = None,
        return_windows: bool = False,
        window_tokens: Optional[int] = None,
        between_batches=None,
        window_range=None,
    ):
        """
        Encode sentences to embeddings with adaptive batching.

        Every text is embedded whole. Texts longer than the window are tiled
        into token windows, each embedded on its own; the returned vector for
        a text is the token-weighted mean of its window vectors, renormalised
        (identical to the single vector when the text fits one window).

        Sorts windows by length so short ones batch together (fast) and long
        ones get smaller batches (safe). Attention memory stays under 512MB
        regardless of input mix. Results returned in original order.

        Args:
            sentences: Single sentence or list of sentences
            batch_size: Max batch size hint (actual size may be smaller for long texts)
            normalize: Whether to L2-normalize embeddings
            prefix: Task prefix for Nomic (default 'search_document: ' for indexing,
                    use 'search_query: ' for retrieval). Empty string for no prefix.
            show_progress_bar: Ignored. Exists for sentence-transformers API compatibility.
            matryoshka_dim: Truncate output to this many dimensions (Matryoshka).
                    Defaults to STORE_DIM (128). Set to 768 for full embeddings.
                    Re-normalizes after truncation so cosine similarity remains valid.
            return_windows: Also return every window's vector, as
                    ``(pooled, windows)`` where ``windows[i]`` has shape
                    ``(k_i, matryoshka_dim)``.
            window_range: ``(start, count)``, for one text: embed only those of
                    its windows and return ``(vectors, weights, total)``. All of
                    them, pooled by ``pool_windows``, are the text's own vector,
                    so a very long text can be embedded over several calls.

        Returns:
            numpy array of shape (n_sentences, matryoshka_dim), or with
            return_windows the pair described above.
        """
        if matryoshka_dim is None:
            matryoshka_dim = STORE_DIM
        if isinstance(sentences, str):
            sentences = [sentences]

        n = len(sentences)
        if n == 0:
            empty = np.empty((0, 768), dtype=np.float32)
            return (empty, []) if return_windows else empty

        all_windows = []   # flat list of id sequences
        owner = []         # text index of each window
        for index, sentence in enumerate(sentences):
            for window in self.split_windows(sentence, prefix, window_tokens):
                all_windows.append(window)
                owner.append(index)
        if window_range is not None:
            if n != 1:
                raise ValueError("window_range takes one text")
            every, (start, count) = len(all_windows), window_range
            all_windows = all_windows[start:start + count]
            if not all_windows:
                raise ValueError(f"no window at {start}: the text has {every}")
        lengths = [len(w) for w in all_windows]

        # Sort by length: short windows first, long windows last
        total = len(all_windows)
        order = np.argsort(lengths, kind="stable")
        sorted_windows = [all_windows[i] for i in order]
        sorted_lengths = [lengths[i] for i in order]

        all_embeddings = []
        i = 0
        while i < total:
            # Adaptive batch size from longest window in this slice
            max_seq = sorted_lengths[min(i + batch_size - 1, total - 1)]
            safe_bs = min(batch_size, _safe_batch_size(max_seq))
            end = min(i + safe_bs, total)
            all_embeddings.append(self._run_windows(sorted_windows[i:end], normalize))
            i = end
            # The owner of the model may let a waiting query in between batches.
            if between_batches is not None and i < total:
                between_batches()

        stacked = np.vstack(all_embeddings)

        # Unsort back to original order
        result = np.empty_like(stacked)
        result[order] = stacked

        # Matryoshka truncation: slice to target dim and re-normalize
        if matryoshka_dim and matryoshka_dim < result.shape[1]:
            result = result[:, :matryoshka_dim].copy()
            if normalize:
                norms = np.linalg.norm(result, axis=1, keepdims=True)
                norms = np.where(norms < 1e-9, 1.0, norms)
                result = result / norms

        if window_range is not None:
            return result, lengths, every

        groups = [[] for _ in range(n)]
        for row, text_index in enumerate(owner):
            groups[text_index].append(row)
        pooled = np.empty((n, result.shape[1]), dtype=result.dtype)
        windows = []
        for text_index, rows in enumerate(groups):
            vectors = result[rows]
            windows.append(vectors)
            if len(rows) == 1:
                pooled[text_index] = vectors[0]
                continue
            pooled[text_index] = pool_windows(vectors, [lengths[r] for r in rows], normalize)

        return (pooled, windows) if return_windows else pooled



def pool_windows(vectors: np.ndarray, weights: list, normalize: bool = True) -> np.ndarray:
    """A text's vector: the token-weighted mean of its windows' vectors."""
    weights = np.array(weights, dtype=np.float32)
    mean = (vectors * weights[:, None]).sum(axis=0) / weights.sum()
    return mean / max(float(np.linalg.norm(mean)), 1e-9) if normalize else mean


# Singleton
_model = None


def get_model() -> ONNXEmbedder:
    """Get singleton ONNX embedder instance."""
    global _model
    if _model is None:
        _model = ONNXEmbedder()
    return _model


def encode(sentences: Union[str, List[str]], prefix: str = 'search_document: ', **kwargs) -> np.ndarray:
    """Convenience function to encode sentences."""
    return get_model().encode(sentences, prefix=prefix, **kwargs)
