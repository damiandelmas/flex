"""ONNX embedding model — local inference, no PyTorch."""
from .embed import ONNXEmbedder, get_model, encode, MODEL_MAX_TOKENS, window_tokens_setting
