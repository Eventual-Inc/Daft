from __future__ import annotations

import pytest

pytest.importorskip("transformers")
pytest.importorskip("torch")
pytest.importorskip("PIL")


import time

import numpy as np
import torch
from PIL import Image
from transformers import (
    AutoModel,
    AutoProcessor,
    BitImageProcessor,
    CLIPConfig,
    CLIPImageProcessor,
    CLIPModel,
    Dinov2Config,
    Dinov2Model,
    ViTConfig,
    ViTImageProcessor,
    ViTModel,
)
from transformers.modeling_outputs import BaseModelOutput, BaseModelOutputWithPooling

import daft
from daft.ai.protocols import ImageEmbedderDescriptor
from daft.ai.transformers.protocols.image_embedder import _pool_image_embeddings
from daft.ai.transformers.provider import TransformersProvider
from daft.ai.typing import EmbeddingDimensions
from daft.datatype import DataType
from daft.functions import embed_image
from tests.benchmarks.conftest import IS_CI


def test_transformers_image_embedder_default():
    provider = TransformersProvider()
    descriptor = provider.get_image_embedder()
    assert isinstance(descriptor, ImageEmbedderDescriptor)
    assert descriptor.get_provider() == "transformers"
    assert descriptor.get_model() == "openai/clip-vit-base-patch32"
    assert descriptor.get_dimensions() == EmbeddingDimensions(512, dtype=DataType.float32())


@pytest.mark.parametrize(
    "model_name, dimensions, run_model_in_ci",
    [
        ("openai/clip-vit-base-patch32", 512, True),
        ("openai/clip-vit-large-patch14", 768, False),
        ("openai/clip-vit-base-patch16", 512, True),
        ("openai/clip-vit-large-patch14-336", 768, False),
        # Plain vision backbone without `get_image_features`.
        ("facebook/dinov2-small", 384, False),
    ],
)
def test_transformers_image_embedder_other(model_name, dimensions, run_model_in_ci):
    mock_options = {"arg1": "val1", "arg2": "val2"}

    provider = TransformersProvider()
    descriptor = provider.get_image_embedder(model_name, **mock_options)
    assert isinstance(descriptor, ImageEmbedderDescriptor)
    assert descriptor.get_provider() == "transformers"
    assert descriptor.get_model() == model_name
    assert descriptor.get_options() == mock_options

    if not IS_CI or run_model_in_ci:
        retry_delay = 5  # seconds
        max_retries = 5

        # retry instantiation because Hugging Face is flaky
        for attempt in range(max_retries):
            try:
                embedder = descriptor.instantiate()
            except OSError as e:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                else:
                    raise e
            else:
                break

        # Test with a variety of image sizes and shapes that should be preprocessed correctly.
        # TODO(desmond): This doesn't work with greyscale images. I wonder if we should require users to cast
        # to RGB or if we want to handle this automagically.
        test_image1 = np.random.randint(0, 255, (100, 100, 3), dtype=np.uint8)
        test_image2 = np.random.randint(0, 255, (500, 10, 3), dtype=np.uint8)
        # test_image3 = np.random.randint(0, 255, (100, 100, 1), dtype=np.uint8)
        test_images = [test_image1, test_image2] * 8

        embeddings = embedder.embed_image(test_images)
        assert len(embeddings) == 16
        assert len(embeddings[0]) == dimensions
    else:
        assert descriptor.get_dimensions() == EmbeddingDimensions(dimensions, dtype=DataType.float32())


# Tiny random-weight models, so the tests below run without downloading from the Hugging Face Hub.
_TINY_VISION_CONFIG = dict(
    hidden_size=32, num_hidden_layers=2, num_attention_heads=2, intermediate_size=37, image_size=32, patch_size=8
)
_TINY_IMAGE_SIZE = {"height": 32, "width": 32}


def _save_tiny_model(arch: str, path: str) -> int:
    """Saves a tiny model and its image processor to `path` and returns the expected embedding size."""
    if arch == "dinov2":
        model = Dinov2Model(Dinov2Config(**_TINY_VISION_CONFIG))
        processor = BitImageProcessor(size={"shortest_edge": 32}, crop_size=_TINY_IMAGE_SIZE)
        dim = _TINY_VISION_CONFIG["hidden_size"]
    elif arch == "vit":
        model = ViTModel(ViTConfig(**_TINY_VISION_CONFIG))
        processor = ViTImageProcessor(size=_TINY_IMAGE_SIZE)
        dim = _TINY_VISION_CONFIG["hidden_size"]
    elif arch == "clip":
        text_config = dict(hidden_size=32, num_hidden_layers=2, num_attention_heads=2, intermediate_size=37)
        model = CLIPModel(CLIPConfig(vision_config=_TINY_VISION_CONFIG, text_config=text_config, projection_dim=24))
        processor = CLIPImageProcessor(size={"shortest_edge": 32}, crop_size=_TINY_IMAGE_SIZE)
        dim = 24
    else:
        raise ValueError(arch)
    model.save_pretrained(path)
    processor.save_pretrained(path)
    return dim


@pytest.mark.parametrize("arch", ["dinov2", "vit", "clip"])
def test_transformers_image_embedder_local_model_dataframe(arch, tmp_path):
    model_path = str(tmp_path / arch)
    dim = _save_tiny_model(arch, model_path)

    descriptor = TransformersProvider().get_image_embedder(model_path)
    assert descriptor.get_dimensions() == EmbeddingDimensions(dim, dtype=DataType.float32())

    rng = np.random.default_rng(0)
    images = [rng.integers(0, 255, (h, w, 3), dtype=np.uint8) for h, w in [(64, 64), (40, 100), (100, 20)]]
    df = daft.from_pydict({"image": images}).with_column("image", daft.col("image").cast(DataType.image("RGB")))
    df = df.with_column("embedding", embed_image(daft.col("image"), provider="transformers", model=model_path))
    actual = np.array(df.to_pydict()["embedding"])
    assert actual.shape == (len(images), dim)

    # Reference: CLIP-style models embed through `get_image_features`, backbones through their pooled forward output.
    model = AutoModel.from_pretrained(model_path).eval()
    processor = AutoProcessor.from_pretrained(model_path, use_fast=True)
    pixel_values = processor(images=[Image.fromarray(image) for image in images], return_tensors="pt")["pixel_values"]
    with torch.inference_mode():
        if arch == "clip":
            output = model.get_image_features(pixel_values)
            expected = output if isinstance(output, torch.Tensor) else output.pooler_output
        else:
            expected = model(pixel_values=pixel_values).pooler_output
    np.testing.assert_allclose(actual, expected.numpy(), rtol=1e-4, atol=1e-5)


def test_pool_image_embeddings_tensor():
    tensor = torch.randn(2, 8)
    assert _pool_image_embeddings(tensor) is tensor


def test_pool_image_embeddings_prefers_pooler_output():
    pooled = torch.randn(2, 8)
    output = BaseModelOutputWithPooling(last_hidden_state=torch.randn(2, 5, 8), pooler_output=pooled)
    assert _pool_image_embeddings(output) is pooled


@pytest.mark.parametrize(
    "output_cls, kwargs",
    [
        (BaseModelOutputWithPooling, {"pooler_output": None}),
        (BaseModelOutput, {}),
    ],
)
def test_pool_image_embeddings_falls_back_to_cls_token(output_cls, kwargs):
    last_hidden_state = torch.randn(2, 5, 8)
    output = output_cls(last_hidden_state=last_hidden_state, **kwargs)
    assert torch.equal(_pool_image_embeddings(output), last_hidden_state[:, 0])


@pytest.mark.parametrize(
    "output",
    [
        pytest.param(torch.randn(2, 5, 8), id="3d-tensor"),
        pytest.param(BaseModelOutputWithPooling(pooler_output=torch.randn(2, 8, 1, 1)), id="4d-pooler-output"),
        pytest.param(BaseModelOutput(last_hidden_state=torch.randn(2, 8, 4, 4)), id="spatial-feature-map"),
        pytest.param(BaseModelOutput(last_hidden_state=None), id="no-usable-field"),
        pytest.param(object(), id="unknown-type"),
    ],
)
def test_pool_image_embeddings_rejects_unsupported_output(output):
    with pytest.raises(TypeError, match="image embeddings"):
        _pool_image_embeddings(output)
