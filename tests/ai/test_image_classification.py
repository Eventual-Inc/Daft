from __future__ import annotations

from io import BytesIO
from unittest.mock import Mock

import pytest
from PIL import Image

from daft import Series
from daft.ai._expressions import _ImageClassificationExpression


@pytest.mark.parametrize("mode", ["L", "RGB"])
@pytest.mark.parametrize("size", [(3, 2), (3, 1), (1, 3)])
def test_classify_image_preserves_decoded_pixels(mode, size):
    original = Image.new(mode, size)
    original.putpixel((0, 0), 73 if mode == "L" else (12, 34, 56))
    buffer = BytesIO()
    original.save(buffer, format="PNG")
    images = Series.from_pylist([buffer.getvalue()]).image.decode(mode=mode)

    descriptor = Mock()
    classifier = descriptor.instantiate.return_value
    classifier.classify_image.return_value = ["cat"]
    classify = _ImageClassificationExpression(descriptor, ["cat", "dog"])

    assert classify(images) == ["cat"]
    (image,) = classifier.classify_image.call_args.args[0]
    assert image.mode == mode
    assert image.size == size
    assert image.tobytes() == original.tobytes()
