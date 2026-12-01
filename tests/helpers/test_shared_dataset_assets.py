"""Shared asset references stay lazy and leave the dataset expressions unchanged."""

import runpy
from collections import Counter
from unittest.mock import Mock

import ee
import pytest

from openforis_whisp import datasets


HANSEN = "UMD/hansen/global_forest_change_2025_v1_13"
SHARED_ASSETS = {
    HANSEN,
    "projects/mapbiomas-public/assets/brazil/lulc/collection10/mapbiomas_brazil_collection10_integration_v1",
    "projects/ee-whisp/assets/NBR/terraclass_amz_2020",
    "projects/ee-whisp/assets/NBR/terraclass_cer_2020",
}
BUILD_OPTIONS = [
    {},
    {"national_codes": ["br"]},
    {"national_codes": ["br"], "include_context_bands": False},
    {"national_codes": ["br", "co", "ci", "cm"]},
]


@pytest.fixture(autouse=True)
def empty_shared_images(monkeypatch):
    monkeypatch.setattr(datasets, "_SHARED_IMAGES", {})


def test_import_does_not_construct_images(monkeypatch):
    image = Mock(side_effect=AssertionError("Image constructed during import"))
    monkeypatch.setattr(ee, "Image", image)

    namespace = runpy.run_path(datasets.__file__)

    assert namespace["_SHARED_IMAGES"] == {}
    image.assert_not_called()


@pytest.mark.parametrize("options", BUILD_OPTIONS)
def test_combining_reuses_only_the_requested_assets_without_requests(
    monkeypatch, options
):
    calls = Counter()
    original_init = ee.Image.__init__

    def recording_init(self, *args, **kwargs):
        asset = args[0] if args else kwargs.get("args")
        if isinstance(asset, str) and asset in SHARED_ASSETS:
            calls[asset] += 1
        original_init(self, *args, **kwargs)

    def unexpected_request(*args, **kwargs):
        pytest.fail("Building the image must not make an Earth Engine request")

    monkeypatch.setattr(ee.Image, "__init__", recording_init)
    monkeypatch.setattr(ee.data, "_execute_cloud_call", unexpected_request)

    datasets.combine_datasets(**options)
    datasets.combine_datasets(**options)

    expected = SHARED_ASSETS if options.get("national_codes") else {HANSEN}
    assert calls == Counter({asset: 1 for asset in expected})
    assert set(datasets._SHARED_IMAGES) == expected
    assert datasets._get_shared_image not in datasets.list_functions(
        national_codes=options.get("national_codes")
    )


@pytest.mark.parametrize("options", BUILD_OPTIONS)
def test_reusing_assets_preserves_the_combined_expression(monkeypatch, options):
    cached = datasets.combine_datasets(**options).serialize()

    monkeypatch.setattr(datasets, "_get_shared_image", ee.Image)
    uncached = datasets.combine_datasets(**options).serialize()

    assert cached == uncached


def test_constructor_failure_is_not_cached(monkeypatch):
    error = ee.EEException("Image construction failed")
    image = object()
    constructor = Mock(side_effect=[error, image])
    monkeypatch.setattr(ee, "Image", constructor)

    with pytest.raises(ee.EEException) as caught:
        datasets._get_shared_image(HANSEN)

    assert caught.value is error
    assert HANSEN not in datasets._SHARED_IMAGES
    assert datasets._get_shared_image(HANSEN) is image
    assert datasets._get_shared_image(HANSEN) is image
    assert constructor.call_count == 2
