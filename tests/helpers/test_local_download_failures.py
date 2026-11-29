"""A failed local download is unavailable evidence, including under another raster."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_bounds
from shapely.geometry import Point, box

from openforis_whisp import local_stats as local, risk


class Collection:
    def __init__(self, ids):
        self.ids = ids

    def size(self):
        return SimpleNamespace(getInfo=lambda: len(self.ids))

    def toList(self, count):
        return SimpleNamespace(get=lambda index: self.ids[index])

    def aggregate_array(self, column):
        return SimpleNamespace(getInfo=lambda: self.ids)


def prepare(
    monkeypatch, tmp_path, layout="outside", failed=("2",), workers=1, unit="ha"
):
    healthy = box(0, 0, 0.001, 0.001)
    missing = {
        "outside": box(0.01, 0, 0.011, 0.001),
        "overlap": box(0.0005, 0, 0.0015, 0.001),
        "inside": box(0.0002, 0.0002, 0.0008, 0.0008),
        "point": Point(0.0005, 0.0005),
    }[layout]
    geometries = [healthy, missing, box(0.02, 0, 0.021, 0.001)]
    path = tmp_path / "plots.geojson"
    gpd.GeoDataFrame(
        {"id": ["duplicate", "duplicate", "last"]}, geometry=geometries, crs="EPSG:4326"
    ).to_file(path, driver="GeoJSON")
    bands = ["Area", "EUFO_2020", "In_waterbody"]
    image = SimpleNamespace(bandNames=lambda: SimpleNamespace(getInfo=lambda: bands))
    monkeypatch.setattr(local, "validate_ee_endpoint", lambda *a, **k: None)
    monkeypatch.setattr(
        local,
        "convert_geojson_to_ee_bbox_obscured",
        lambda *a, **k: Collection(["1", "2", "3", "random_1000"]),
    )
    monkeypatch.setattr(local.ee, "Feature", lambda value: value)

    def download(ee_feature, output_dir, **kwargs):
        # Write a partial tile even on failure: scanning this folder would include it.
        raster = output_dir / f"feature_{ee_feature}_tile_0.tif"
        index = int(ee_feature) - 1 if not ee_feature.startswith("random_") else 0
        geometry = geometries[index]
        bounds = geometry.bounds if geometry.geom_type != "Point" else healthy.bounds
        with rasterio.open(
            raster,
            "w",
            driver="GTiff",
            width=10,
            height=10,
            count=3,
            dtype="float32",
            crs="EPSG:4326",
            transform=from_bounds(*bounds, 10, 10),
        ) as dst:
            dst.write(np.full((3, 10, 10), 100, dtype="float32"))
            dst.descriptions = tuple(bands)
        if ee_feature in failed or ee_feature.startswith("random_"):
            return None
        return [raster]

    monkeypatch.setattr(local, "download_geotiff_for_feature", download)
    mosaic = Mock(wraps=local._create_vrt)
    monkeypatch.setattr(local, "_create_vrt", mosaic)
    extract = Mock(wraps=local.exact_extract_in_chunks_parallel)
    monkeypatch.setattr(local, "exact_extract_in_chunks_parallel", extract)
    options = dict(
        input_geojson_filepath=str(path),
        output_dir=str(tmp_path / "downloads"),
        image=image,
        include_context_bands=False,
        max_download_workers=workers,
        max_extract_workers=1,
        external_id_column="id",
        unit_type=unit,
        verbose=False,
    )
    return options, mosaic, extract


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("layout", ["outside", "overlap", "inside", "point"])
@pytest.mark.parametrize("unit", ["ha", "percent"])
def test_partial_download_preserves_rows_and_marks_missing_evidence(
    monkeypatch, tmp_path, workers, layout, unit
):
    options, mosaic, _ = prepare(
        monkeypatch, tmp_path, layout, workers=workers, unit=unit
    )
    result = local.whisp_stats_local(**options)
    assert result["plotId"].tolist() == ["1", "2", "3"]
    assert result["external_id"].tolist() == ["duplicate", "duplicate", "last"]
    assert result["Geometry_type"].iloc[1] == (
        "Point" if layout == "point" else "Polygon"
    )
    assert result["Area"].iloc[0] > 0
    assert result["EUFO_2020"].iloc[0] > 0
    for column in [
        "Area",
        "EUFO_2020",
        "In_waterbody",
        "Country",
        "ProducerCountry",
        "Admin_Level_1",
    ]:
        assert pd.isna(result[column].iloc[1]), column
    metas = result["whisp_processing_metadata"].tolist()
    assert metas[1]["local_download_failed"] is True
    assert "local_download_failed" not in metas[0]
    assert metas[0] is not metas[1] and metas[0] is not metas[2]
    accepted = [str(path) for path in mosaic.call_args.args[0]]
    assert len(accepted) == 2
    assert all("feature_2_" not in path and "random_" not in path for path in accepted)
    assert not list((tmp_path / "downloads").glob("whisp_run_*"))

    assessed = risk.whisp_risk(result)
    assert (
        assessed.loc[1, ["risk_pcrop", "risk_acrop", "risk_timber"]].tolist()
        == ["more_info_needed"] * 3
    )
    assert assessed.filter(regex="^Ind_").iloc[1].isna().all()
    # Both reruns and string metadata loaded from CSV retain the protection.
    assessed["whisp_processing_metadata"] = assessed["whisp_processing_metadata"].map(
        json.dumps
    )
    again = risk.whisp_risk(assessed)
    assert (
        again.loc[1, ["risk_pcrop", "risk_acrop", "risk_timber"]].tolist()
        == ["more_info_needed"] * 3
    )


def test_no_successful_original_download_raises_before_extraction(
    monkeypatch, tmp_path
):
    options, mosaic, extract = prepare(monkeypatch, tmp_path, failed=("1", "2", "3"))
    with pytest.raises(RuntimeError, match="No GeoTIFF"):
        local.whisp_stats_local(**options)
    mosaic.assert_not_called()
    extract.assert_not_called()


def test_decoy_failure_does_not_mark_successful_plots(monkeypatch, tmp_path):
    options, _, _ = prepare(monkeypatch, tmp_path, failed=())
    result = local.whisp_stats_local(**options)
    assert result["EUFO_2020"].notna().all()
    assert all(
        "local_download_failed" not in meta
        for meta in result["whisp_processing_metadata"]
    )


def test_public_downloader_still_reports_incomplete_downloads(monkeypatch, tmp_path):
    prepare(monkeypatch, tmp_path)
    with pytest.raises(RuntimeError, match="Failed feature IDs: 2"):
        local.download_geotiffs_for_feature_collection(
            Collection(["1", "2", "3"]), None, tmp_path
        )


def test_risk_protection_survives_csv_and_geojson_round_trips(monkeypatch, tmp_path):
    from openforis_whisp.data_conversion import convert_df_to_geojson

    options, _, _ = prepare(monkeypatch, tmp_path)
    assessed = risk.whisp_risk(local.whisp_stats_local(**options))
    csv = tmp_path / "results.csv"
    assessed.to_csv(csv, index=False)
    geojson = tmp_path / "results.geojson"
    convert_df_to_geojson(assessed, str(geojson))
    loaded_geojson = pd.DataFrame(
        [
            feature["properties"]
            for feature in json.loads(geojson.read_text())["features"]
        ]
    )
    for loaded in [pd.read_csv(csv), loaded_geojson]:
        assert len(loaded) == 3
        rerun = risk.whisp_risk(loaded)
        assert (
            rerun.loc[1, ["risk_pcrop", "risk_acrop", "risk_timber"]].tolist()
            == ["more_info_needed"] * 3
        )
        assert rerun.filter(regex="^Ind_").iloc[1].isna().all()


def test_parallel_failure_collects_the_other_download_in_flight(monkeypatch, tmp_path):
    import threading

    prepare(monkeypatch, tmp_path)
    started = threading.Event()
    failed = threading.Event()

    def download(ee_feature, **kwargs):
        if ee_feature == "1":
            started.set()
            assert failed.wait(3)
            return tmp_path / "complete.tif"
        assert started.wait(3)
        failed.set()
        return None

    monkeypatch.setattr(local, "download_geotiff_for_feature", download)
    paths, missing = local._download_geotiffs_for_feature_collection(
        Collection(["1", "2"]), None, tmp_path, max_workers=2
    )
    assert paths == [tmp_path / "complete.tif"]
    assert missing == ["2"]


def test_exception_in_download_is_recorded_but_cancellation_propagates(
    monkeypatch, tmp_path
):
    prepare(monkeypatch, tmp_path)
    monkeypatch.setattr(
        local, "download_geotiff_for_feature", Mock(side_effect=OSError("network"))
    )
    paths, failed = local._download_geotiffs_for_feature_collection(
        Collection(["1"]), None, tmp_path
    )
    assert paths == [] and failed == ["1"]
    monkeypatch.setattr(
        local, "download_geotiff_for_feature", Mock(side_effect=KeyboardInterrupt)
    )
    with pytest.raises(KeyboardInterrupt):
        local._download_geotiffs_for_feature_collection(
            Collection(["1"]), None, tmp_path
        )


def test_retained_run_files_are_not_removed(monkeypatch, tmp_path):
    options, _, _ = prepare(monkeypatch, tmp_path)
    result = local.whisp_stats_local(**options, cleanup_files=False)
    assert len(result) == 3
    assert list((tmp_path / "downloads").glob("whisp_run_*/*.tif"))


def test_a_missing_tile_fails_the_entire_feature(monkeypatch, tmp_path):
    geometry = SimpleNamespace(
        bounds=lambda: SimpleNamespace(
            getInfo=lambda: {
                "type": "Polygon",
                "coordinates": [[[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]],
            }
        )
    )
    feature = SimpleNamespace(
        get=lambda name: SimpleNamespace(getInfo=lambda: "2"), geometry=lambda: geometry
    )
    monkeypatch.setattr(local, "_estimate_tiles_needed", lambda *a, **k: 2)
    monkeypatch.setattr(
        local, "calculate_max_tile_size_degrees", lambda *a, **k: (1, 1)
    )
    monkeypatch.setattr(local, "split_bbox_into_tiles", lambda *a: [[], []])
    monkeypatch.setattr(local.ee.Geometry, "Polygon", lambda *a: None)
    tile = tmp_path / "complete_tile.tif"
    tile.touch()
    monkeypatch.setattr(local, "_download_single_tile", Mock(side_effect=[tile, None]))
    assert local.download_geotiff_for_feature(feature, None, tmp_path) is None
    assert tile.exists()


def test_successful_plot_values_match_a_run_without_failures(monkeypatch, tmp_path):
    options, _, _ = prepare(monkeypatch, tmp_path, failed=())
    control = local.whisp_stats_local(**options)
    options, _, _ = prepare(monkeypatch, tmp_path)
    partial = local.whisp_stats_local(**options)
    pd.testing.assert_frame_equal(
        control.loc[[0, 2]].drop(columns="whisp_processing_metadata"),
        partial.loc[[0, 2]].drop(columns="whisp_processing_metadata"),
        check_dtype=False,
    )


def test_failure_metadata_stays_with_the_plot_when_rows_are_sorted(
    monkeypatch, tmp_path
):
    options, _, _ = prepare(monkeypatch, tmp_path, layout="point")
    result = local.whisp_stats_local(**options, sort_column="Geometry_type")
    for _, row in result.iterrows():
        assert row["whisp_processing_metadata"].get("local_download_failed", False) == (
            row["plotId"] == "2"
        )


def test_successful_decoys_do_not_rescue_a_run_with_no_original_data(
    monkeypatch, tmp_path
):
    options, _, extract = prepare(monkeypatch, tmp_path, failed=("1", "2", "3"))
    download = local.download_geotiff_for_feature

    def with_successful_decoy(ee_feature, **kwargs):
        if ee_feature.startswith("random_"):
            path = kwargs["output_dir"] / "feature_random_1000.tif"
            path.touch()
            return path
        return download(ee_feature=ee_feature, **kwargs)

    monkeypatch.setattr(local, "download_geotiff_for_feature", with_successful_decoy)
    with pytest.raises(RuntimeError, match="No GeoTIFF"):
        local.whisp_stats_local(**options)
    extract.assert_not_called()
