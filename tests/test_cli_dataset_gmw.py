import asyncio
import json
import tarfile
from collections.abc import Callable
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import numpy as np
import pytest
import rasterio
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from csdr.cli_dataset_gmw import _get_datetimes, _resolve_year, run_extract_gmw
from csdr.utils import CSDRException


def _make_tif_bytes() -> bytes:
    data = np.ones((2, 2), dtype="uint8")
    transform = from_origin(0, 2, 1, 1)
    with MemoryFile() as memfile:
        with memfile.open(
            driver="GTiff",
            height=2,
            width=2,
            count=1,
            dtype="uint8",
            crs="EPSG:4326",
            transform=transform,
        ) as dataset:
            dataset.write(data, 1)
        return memfile.read()


def _write_zip(archive_path: Path, members: list[tuple[str, bytes]]) -> None:
    with ZipFile(archive_path, "w") as zf:
        for name, data in members:
            zf.writestr(name, data)


def _write_tar_gz(archive_path: Path, members: list[tuple[str, bytes]]) -> None:
    with tarfile.open(archive_path, "w:gz") as tf:
        for name, data in members:
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tf.addfile(info, BytesIO(data))


@pytest.mark.parametrize(
    "archive_name,write_archive",
    [
        ("sample.zip", _write_zip),
        ("sample.tar.gz", _write_tar_gz),
    ],
)
def test_run_extract_gmw_writes_cog_and_stac_item(
    tmp_path: Path,
    archive_name: str,
    write_archive: Callable[[Path, list[tuple[str, bytes]]], None],
) -> None:
    member_name = "sample_v4.tif"
    write_archive(tmp_path / archive_name, [(member_name, _make_tif_bytes())])

    target_location = tmp_path / "target"

    asyncio.run(
        run_extract_gmw(
            source_location=str(tmp_path),
            source_zip_name=archive_name,
            target_location=str(target_location),
            overwrite=True,
            max_concurrent=4,
            year=2020,
        )
    )

    assert (target_location / member_name).exists()
    assert (target_location / "sample_v4.stac-item.json").exists()
    item = json.loads((target_location / "sample_v4.stac-item.json").read_text())

    assert item["type"] == "Feature"
    assert item["stac_version"] == "1.1.0"
    assert item["id"] == member_name
    assert item["collection"] == "gmw"
    assert {"rel": "collection", "href": "gmw", "type": "application/json"} in item[
        "links"
    ]

    assert item["bbox"] == [0.0, 0.0, 2.0, 2.0]
    assert item["geometry"]["type"] == "Polygon"
    assert item["geometry"]["coordinates"] == [
        [[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [0.0, 2.0], [0.0, 0.0]]
    ]

    properties = item["properties"]
    assert properties["datetime"] == "2020-07-02T00:00:00Z"
    assert properties["start_datetime"] == "2020-01-01T00:00:00.000000Z"
    assert properties["end_datetime"] == "2020-12-31T00:00:00.000000Z"
    assert properties["proj:epsg"] == 4326
    assert properties["proj:shape"] == [2, 2]

    assert any("projection" in ext for ext in item["stac_extensions"])
    assert any("raster" in ext for ext in item["stac_extensions"])

    assert list(item["assets"]) == ["mangrove"]
    asset = item["assets"]["mangrove"]
    assert asset["href"] == str(target_location.absolute() / member_name)
    assert asset["type"].startswith("image/tiff; application=geotiff")
    assert asset["raster:bands"][0]["data_type"] == "uint8"


@pytest.mark.parametrize(
    "archive_name,write_archive",
    [
        ("sample.zip", _write_zip),
        ("sample.tar.gz", _write_tar_gz),
    ],
)
def test_run_extract_gmw_skips_resource_forks_and_normalizes_dot_slash(
    tmp_path: Path,
    archive_name: str,
    write_archive: Callable[[Path, list[tuple[str, bytes]]], None],
) -> None:
    tif_bytes = _make_tif_bytes()
    write_archive(
        tmp_path / archive_name,
        [
            ("./dir/real_v4.tif", tif_bytes),
            # macOS AppleDouble resource-fork metadata, not a real GeoTIFF.
            ("./dir/._real_v4.tif", tif_bytes),
        ],
    )

    target_location = tmp_path / "target"

    asyncio.run(
        run_extract_gmw(
            source_location=str(tmp_path),
            source_zip_name=archive_name,
            target_location=str(target_location),
            overwrite=True,
            max_concurrent=4,
            year=2020,
        )
    )

    assert (target_location / "dir" / "real_v4.tif").exists()
    assert (target_location / "dir" / "real_v4.stac-item.json").exists()
    assert not (target_location / "dir" / "._real_v4.tif").exists()
    assert not (target_location / "dir" / "._real_v4.stac-item.json").exists()

    item = json.loads((target_location / "dir" / "real_v4.stac-item.json").read_text())

    assert item["type"] == "Feature"
    assert item["stac_version"] == "1.1.0"
    # The "./" prefix from the archive member name must not leak into the id or href.
    assert item["id"] == "dir/real_v4.tif"
    assert item["collection"] == "gmw"
    assert {"rel": "collection", "href": "gmw", "type": "application/json"} in item[
        "links"
    ]

    assert item["bbox"] == [0.0, 0.0, 2.0, 2.0]
    assert item["geometry"]["type"] == "Polygon"
    assert item["geometry"]["coordinates"] == [
        [[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [0.0, 2.0], [0.0, 0.0]]
    ]

    properties = item["properties"]
    assert properties["datetime"] == "2020-07-02T00:00:00Z"
    assert properties["start_datetime"] == "2020-01-01T00:00:00.000000Z"
    assert properties["end_datetime"] == "2020-12-31T00:00:00.000000Z"
    assert properties["proj:epsg"] == 4326
    assert properties["proj:shape"] == [2, 2]

    assert any("projection" in ext for ext in item["stac_extensions"])
    assert any("raster" in ext for ext in item["stac_extensions"])

    assert list(item["assets"]) == ["mangrove"]
    asset = item["assets"]["mangrove"]
    assert asset["href"] == str(target_location.absolute() / "dir" / "real_v4.tif")
    assert asset["type"].startswith("image/tiff; application=geotiff")
    assert asset["raster:bands"][0]["data_type"] == "uint8"


def test_resolve_year_prefers_explicit_year() -> None:
    assert _resolve_year("GMW_N00E000_1996_v3.tif", 2025) == 2025


def test_resolve_year_reads_year_from_v3_name() -> None:
    assert _resolve_year("GMW_N00E000_1996_v3.tif", None) == 1996


def test_resolve_year_raises_without_year() -> None:
    with pytest.raises(CSDRException):
        _resolve_year("sample_v4.tif", None)


def test_get_datetimes_covers_year() -> None:
    start, mid, end = _get_datetimes(2025)
    assert start == "2025-01-01T00:00:00.000000Z"
    assert mid.year == 2025 and mid.month == 7 and mid.day == 2
    assert end == "2025-12-31T00:00:00.000000Z"


def test_run_extract_gmw_writes_multiband_cog_band_interleaved(tmp_path: Path) -> None:
    member_name = "stack_v4112.tif"
    transform = from_origin(0, 2, 1, 1)
    with MemoryFile() as memfile:
        with memfile.open(
            driver="GTiff",
            height=2,
            width=2,
            count=3,
            dtype="uint8",
            crs="EPSG:4326",
            transform=transform,
            interleave="pixel",
        ) as dataset:
            for band in (1, 2, 3):
                dataset.write(np.full((2, 2), band, dtype="uint8"), band)
        source_bytes = memfile.read()
    _write_tar_gz(tmp_path / "sample.tar.gz", [(member_name, source_bytes)])
    target_location = tmp_path / "target"

    asyncio.run(
        run_extract_gmw(
            source_location=str(tmp_path),
            source_zip_name="sample.tar.gz",
            target_location=str(target_location),
            overwrite=True,
            max_concurrent=4,
            year=2025,
        )
    )

    # Band-interleaved, so reading one band doesn't decompress the others.
    with rasterio.open(target_location / member_name) as dataset:
        assert dataset.count == 3
        assert dataset.profile["interleave"] == "band"
        assert (dataset.read(3) == 3).all()

    item = json.loads((target_location / "stack_v4112.stac-item.json").read_text())
    assert list(item["assets"]) == ["mangrove"]
    assert len(item["assets"]["mangrove"]["raster:bands"]) == 3
