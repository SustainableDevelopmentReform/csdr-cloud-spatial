"""STAC rasters are loaded on their own grid, whatever their origin.

odc-geo's ``GeoBox.anchor`` mirrors the x offset of a grid (see
``csdr.utils.grid_snap_anchor``), and odc-stac snapped its automatic load
grid with it: a raster whose x origin is neither a whole nor a half pixel off
the CRS origin was read ``(1 - 2f)`` pixels east of its own cells. These tests
write synthetic GeoTIFFs with known origins, describe them as STAC items
(rio-stac), index them as stac-geoparquet (rustac) and read them through
``load_xarray_stacgeoparquet`` and ``_get_area_m2_from_stac_geoparquet``.
"""

from datetime import datetime
from pathlib import Path

import numpy as np
import pytest
import rasterio
from affine import Affine
from odc.geo.geobox import AnchorEnum, GeoBox
from odc.geo.geom import Geometry
from pystac import Item, ItemCollection
from rasterio.transform import from_origin
from rio_stac import create_stac_item
from rustac import search_sync, write_sync
from shapely.geometry import box

from csdr.products import _get_area_m2_from_stac_geoparquet
from csdr.utils import (
    grid_snap_anchor,
    load_xarray_stacgeoparquet,
    native_grid_load_kwargs,
)

CRS = "EPSG:32633"
RES = 100.0
SHAPE = (40, 40)
NODATA = 0
# Grid origins (top-left corner) with different offsets from the CRS origin.
ORIGINS = {
    # x offset 0.3 pixel, y offset 0.8 pixel: was read 40 m east.
    "x-0.3-y-0.8": (500_030.0, 5_000_020.0),
    # x offset 0.831 pixel, y offset 0.255 pixel: was read 66.2 m west.
    "x-0.831-y-0.255": (400_083.1, 5_200_025.5),
    "x-quarter": (500_025.0, 5_000_000.0),
    "half-pixel": (500_050.0, 5_000_050.0),
    "whole-pixel": (500_000.0, 5_000_000.0),
}


def class_values() -> np.ndarray:
    """Classes 1-6 that change every column, nodata on the outer ring."""
    rows, cols = np.indices(SHAPE)
    values = ((cols % 5) + 1 + (rows // 8) % 2).astype("uint8")
    values[[0, -1], :] = NODATA
    values[:, [0, -1]] = NODATA
    return values


def stac_dataset(tmp_path: Path, origin: tuple[float, float]) -> Path:
    """The synthetic raster as a one-item stac-geoparquet; its path."""
    source = tmp_path / "classes.tif"
    profile = {
        "driver": "GTiff", "width": SHAPE[1], "height": SHAPE[0], "count": 1,
        "dtype": "uint8", "crs": CRS, "nodata": NODATA,
        "transform": from_origin(origin[0], origin[1], RES, RES),
    }  # fmt: skip
    with rasterio.open(source, "w", **profile) as output:
        output.write(class_values(), 1)
    item = create_stac_item(
        str(source),
        input_datetime=datetime(2020, 1, 1),
        asset_name="classes",
        with_proj=True,
        id="classes",
    )
    parquet = tmp_path / "classes.parquet"
    write_sync(str(parquet), [item.to_dict()])
    return parquet


def read_items(parquet: Path) -> ItemCollection:
    return ItemCollection(Item.from_dict(i) for i in search_sync(str(parquet)))


def cell_box(
    origin: tuple[float, float], cols: tuple[float, float], rows: tuple[float, float]
) -> tuple[float, float, float, float]:
    """A box in CRS units from fractional pixel columns and rows of the grid."""
    x0, y0 = origin
    return (
        x0 + cols[0] * RES,
        y0 - rows[1] * RES,
        x0 + cols[1] * RES,
        y0 - rows[0] * RES,
    )


@pytest.mark.parametrize(
    "affine",
    [
        Affine(250, 0, -2_254_042.2514926405, 0, -250, -928_936.305317156),
        Affine(100, 0, 500_030.0, 0, -100, 5_000_020.0),
        Affine(5, 0, 1_234_567.8698, 0, -5, -4_321_000.186),
        Affine(30, 0, 1_440_000.0, 0, -30, -3_936_000.0),
        Affine(90, 0, 1_000_045.0, 0, -90, -3_000_055.0),
        Affine(250, 0, -2_254_042.25, 0, 250, -5_218_436.3),  # bottom-up rows
    ],
)
def test_snap_anchor_rebuilds_the_grid_from_any_bounding_box(affine: Affine) -> None:
    native = GeoBox((100, 100), affine, CRS)
    anchor = grid_snap_anchor(affine)
    for bbox in [native.boundingbox, (*native.boundingbox[:2], 0, 0)]:
        left, bottom = bbox[0] + 3.3 * affine.a, bbox[1] + 7.9 * abs(affine.e)
        right, top = left + 11.1 * affine.a, bottom + 5.2 * abs(affine.e)
        snapped = GeoBox.from_bbox(
            (left, bottom, right, top), CRS, resolution=native.resolution, anchor=anchor
        )
        cols, rows = (~affine) * (snapped.transform.c, snapped.transform.f)
        assert cols == pytest.approx(round(cols), abs=1e-6)
        assert rows == pytest.approx(round(rows), abs=1e-6)


def test_snap_anchor_names_aligned_and_centred_grids() -> None:
    assert grid_snap_anchor(Affine(30, 0, 1_440_000, 0, -30, -3_936_000)) == (
        AnchorEnum.EDGE
    )
    assert grid_snap_anchor(Affine(90, 0, 45, 0, -90, -45)) == AnchorEnum.CENTER


@pytest.mark.parametrize("name", ORIGINS)
def test_loaded_cells_are_the_source_cells(tmp_path: Path, name: str) -> None:
    origin = ORIGINS[name]
    items = read_items(stac_dataset(tmp_path, origin))
    native = Affine(RES, 0, origin[0], 0, -RES, origin[1])
    assert native_grid_load_kwargs(items)["anchor"] == grid_snap_anchor(native)

    area = Geometry(box(*cell_box(origin, (5.3, 31.6), (4.1, 27.9))), CRS)
    loaded = load_xarray_stacgeoparquet(items, area.to_crs("EPSG:4326"))["classes"]
    transform = loaded.odc.geobox.transform
    assert (transform.a, transform.e) == (RES, -RES)
    col, row = (~native) * (transform.c, transform.f)
    assert (col, row) == (
        pytest.approx(round(col), abs=1e-6),
        pytest.approx(round(row), abs=1e-6),
    )
    col, row = round(col), round(row)
    height, width = loaded.shape[-2:]
    np.testing.assert_array_equal(
        loaded.values.squeeze(), class_values()[row : row + height, col : col + width]
    )


def test_a_grid_chosen_by_the_caller_is_kept(tmp_path: Path) -> None:
    origin = ORIGINS["x-0.3-y-0.8"]
    items = read_items(stac_dataset(tmp_path, origin))
    area = Geometry(box(*cell_box(origin, (5, 30), (5, 25))), CRS).to_crs("EPSG:4326")
    loaded = load_xarray_stacgeoparquet(
        items, area, crs=CRS, resolution=RES, anchor=AnchorEnum.EDGE
    )
    transform = loaded.odc.geobox.transform
    assert (transform.c % RES, transform.f % RES) == (0.0, 0.0)


@pytest.mark.parametrize("name", ORIGINS)
def test_exact_class_areas_of_a_block_of_cells(tmp_path: Path, name: str) -> None:
    """A 15 x 10 cell block, 1 m inside the cell edges: each class's cells."""
    origin = ORIGINS[name]
    parquet = stac_dataset(tmp_path, origin)
    x0, y0, x1, y1 = cell_box(origin, (10, 25), (10, 20))
    block = Geometry(box(x0 + 1, y0 + 1, x1 - 1, y1 - 1), CRS).to_crs("EPSG:4326")
    window = class_values()[10:20, 10:25]
    for value in range(1, 7):
        area = _get_area_m2_from_stac_geoparquet(
            str(parquet), block, "classes", value_list=[value]
        )
        assert area == float((window == value).sum() * RES * RES), value
