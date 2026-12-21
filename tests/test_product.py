import json
import os
from pathlib import Path

import numpy as np
import pytest
import rasterio
import rustac
import sedona.db
from odc.geo.geobox import GeoBox
from odc.geo.geom import box, polygon
from odc.geo.xr import wrap_xr
from pystac import ItemCollection

from csdr.products import (
    _get_area_m2_from_geoparquet_sedona,
    process_indicators_for_geometry,
)
from csdr.utils import (
    CSDRException,
    load_xarray_stacgeoparquet,
    xarray_calculate_area_m2,
    xarray_calculate_total_from_density_per_ha,
)

# 4x4 grid of 10 m pixels (0.01 ha each) in EPSG:6933, x 0..40 m, y 0..40 m.
# Row 0 is the top row (y 30..40), column 0 is the left column (x 0..10).
DENSITY_PER_HA = np.array(
    [
        [10, 20, 30, 40],
        [np.nan, 5, 1, 1],
        [1, 2, 3, 4],
        [100, 100, 100, 100],
    ],
    dtype="float32",
)


@pytest.mark.parametrize("chunked", [False, True], ids=["numpy", "dask"])
def test_total_from_density_per_ha_sums_pixels_inside_geometry(chunked: bool) -> None:
    geobox = GeoBox.from_bbox((0, 0, 40, 40), crs="EPSG:6933", resolution=10)
    data = wrap_xr(DENSITY_PER_HA, geobox).expand_dims(
        time=[np.datetime64("2025-07-02")]
    )
    if chunked:
        data = data.chunk({"x": 2, "y": 2})
    # Edges sit mid-pixel so the touched pixels are unambiguous: columns 0-1, rows 0-2.
    geometry_4326 = box(1, 11, 15, 39, crs="EPSG:6933").to_crs("EPSG:4326")

    total = xarray_calculate_total_from_density_per_ha(data, geometry_4326)

    # Pixels inside: 10 + 20 + (nan skipped) + 5 + 1 + 2 = 38 t/ha, times 0.01 ha per pixel.
    assert total == pytest.approx(0.38)


@pytest.fixture
def density_dataset_provenance_url(tmp_path: Path) -> str:
    """A local STAC-Geoparquet dataset of one 2025 item whose `carbon` asset is DENSITY_PER_HA."""
    geobox = GeoBox.from_bbox((0, 0, 40, 40), crs="EPSG:6933", resolution=10)
    tif_path = tmp_path / "carbon.tif"
    with rasterio.open(
        tif_path,
        "w",
        driver="GTiff",
        height=4,
        width=4,
        count=1,
        dtype="float32",
        crs="EPSG:6933",
        transform=geobox.transform,
        nodata=np.nan,
    ) as dst:
        dst.write(DENSITY_PER_HA, 1)

    footprint = geobox.extent.to_crs("EPSG:4326")
    bbox = footprint.boundingbox
    item = {
        "type": "Feature",
        "stac_version": "1.1.0",
        "stac_extensions": [
            "https://stac-extensions.github.io/projection/v1.1.0/schema.json",
            "https://stac-extensions.github.io/raster/v1.1.0/schema.json",
        ],
        "id": "carbon-test",
        "geometry": footprint.json,
        "bbox": [bbox.left, bbox.bottom, bbox.right, bbox.top],
        "properties": {
            "datetime": "2025-07-02T12:00:00Z",
            "proj:epsg": 6933,
            "proj:shape": [4, 4],
            "proj:transform": list(geobox.transform)[:6],
        },
        "assets": {
            "carbon": {
                "href": str(tif_path),
                "type": "image/tiff; application=geotiff",
                "roles": ["data"],
                "raster:bands": [{"nodata": "nan", "data_type": "float32"}],
            }
        },
        "links": [],
    }
    parquet_path = tmp_path / "carbon.parquet"
    rustac.write_sync(str(parquet_path), [item])

    provenance_path = tmp_path / "carbon.parquet.provenance.json"
    provenance_path.write_text(
        json.dumps({"dataUrl": str(parquet_path), "dataType": "stac-geoparquet"})
    )
    return str(provenance_path)


def test_sum_multiplier_indicator_totals_density_within_geometry(
    density_dataset_provenance_url: str,
) -> None:
    geometry_4326 = box(1, 11, 15, 39, crs="EPSG:6933").to_crs("EPSG:4326")

    results = process_indicators_for_geometry(
        geometry_4326,
        {"sum-carbon-multiplier": {"indicator-name": "carbon"}},
        density_dataset_provenance_url,
        datetime_string_match="2025",
        load_kwargs={"crs": "EPSG:6933", "resolution": 10},
    )

    assert results == {"sum-carbon-multiplier": pytest.approx(0.38)}


def test_sum_multiplier_indicator_rejects_indicator_value(
    density_dataset_provenance_url: str,
) -> None:
    # An exact-value filter is meaningless on a continuous density and silently gives 0.
    geometry_4326 = box(1, 11, 15, 39, crs="EPSG:6933").to_crs("EPSG:4326")

    with pytest.raises(CSDRException, match="indicator-value"):
        process_indicators_for_geometry(
            geometry_4326,
            {
                "sum-carbon-multiplier": {
                    "indicator-name": "carbon",
                    "indicator-value": "1.0",
                }
            },
            density_dataset_provenance_url,
            datetime_string_match="2025",
            load_kwargs={"crs": "EPSG:6933", "resolution": 10},
        )


def test_sample_polygon(sample_polygon: polygon) -> None:
    assert sample_polygon is not None
    assert sample_polygon.geom_type == "Polygon"
    assert sample_polygon.is_valid


def test_sample_stacgeoparquet(sample_stacgeoparquet: ItemCollection) -> None:
    assert sample_stacgeoparquet is not None
    assert len(sample_stacgeoparquet) == 1


def test_intersection_raster(
    sample_polygon: polygon, sample_stacgeoparquet: ItemCollection
) -> None:
    os.environ["AWS_NO_SIGN_REQUEST"] = (
        "YES"  # Needed because STAC-Geoparquet item's asset href points to our bucket that needs unsigned requests.
    )
    # sample_polygon is in EPSG:4326.
    # This STAC-Geoparquet file contains a single item in EPSG:4326
    kwargs = {"resolution": 10, "crs": "epsg:6933"}
    data = load_xarray_stacgeoparquet(sample_stacgeoparquet, sample_polygon, **kwargs)
    assert data is not None

    # This reprojects to 6933 internally for area calculation.
    area = xarray_calculate_area_m2(data, sample_polygon, "mangrove", 1)
    assert area == 19827100.0


def test_get_area_from_geoparquet_sedona(sample_polygon: polygon) -> None:
    sd = sedona.db.connect()
    dataset_parquet_url = "tests/data/gmw/gmw.parquet"

    # variable = ""
    # value = ""
    # datetime_string_match = ""
    area = _get_area_m2_from_geoparquet_sedona(
        sd,
        dataset_parquet_url,
        sample_polygon.wkt,
        # TODO: Test these params once implemented
        # variable,
        # value_list,
        # datetime_string_match,
    )
    assert area == 12308463893.98
