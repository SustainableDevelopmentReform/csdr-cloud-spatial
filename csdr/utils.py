import logging
import subprocess
import uuid
from collections import Counter
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

import dask
import dask.array as da
import geopandas as gpd
import numpy as np
import pystac
from affine import Affine
from dask.base import is_dask_collection
from odc.geo import XY, xy_
from odc.geo.geobox import AnchorEnum, GeoBox
from odc.geo.geom import Geometry
from odc.geo.xr import rasterize
from odc.stac import load, parse_item
from xarray import DataArray, Dataset

logger = logging.getLogger(__name__)


class CSDRException(Exception):
    pass


def run_command(command: list[str]) -> tuple[bool, str, str]:
    """Runs a shell command and returns success status, stdout, and stderr."""
    try:
        process = subprocess.run(
            command,
            check=False,  # Don't raise exception on non-zero exit
            capture_output=True,
            text=True,
            encoding="utf-8",  # Ensure consistent encoding
        )
        # Log stderr even on success, as it might contain warnings
        if process.stderr:
            cmd_str = " ".join(command)
            logger.debug(f"Command '{cmd_str}' stderr:")
            logger.debug(process.stderr.strip())

        if process.returncode == 0:
            return True, process.stdout.strip(), ""
        else:
            # Construct error message carefully to avoid f-string issues
            cmd_str = " ".join(command)
            stderr_str = process.stderr.strip()
            stdout_str = process.stdout.strip()
            error_message = (
                f"Command '{cmd_str}' failed with exit code {process.returncode}.\n"
                f"Stderr:\n{stderr_str}\n"
                f"Stdout:\n{stdout_str}"
            )
            logger.error(error_message)
            return False, stdout_str, stderr_str
    except FileNotFoundError:
        cmd_zero = command[0] if command else "<empty command>"
        logger.error(f"Command not found: {cmd_zero}")
        return False, "", f"Command not found: {cmd_zero}"
    except Exception as e:
        cmd_str = " ".join(command)
        logger.exception(f"Failed to run command '{cmd_str}'")
        return False, "", str(e)


# Load parameters that choose the output grid. When the caller sets any of
# them, the caller's grid is used unchanged.
_GRID_LOAD_KWARGS = frozenset(
    {"crs", "resolution", "anchor", "align", "geobox", "like", "x", "y", "lon", "lat"}
)


def grid_snap_anchor(affine: Affine, tol: float = 1e-6) -> AnchorEnum | XY[float]:
    """The ``anchor`` that makes odc-geo snap a new grid onto this grid.

    odc-geo snaps a grid so that pixel edges fall on ``anchor * |resolution|``
    plus whole pixels, on both axes (``odc.geo.math.snap_grid``). So the anchor
    of a grid is its origin modulo the pixel size, in pixels.

    ``GeoBox.anchor`` (``odc.geo.math.extract_anchor``, odc-geo 0.5.0 to 0.5.4)
    is not that value on an axis with a positive pixel size: it gives the pixel
    coordinate of the CRS origin, ``(-origin / size) mod 1``, the mirror image
    of the edge offset. odc-stac passes it to the snapping, so a grid whose x
    origin is neither a whole nor a half pixel off the CRS origin was loaded
    ``(1 - 2 * f)`` pixels east of its own cells (f = x origin offset in
    pixels).
    """

    def _fraction(origin: float, size: float) -> float:
        fraction = (origin / abs(size)) % 1.0
        return 0.0 if fraction < tol or fraction > 1.0 - tol else fraction

    anchor = xy_(_fraction(affine.c, affine.a), _fraction(affine.f, affine.e))
    if anchor.xy == (0.0, 0.0):
        return AnchorEnum.EDGE
    if anchor.xy == (0.5, 0.5):
        return AnchorEnum.CENTER
    return anchor


def native_grid_load_kwargs(
    items: pystac.ItemCollection, bands: list[str] | None = None
) -> dict[str, Any]:
    """``crs``, ``resolution`` and ``anchor`` that load the items on their own grid.

    The grid shared by most item rasters (as odc-stac chooses it: more than
    10 % of the rasters have it) with its snap anchor computed by
    ``grid_snap_anchor``. Empty when the rasters have no projection fields,
    are rotated or have no common grid; odc-stac then chooses as before.
    """
    grids = []
    for item in items:
        for geobox in parse_item(item).geoboxes(bands):
            affine = geobox.transform
            if not isinstance(geobox, GeoBox) or affine.b != 0 or affine.d != 0:
                return {}
            grids.append((geobox.crs, geobox.resolution, grid_snap_anchor(affine)))
    if not grids:
        return {}
    (crs, resolution, anchor), count = Counter(grids).most_common(1)[0]
    if count / len(grids) <= 0.1:
        return {}
    return {"crs": crs, "resolution": resolution, "anchor": anchor}


def load_xarray_stacgeoparquet(
    items: pystac.ItemCollection,
    geometry: Geometry,
    **load_kwargs: dict[str, Any],
) -> Dataset:
    # Force the use of Dask. Redundant because it is already done in get_area_m2_from_dataset_geometry (parent function).
    if "chunks" not in load_kwargs:
        load_kwargs["chunks"] = {}

    # Load on the rasters' own grid unless the caller chose a grid. odc-stac's
    # automatic choice mirrors the x anchor (see grid_snap_anchor).
    if not _GRID_LOAD_KWARGS & load_kwargs.keys():
        load_kwargs.update(native_grid_load_kwargs(items, load_kwargs.get("bands")))

    # load_kwargs.resolution units must match CRS. We should check this. We are passing 10 (meters) for example but the units could be degrees if CRS is geographic.
    # ODC STAC load
    # geopolygon is essential for antimeridian-crossing COGs e.g. DEP Seagrass for Fiji. Without this a world-spanning dataset is loaded which causes OOM Killed errors.
    # geopolygon only limits to the BOUNDING BOX. So masking is still needed after loading.
    data = load(items, geopolygon=geometry, **load_kwargs)
    assert data.sizes["x"] < 1_000_000, (
        "Error: Loaded data's X dimension spans the whole world (at 10m resolution)."
    )

    return data


def _rasterize_block(
    geom: Geometry, geobox: GeoBox, block_info: dict | None = None
) -> np.ndarray:
    """Rasterize the geometry for a single (y, x) block of the geobox."""
    (y0, y1), (x0, x1) = block_info[None]["array-location"]
    return rasterize(geom, geobox[y0:y1, x0:x1], all_touched=True).data


def geometry_mask_like(data: DataArray, geom: Geometry) -> DataArray:
    """
    Build a boolean (y, x) mask of the geometry, aligned to data's spatial grid.
    """
    geobox = data.odc.geobox
    ydim, xdim = data.odc.spatial_dims
    coords = {ydim: data[ydim], xdim: data[xdim]}

    if not is_dask_collection(data.data):
        mask_data = rasterize(geom, geobox, all_touched=True).data
    else:
        chunks = (
            data.chunks[data.get_axis_num(ydim)],
            data.chunks[data.get_axis_num(xdim)],
        )
        # Wrapping the geometry in delayed puts it in the graph once, rather than once per block.
        mask_data = da.map_blocks(
            _rasterize_block,
            dask.delayed(geom),
            geobox,
            chunks=chunks,
            dtype=bool,
            meta=np.array((), dtype=bool),
        )

    return DataArray(mask_data, dims=(ydim, xdim), coords=coords)


def xarray_calculate_area_m2(
    data: Dataset | DataArray,
    geometry_4326: Geometry,
    indicator: str | None = None,
    value_list: list[float] | None = None,
) -> float:
    # Work with a dataarray, not a dataset, so it's a singular thing
    if type(data) is not DataArray:
        if indicator is None:
            raise CSDRException("Indicator must be specified when data is a Dataset.")
        data = data[indicator]

    # Boolean per-pixel selection: the specific value/s, or any non-nan pixel.
    # Kept boolean throughout (1 byte/pixel) rather than using .where(), which
    # converts to float64 (8 bytes/pixel) and blows dask worker memory at 10 m.
    if value_list is not None:
        selected = data.isin(value_list)
    else:
        selected = data.notnull()

    # Mask out regions outside the geometry.
    geom_6933 = geometry_4326.to_crs("EPSG:6933")
    selected = selected & geometry_mask_like(data, geom_6933)

    # Count the selected cells, and multiply by area
    # This is where the data actally loads. Values calls dask compute.
    count = float(selected.sum().values)
    one_pixel_area_m2 = abs(data.odc.geobox.resolution.x * data.odc.geobox.resolution.y)

    return round(float(count) * one_pixel_area_m2, 2)


def xarray_calculate_total_from_density_per_ha(
    data: DataArray, geometry_4326: Geometry
) -> float:
    """
    Total of a per-hectare density (e.g. carbon in t C/ha) over the geometry:
    the sum of pixel values times the pixel area in hectares (giving e.g. t C).
    NaN pixels are skipped.
    """
    geom_6933 = geometry_4326.to_crs("EPSG:6933")
    inside = geometry_mask_like(data, geom_6933)

    # Accumulate in float64: float32 sums lose precision over millions of 10 m pixels.
    total_density = float(data.where(inside).sum(dtype="float64").values)
    one_pixel_area_ha = (
        abs(data.odc.geobox.resolution.x * data.odc.geobox.resolution.y) / 10_000
    )

    return round(total_density * one_pixel_area_ha, 2)


# Make a UUID
def make_uuid(thing: str) -> str:
    namespace = uuid.uuid5(
        uuid.NAMESPACE_URL,
        "https://github.com/SustainableDevelopmentReform/csdr-cloud-spatial",
    )
    return str(uuid.uuid5(namespace, thing))


@contextmanager
def suppress_rust_output() -> Generator[None, None, None]:
    """Context manager to suppress all output from Rust code using OS-level redirection."""
    import os

    # Save original file descriptors
    stdout_fd = os.dup(1)
    stderr_fd = os.dup(2)

    try:
        # Redirect stdout and stderr to /dev/null (Unix) or NUL (Windows)
        devnull = os.open(os.devnull, os.O_WRONLY)
        os.dup2(devnull, 1)  # Redirect stdout
        os.dup2(devnull, 2)  # Redirect stderr
        os.close(devnull)

        yield

    finally:
        # Restore original file descriptors
        os.dup2(stdout_fd, 1)
        os.dup2(stderr_fd, 2)
        os.close(stdout_fd)
        os.close(stderr_fd)


def get_geom_from_gdf(gdf: gpd.GeoDataFrame, geometry_id: str) -> Geometry:
    features = gdf[gdf["csdr-id"] == geometry_id]
    if len(features) == 0:
        raise CSDRException(f"Geometry ID {geometry_id} not found in GeoDataFrame.")
    if len(features) > 1:
        raise CSDRException(f"Geometry ID {geometry_id} is not unique in GeoDataFrame.")
    feature = features.iloc[0]

    # Convert to ODC geometry
    return Geometry(feature.geometry, crs=gdf.crs)
