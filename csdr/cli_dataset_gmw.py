# Set Rust logging environment variables BEFORE importing rustac
import asyncio
import json
import logging
import sys
import tarfile
from collections.abc import Callable
from datetime import datetime
from io import BytesIO
from pathlib import Path, PurePosixPath
from typing import IO
from zipfile import ZipFile

import typer
import xarray as xr
from obstore.store import ObjectStore
from odc.geo.cog import write_cog
from rio_stac import create_stac_item
from rioxarray import open_rasterio
from rustac import write

from csdr.io import (
    exists,
    get_stac_item_dicts_from_store,
    get_store_with_prefix_from_url,
    split_path_and_file_name_from_url,
)
from csdr.provenance import write_step
from csdr.utils import CSDRException, suppress_rust_output

gmw_app = typer.Typer()
logger = logging.getLogger(__name__)


Archive = ZipFile | tarfile.TarFile


async def cache_single_source(
    source_url: str,
    target_location: str,
    target_zip_name: str,
    overwrite: bool,
    semaphore: asyncio.Semaphore,
) -> str:
    """Process a single file from source."""
    async with semaphore:
        logger.info(f"Caching GMW from {source_url} to {target_location}...")

        source_path, source_file_name = split_path_and_file_name_from_url(source_url)
        source_store = get_store_with_prefix_from_url(
            source_path, client_options={"timeout": "1 hour"}
        )  # Only takes a couple of minutes.

        # Must check this file exists before proceeding
        if not exists(source_store, source_file_name):
            raise CSDRException(
                f"Source file does not exist at {source_url}. Cannot extract."
            )
        logger.info(f"Source file found at {source_url}, proceeding with extraction.")

        source_meta = source_store.head(source_file_name)
        size = source_meta.get("size", None)

        target_store = get_store_with_prefix_from_url(target_location)
        target_url = f"{target_location}/{target_zip_name}"
        logger.info(f"Target URL for caching is {target_url}")

        if exists(target_store, target_zip_name) and not overwrite:
            dest_meta = target_store.head(target_zip_name)
            if size is not None and "size" in dest_meta and dest_meta["size"] == size:
                logger.info(
                    f"File already exists at target location with matching size of {size}. Skipping download."
                )
                return target_url
            else:
                logger.info(
                    f"File already exists at target location but size does not match (local: {size}, remote: {dest_meta['size']}). Re-downloading."
                )

        if overwrite:
            logger.info(f"Overwrite is enabled, re-downloading {source_url} file.")
        else:
            logger.info(
                f"File {target_zip_name} does not exist at target location, downloading."
            )
        source_data = await source_store.get_async(source_file_name)
        await target_store.put_async(target_zip_name, source_data)
        logger.info(f"File cached successfully, downloaded to {target_url}")

        return target_url


async def run_cache_gmw(
    source_locations: list[str],
    target_location: str,
    overwrite: bool,
    max_concurrent: int,
    out_file: str,
) -> None:
    """Async function to run the GMW cache with parallel processing."""

    # Create semaphore to limit concurrent operations
    semaphore = asyncio.Semaphore(max_concurrent)

    # Create tasks for parallel processing
    tasks = [
        cache_single_source(
            source_location,
            target_location.rstrip("/"),
            (source_location.rsplit("/", 1)[-1].rsplit("?", 1)[0]),
            overwrite,
            semaphore,
        )
        for source_location in source_locations
    ]
    # Execute all tasks concurrently
    results = await asyncio.gather(*tasks)

    # Strip out nulls if source file was not found
    results = [file for file in results if file is not None]
    # Write temporary file or print.
    if out_file is not None:
        with open(out_file, "w") as f:  # noqa: ASYNC230
            json.dump(results, f, indent=4)
        logger.info(f"Wrote target files to {out_file}")
    else:
        sys.stdout.write(json.dumps(results, indent=4))


# Takes a list of source locations of one or more zip files containing many geotiff files
# Writes these to the target location. Also writes a temporary file with list of target locations for the workflow to read.
@gmw_app.command("cache")
def cache_gmw(
    source_locations: str = typer.Option(
        ...,
        help="Location of the source GMW file/s to cache.",
    ),
    target_location: str = typer.Option(
        ...,
        help="Local or remote path (like './cache' or s3://csdr-public-dev/datasets/gmw-v4) to store the cached GMW file/s.",
    ),
    overwrite: bool = typer.Option(
        False, help="Replace existing files during caching."
    ),
    max_concurrent: int = typer.Option(
        32, help="Maximum number of source files to process concurrently."
    ),
    out_file: str = typer.Option(
        None,
        help="Tempfile to write list of target locations (otherwise print to console)",
    ),
) -> None:
    logger.info("Starting async GMW caching process...")
    source_locations_list = source_locations.split(",")  # Get list of source_locations
    asyncio.run(
        run_cache_gmw(
            source_locations_list,
            target_location,
            overwrite,
            max_concurrent,
            out_file,
        )
    )
    logger.info(
        f"GMW caching process completed. Cached to {target_location.rstrip('/')}"
    )
    write_step(
        label="Cache Global Mangrove Watch source zip files",
        inputs={
            "source_file_count": len(source_locations_list),
            "source_locations_sample": source_locations_list[:3],
        },
        outputs={"target_location": target_location},
    )


DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def _resolve_year(out_cog_name: str, year: int | None) -> int:
    """Return the given year, or read it from a GMW v3 tif name (..._<YYYY>_v3.tif)."""
    if year is not None:
        return year
    if "_v3" in out_cog_name:
        return int(out_cog_name[-11:-7])
    raise CSDRException(
        f"No year for {out_cog_name}: pass --year or use a file name that contains it."
    )


def _get_datetimes(year: int) -> tuple[str, datetime, str]:
    """Return (start_datetime, mid_datetime, end_datetime) covering the given year."""
    return (
        datetime(year, 1, 1).strftime(DATETIME_FORMAT),
        datetime(year, 7, 2),
        datetime(year, 12, 31).strftime(DATETIME_FORMAT),
    )


async def process_single_file(
    out_cog_name: str,
    open_member: Callable[[str], IO[bytes]],
    target_location: str,
    target_store: ObjectStore,
    overwrite: bool,
    semaphore: asyncio.Semaphore,
    year: int | None = None,
) -> None:
    """Process a single file from the archive (zip or tar.gz)."""
    async with semaphore:
        out_cog_url = f"{target_location}/{out_cog_name}"
        out_stac_name = out_cog_name.replace(".tif", ".stac-item.json")
        out_stac_url = f"{target_location}/{out_stac_name}"

        if exists(target_store, out_stac_name) and not overwrite:
            logger.info(
                f"STAC doc already exists for {out_stac_url}, skipping because overwrite is disabled."
            )
            return
        else:
            if overwrite:
                logger.info(f"Overwrite is enabled, re-processing {out_stac_url}.")
            else:
                logger.info(f"STAC does not exist for {out_stac_url}, processing.")

        # Get the data from memory into a rasterio dataset
        data = open_rasterio(open_member(out_cog_name))

        if type(data) is not xr.DataArray:  # skip
            logger.info(
                f"Skipping file {out_cog_name}. Expecting xarray.DataArray but got {type(data)} instead."
            )
        else:
            # Write it as a COG, band-interleaved
            cog_data = write_cog(data, ":mem:", interleave="band")
            await target_store.put_async(out_cog_name, cog_data)

            # Create the STAC doc and write it
            start_datetime, mid_datetime, end_datetime = _get_datetimes(
                _resolve_year(out_cog_name, year)
            )

            stac_doc = create_stac_item(
                out_cog_url,  # Absolute URL to the COG file
                input_datetime=mid_datetime,
                collection="gmw",
                properties={
                    "start_datetime": start_datetime,
                    "end_datetime": end_datetime,
                },
                id=out_cog_name,
                asset_name="mangrove",
                with_proj=True,
                with_raster=True,
            )

            # Write STAC doc
            stac_data = json.dumps(stac_doc.to_dict()).encode()
            await target_store.put_async(out_stac_name, stac_data)

            logger.info(
                f"Finished processing {out_cog_name}. STAC doc is at {out_stac_url}"
            )


def _is_tif_member(name: str) -> bool:
    # Exclude macOS AppleDouble resource-fork files (e.g. "._file.tif"), which
    # end in ".tif" but aren't real GeoTIFFs.
    return name.endswith(".tif") and not PurePosixPath(name).name.startswith("._")


def _list_tif_members(archive: Archive) -> list[str]:
    """Return the archive's member names for usable (non-hidden) .tif files."""
    if isinstance(archive, tarfile.TarFile):
        return [
            member.name
            for member in archive.getmembers()
            if member.isfile() and _is_tif_member(member.name)
        ]
    return [name for name in archive.namelist() if _is_tif_member(name)]


def _get_member_opener(
    archive: Archive, member_names: list[str]
) -> Callable[[str], IO[bytes]]:
    """Return a callable that opens a member by its normalized output name."""
    archive_names_by_output_name = {
        str(PurePosixPath(name)): name for name in member_names
    }

    def open_member(output_name: str) -> IO[bytes]:
        archive_name = archive_names_by_output_name[output_name]
        if isinstance(archive, tarfile.TarFile):
            member = archive.extractfile(archive_name)
            if member is None:
                raise CSDRException(
                    f"Could not extract {archive_name} from tar.gz archive."
                )
            return member
        return archive.open(archive_name)

    return open_member


async def run_extract_gmw(
    source_location: str,
    source_zip_name: str,
    target_location: str,
    overwrite: bool,
    max_concurrent: int,
    year: int | None = None,
) -> None:
    """Async function to run the GMW extraction with parallel processing."""
    source_location = source_location.rstrip("/")  # Remove trailing slash if present
    store = get_store_with_prefix_from_url(source_location)
    logger.info(f"Checking for source zip file at path {source_zip_name}...")
    source_exists = exists(store, source_zip_name)
    if not source_exists:
        raise CSDRException(
            f"Source zip file does not exist at {source_location}. Cannot extract."
        )
    logger.info(
        f"Source zip file found at {source_location}, proceeding with extraction."
    )

    # Ensure that target_location is absolute path if local, otherwise STAC item href will be relative which is broken.
    if not target_location.startswith("s3://") and not target_location.startswith(
        "http"
    ):
        # Make target location absolute path if local. Works for "./cache" and "file://cache" relative paths.
        target_location = str(Path(target_location).absolute())

    target_store = get_store_with_prefix_from_url(target_location)

    # Open the archive, and extract all files into memory
    # Load the file as bytes first
    logger.info("Loading data into memory")
    archive_bytes = BytesIO(store.get(source_zip_name).bytes())
    logger.info("Finished loading data")

    # Create semaphore to limit concurrent operations
    semaphore = asyncio.Semaphore(max_concurrent)

    is_tar_gz = source_zip_name.endswith((".tar.gz", ".tgz"))

    with (
        tarfile.open(fileobj=archive_bytes, mode="r:gz")
        if is_tar_gz
        else ZipFile(archive_bytes)
    ) as archive:
        member_names = _list_tif_members(archive)
        output_names = [str(PurePosixPath(name)) for name in member_names]
        logger.info(
            f"Found {len(output_names)} TIF files to process with max {max_concurrent} concurrent operations."
        )
        open_member = _get_member_opener(archive, member_names)
        await asyncio.gather(
            *[
                process_single_file(
                    name,
                    open_member,
                    target_location,
                    target_store,
                    overwrite,
                    semaphore,
                    year,
                )
                for name in output_names
            ]
        )

    logger.info("GMW extraction process completed.")


# This is run on a single source archive (zip or tar.gz) of many geotiffs.
# Extracts the archive. For each geotiff, writes COG and STAC item. Uses Rasterio to read geotiff into memory as xarray. writes COG using ODC. Make json using rio-stac and write it.
@gmw_app.command("extract")
def extract_gmw(
    source_location: str = typer.Option(
        ...,
        help="Local or remote path (local or s3://) to store the extracted GMW files.",
    ),
    source_zip_name: str = typer.Option(
        ...,
        help="Name of the zip or tar.gz file to extract the GMW data from.",
    ),
    target_location: str = typer.Option(
        ...,
        help="Local or remote path (local or s3://) to store the extracted GMW files.",
        # This must be an absolute path. Otherwise the STAC href attribute will be a relative path which breaks when used.
    ),
    overwrite: bool = typer.Option(
        True, help="Replace existing files during extraction."
    ),
    max_concurrent: int = typer.Option(
        32, help="Maximum number of files to process concurrently."
    ),
    year: int | None = typer.Option(
        None,
        help="Year the data represents. Required unless the year can be read from the tif name (GMW v3).",
    ),
) -> None:
    logger.info("Starting GMW extraction process...")
    asyncio.run(
        run_extract_gmw(
            source_location,
            source_zip_name,
            target_location,
            overwrite,
            max_concurrent,
            year,
        )
    )


async def run_index_gmw(
    source_location: str, target_location: str, overwrite: bool = True
) -> int:
    """Returns the number of STAC items found/indexed."""
    source_store = get_store_with_prefix_from_url(source_location)
    target_store = get_store_with_prefix_from_url(target_location)
    file_name = "gmw.parquet"
    target_url = f"{target_location}/{file_name}"

    # Find all the GMW STAC files (needed for both skip and index paths)
    # Searches recursively. It needs to for v3 (and v4)
    item_dicts = await get_stac_item_dicts_from_store(source_store)

    # Check for existing geoparquet file
    if exists(target_store, file_name) and not overwrite:
        logger.info(f"Parquet file already exists at {target_url}, skipping indexing.")
        return len(item_dicts)
    else:
        if overwrite:
            logger.info("Overwrite is enabled, re-indexing GMW.")
        else:
            logger.info("Parquet file does not exist, proceeding with indexing.")

    logger.info(f"Writing {len(item_dicts)} STAC items to parquet at {target_url}")
    with suppress_rust_output():
        # TODO: experiment with parquet_compression options for rustac write
        await write(
            file_name, item_dicts, store=target_store
        )  # rustac infers that it is writing a parquet format from filename

    logger.info(f"Parquet write completed, wrote to {target_url}")
    return len(item_dicts)


# Writes a parquet index of all the GMW STAC items found at the source location.
# Finds all STAC item jsons, reads them, writes a STAC-Geoparquet index file to the target location using rustac.
@gmw_app.command("index")
def index_gmw(
    source_location: str = typer.Option(
        ...,
        help="Local or remote path (local or s3://) to the GMW files.",
    ),
    target_location: str = typer.Option(
        ...,
        help="Local or remote path (local or s3://) to store the indexed GMW parquet file.",
    ),
    overwrite: bool = typer.Option(True, help="Replace existing index file"),
) -> None:
    logger.info("Starting GMW indexing process...")
    item_count = asyncio.run(run_index_gmw(source_location, target_location, overwrite))
    logger.info("GMW indexing process completed.")
    # Summary step for the fan-out extract work (one pod per zip file/year).
    write_step(
        label=f"Extract {item_count} STAC items with all COGs from GMW source zips",
        inputs={"source_location": source_location},
        outputs={"stac_items_extracted": item_count},
        source_function=extract_gmw,
    )
    write_step(
        label="Index GMW STAC items into a single parquet file",
        inputs={"source_location": source_location},
        outputs={"target_file": f"{target_location}/gmw.parquet"},
    )
