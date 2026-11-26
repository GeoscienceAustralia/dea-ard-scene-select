#!/usr/bin/env python3

import datetime
import os
import re
import uuid
from logging.config import fileConfig
from pathlib import Path
from typing import List, Optional, Set, Tuple, Dict, Iterator
import calendar
import json
import click

from datacube.model import Range
from eodatasets3.utils import default_utc

try:
    import datacube
except (ImportError, AttributeError):
    print("Could not import Datacube")

from scene_select.check_ancillary import (
    DEFAULT_MODIS_DIR,
    WV_DIR,
    AncillaryFiles,
    brdf_tiles,
    DEFAULT_VIIRS_I_PATH,
    DEFAULT_VIIRS_M_PATH,
    DEFAULT_VIIRS_I_SECONDARY_PATH,
    DEFAULT_VIIRS_M_SECONDARY_PATH,
    DEFAULT_USE_VIIRS_AFTER,
)
from scene_select.dass_logs import LOGGER, LogMainFunction
from scene_select.do_ard import do_ard, ODC_FILTERED_FILE
from scene_select import utils


AOI_FILE = "Australian_AOI.json"
# AOI_FILE = "Australian_AOI_mainland.json"
# AOI_FILE = "Australian_AOI_with_islands.json"

PRODUCTS = '["usgs_ls8c_level1_2", "usgs_ls9c_level1_2"]'
FMT2 = "filter-jobid-{jobid}"

# Logging
GEN_LOG_FILE = "ard_scene_select.log"

# LOGGER events
SCENEREMOVED = "scene removed"
SCENEADDED = "scene added"
SUMMARY = "summary"
MANYSCENES = "Multiple identical ARD scene ids"

# LOGGER keys
DATASETTIMEEND = "dataset_time_end"
REASON = "reason"
MSG = "message"
PRODUCTID = "landsat_product_id"

HARD_SCENE_LIMIT = 10000

# No such product - "ga_ls8c_level1_3": "ga_ls8c_ard_3",
ARD_PARENT_PRODUCT_MAPPING = {
    "ga_ls5t_level1_3": "ga_ls5t_ard_3",
    "ga_ls7e_level1_3": "ga_ls7e_ard_3",
    "usgs_ls5t_level1_1": "ga_ls5t_ard_3",
    "usgs_ls7e_level1_1": "ga_ls7e_ard_3",
    "usgs_ls7e_level1_2": "ga_ls7e_ard_3",
    "usgs_ls8c_level1_1": "ga_ls8c_ard_3",
    "usgs_ls8c_level1_2": "ga_ls8c_ard_3",
    "usgs_ls9c_level1_2": "ga_ls9c_ard_3",
    "esa_s2am_level1_0": "ga_s2am_ard_3",
    "esa_s2bm_level1_0": "ga_s2bm_ard_3",
    "esa_s2cm_level1_0": "ga_s2cm_ard_3",
}

L9_C2_PATTERN = (
    r"^(?P<sensor>LC)"
    r"(?P<satellite>09)_"
    r"(?P<processingCorrectionLevel>L1TP|L1GT)_"
    r"(?P<wrsPath>[0-9]{3})"
    r"(?P<wrsRow>[0-9]{3})_"
    r"(?P<acquisitionDate>[0-9]{8})_"
    r"(?P<processingDate>[0-9]{8})_"
    r"(?P<collectionNumber>02)_"
    r"(?P<collectionCategory>T1|T2)"
    r"(?P<extension>)$"
)

# landsat 8 filename pattern is configured to match only
# processing level L1TP and L1GT for acquisition containing
# both the TIRS and OLI sensors with .tar extension.
L8_C1_PATTERN = (
    r"^(?P<sensor>LC)"
    r"(?P<satellite>08)_"
    r"(?P<processingCorrectionLevel>L1TP|L1GT)_"
    r"(?P<wrsPath>[0-9]{3})"
    r"(?P<wrsRow>[0-9]{3})_"
    r"(?P<acquisitionDate>[0-9]{8})_"
    r"(?P<processingDate>[0-9]{8})_"
    r"(?P<collectionNumber>01)_"
    r"(?P<collectionCategory>T1|T2)"
    r"(?P<extension>)$"
)


L8_C2_PATTERN = (
    r"^(?P<sensor>LC)"
    r"(?P<satellite>08)_"
    r"(?P<processingCorrectionLevel>L1TP|L1GT)_"
    r"(?P<wrsPath>[0-9]{3})"
    r"(?P<wrsRow>[0-9]{3})_"
    r"(?P<acquisitionDate>[0-9]{8})_"
    r"(?P<processingDate>[0-9]{8})_"
    r"(?P<collectionNumber>02)_"
    r"(?P<collectionCategory>T1|T2)"
    r"(?P<extension>)$"
)
# L1TP and L1GT are all ortho-rectified with DEM.
# The only difference is L1GT was processed without Ground Control Points
# - but because LS8 orbit is very accurate so LS8 L1GT products with orbital
# info is ~90% within one pixel.
# (From Lan-Wei)
# Therefore we use L1GT for ls8 but not ls7 or ls5.

# landsat 7 filename pattern is configured to match only
# processing level L1TP with .tar extension.
L7_C1_PATTERN = (
    r"^(?P<sensor>LE)"
    r"(?P<satellite>07)_"
    r"(?P<processingCorrectionLevel>L1TP)_"
    r"(?P<wrsPath>[0-9]{3})"
    r"(?P<wrsRow>[0-9]{3})_"
    r"(?P<acquisitionDate>[0-9]{8})_"
    r"(?P<processingDate>[0-9]{8})_"
    r"(?P<collectionNumber>01)_"
    r"(?P<collectionCategory>T1|T2)"
    r"(?P<extension>)$"
)

L7_C2_PATTERN = (
    r"^(?P<sensor>LE)"
    r"(?P<satellite>07)_"
    r"(?P<processingCorrectionLevel>L1TP)_"
    r"(?P<wrsPath>[0-9]{3})"
    r"(?P<wrsRow>[0-9]{3})_"
    r"(?P<acquisitionDate>[0-9]{8})_"
    r"(?P<processingDate>[0-9]{8})_"
    r"(?P<collectionNumber>02)_"
    r"(?P<collectionCategory>T1|T2)"
    r"(?P<extension>)$"
)

# landsat 5 filename is configured to match only
# processing level L1TP with .tar extension.
L5_PATTERN = (
    r"^(?P<sensor>LT)"
    r"(?P<satellite>05)_"
    r"(?P<processingCorrectionLevel>L1TP)_"
    r"(?P<wrsPath>[0-9]{3})"
    r"(?P<wrsRow>[0-9]{3})_"
    r"(?P<acquisitionDate>[0-9]{8})_"
    r"(?P<processingDate>[0-9]{8})_"
    r"(?P<collectionNumber>01)_"
    r"(?P<collectionCategory>T1|T2)"
    r"(?P<extension>)$"
)

S2_PATTERN = r"^(?P<satellite>S2)" + r"(?P<satelliteid>[A-C])_"

PROCESSING_PATTERN_MAPPING = {
    "ga_ls5t_level1_3": L5_PATTERN,
    "ga_ls7e_level1_3": L7_C1_PATTERN,
    "usgs_ls5t_level1_1": L5_PATTERN,
    "usgs_ls7e_level1_1": L7_C1_PATTERN,
    "usgs_ls7e_level1_2": L7_C2_PATTERN,
    "usgs_ls8c_level1_1": L8_C1_PATTERN,
    "usgs_ls8c_level1_2": L8_C2_PATTERN,
    "usgs_ls9c_level1_2": L9_C2_PATTERN,
    "esa_s2am_level1_0": S2_PATTERN,
    "esa_s2bm_level1_0": S2_PATTERN,
    "esa_s2cm_level1_0": S2_PATTERN,
}


def load_aoi(file_name: str) -> Dict:
    """load a file of region codes."""

    with open(file_name, "r") as f:
        data = json.load(f)

    # json does not save sets
    # So after loading the list is converted to a set
    for key, value in data.items():
        data[key] = set(value)
    return data


def dataset_with_final_child(dc, dataset):
    """
    If any child exists that isn't archived, with a dataset_maturity of 'final'
    :param dc:
    :param dataset:
    :return:
    """
    ds_w_child = []
    for child_dataset in dc.index.datasets.get_derived(dataset.id):
        if (
            not child_dataset.is_archived
            and child_dataset.metadata.dataset_maturity == "final"
        ):
            ds_w_child.append(child_dataset)
    return any(ds_w_child)


def calc_processed_ard_scene_ids(dc, product, sat_key):
    """
    Return None or
    a dictionary with key chopped_scene_id and value id, maturity level.
    """
    if product in ARD_PARENT_PRODUCT_MAPPING:  # and sat_key == "ls":
        processed_ard_scene_ids = {}
        if sat_key == "ls":
            scene_id = "landsat_scene_id"
        elif sat_key == "s2":
            scene_id = "sentinel_tile_id"
        else:
            raise ValueError(f"Unknown satellite key: {sat_key}")

        for result in dc.index.datasets.search_returning(
            (scene_id, "dataset_maturity", "id"),
            product=ARD_PARENT_PRODUCT_MAPPING[product],
        ):
            if sat_key == "ls":
                chopped_id = utils.chopped_scene_id(result.landsat_scene_id)
            elif sat_key == "s2":
                chopped_id = result.sentinel_tile_id
            else:
                raise RuntimeError(f"Unsupported sat_key: {sat_key!r}")
            if chopped_id in processed_ard_scene_ids:
                # The same chopped scene id has multiple scenes
                old_uuid = processed_ard_scene_ids[chopped_id]["id"]
                LOGGER.warning(
                    MANYSCENES,
                    landsat_scene_id=chopped_id,
                    old_uuid=old_uuid,
                    new_uuid=result.id,
                )
            processed_ard_scene_ids[chopped_id] = {
                "dataset_maturity": result.dataset_maturity,
                "id": result.id,
            }
    else:
        # scene select has its own mapping for l1 product to ard product
        # (ARD_PARENT_PRODUCT_MAPPING).
        # If there is a l1 product that is not in this mapping this warning
        # is logged.
        # This uses the l1 product to ard mapping to filter out
        # updated l1 scenes that have been processed using the old l1 scene.
        if product not in ARD_PARENT_PRODUCT_MAPPING:
            LOGGER.warning(
                "THE ARD ODC product name after ARD processing is not known.",
                product=product,
            )
        processed_ard_scene_ids = None
    return processed_ard_scene_ids


def exclude_days(days_to_exclude: List, checkdatetime):
    """
    days_to_exclude format example;
    '["2020-08-09:2020-08-30", "2020-09-02:2020-09-05"]'
    """
    for period in days_to_exclude:
        start, end = period.split(":")
        # datetime.timezone.utc
        # pytz.UTC
        start = datetime.datetime.strptime(start, "%Y-%m-%d").replace(
            tzinfo=checkdatetime.tzinfo
        )
        end = datetime.datetime.strptime(end, "%Y-%m-%d").replace(
            tzinfo=checkdatetime.tzinfo
        )

        # let's make it the end of the day
        end = end.replace(hour=23, minute=59, second=59, microsecond=999999)
        if start <= checkdatetime <= end:
            return True
    return False


def get_aoi_sat_key(region_codes: Dict, product: str):
    aoi_sat_key = None
    for key in region_codes.keys():
        if key in product:
            aoi_sat_key = key
            continue
    return aoi_sat_key


def filter_ancillary(l1_dataset, ancill_there, msg, interim_days_wait, temp_logger):
    # filter out due to ancillary
    # not being there
    filter_out = False
    if ancill_there is False:
        days_ago = datetime.datetime.now(
            l1_dataset.time.end.tzinfo
        ) - datetime.timedelta(days=interim_days_wait)
        if days_ago > l1_dataset.time.end:
            # If the ancillary files take too long to turn up
            # process anyway
            kwargs = {
                "days_ago": str(days_ago),
                "dataset.time.end": str(l1_dataset.time.end),
            }
            temp_logger.debug(f"{msg} Processing to interim", **kwargs)
        else:
            kwargs = {
                REASON: "ancillary files not ready",
                "days_ago": str(days_ago),
                "dataset.time.end": str(l1_dataset.time.end),
                MSG: (f"Not ready: {msg}"),
            }
            temp_logger.info(SCENEREMOVED, **kwargs)
            filter_out = True
    return filter_out


def filter_reprocessed_scenes(
    dc,
    l1_dataset,
    processed_ard_scene_ids,
    find_blocked,
    ancill_there,
    uuids2archive,
    choppedsceneid,
    temp_logger,
):
    filter_out = False
    # Do the data with child filter here
    # It will slow things down
    # But any chopped_scene_id in processed_ard_scene_ids
    # will now be a blocked reprocessed scene
    if find_blocked:
        if dataset_with_final_child(dc, l1_dataset):
            temp_logger.debug(
                SCENEREMOVED, **{REASON: "Skipping dataset with children"}
            )
            filter_out = True

    if processed_ard_scene_ids and not filter_out:
        if choppedsceneid in processed_ard_scene_ids:
            kwargs = {}
            produced_ard = processed_ard_scene_ids[choppedsceneid]
            if find_blocked:
                kwargs[REASON] = "Potential blocked reprocessed scene."
                kwargs["Blocking_ard_scene_id"] = str(produced_ard["id"])
                # Since all dataset with final childs
                # have been filtered out
            else:
                kwargs[REASON] = "The scene has been processed"
                # Since dataset with final childs have not been
                # filtered out we don't know why there is
                # an ard there.

            maturity_ = produced_ard["dataset_maturity"]
            if maturity_ in ("interim", "nrt") and ancill_there is True:
                temp_logger.debug(
                    SCENEADDED,
                    **{REASON: f"{maturity_} scene is being processed to final"},
                )
                # Process it!

                # ... and archive the existing interim/nrt scene
                uuids2archive.append(str(produced_ard["id"]))

            else:
                # Otherwise don't process it.
                temp_logger.debug(SCENEREMOVED, **kwargs)
                filter_out = True

    return filter_out


def month_as_range(year: int, month: int) -> Range:
    """
    >>> month_as_range(2024, 2)
    Range(begin=datetime.datetime(2024, 2, 1, 0, 0, tzinfo=datetime.timezone.utc), end=datetime.datetime(2024, 2, 29, 23, 59, 59, 999999, tzinfo=datetime.timezone.utc))
    >>> month_as_range(2023, 12)
    Range(begin=datetime.datetime(2023, 12, 1, 0, 0, tzinfo=datetime.timezone.utc), end=datetime.datetime(2023, 12, 31, 23, 59, 59, 999999, tzinfo=datetime.timezone.utc))
    """
    week_day, number_of_days = calendar.monthrange(year, month)
    return Range(
        default_utc(datetime.datetime(year, month, 1)),
        default_utc(datetime.datetime(year, month, number_of_days, 23, 59, 59, 999999)),
    )


def _month_iterator(
    start_time: datetime.date, end_time: datetime.date
) -> Iterator[Tuple[int, int]]:
    """
    Yield every month between the two times as a pair of (year, month) tuples

    Both sides are inclusive.
    """
    start_year, start_month = start_time.year, start_time.month
    end_year, end_month = end_time.year, end_time.month

    current_year, current_month = start_year, start_month

    while (current_year, current_month) <= (end_year, end_month):
        yield current_year, current_month

        current_month += 1
        if current_month > 12:
            current_month = 1
            current_year += 1


def iter_month_ranges(
    start_time: datetime.datetime,
    end_time: datetime.datetime,
) -> Iterator[Range]:
    """
    Yield maximum-month-sized ranges clipped to a start and end time.
    """
    if start_time > end_time:
        return

    for year, month in _month_iterator(start_time, end_time):
        full_month = month_as_range(year, month)

        yield Range(
            begin=max(full_month.begin, start_time),
            end=min(full_month.end, end_time),
        )


def l1_filter(
    dc,
    l1_product,
    brdfdir: Path,
    i_viirsdir: Path,
    m_viirsdir: Path,
    i_viirs_secondary_dir: Path,
    m_viirs_secondary_dir: Path,
    use_viirs_after: datetime.datetime,
    wvdir: Path,
    region_codes: Dict,
    interim_days_wait: int,
    days_to_exclude: List,
    find_blocked: bool,
    min_date: datetime.datetime,
    max_date: datetime.datetime,
    skip_ids: Set[str],
):
    """return
    @param dc:
    @param l1_product: l1 product
    @param brdfdir:
    @param wvdir:
    @param region_codes:
    @param interim_days_wait:
    @param days_to_exclude:
    @param find_blocked:
    @param skip_ids: level-1 ids to never process
    @return: a list of file paths to ARD process
    """
    # pylint: disable=R0913, R0914
    # R0913: Too many arguments
    # R0914: Too many local variables

    sat_key = get_aoi_sat_key(region_codes, l1_product)

    # This is used to block reprocessing of reprocessed l1's
    processed_ard_scene_ids = calc_processed_ard_scene_ids(dc, l1_product, sat_key)

    # Don't crash on unknown l1 products
    if l1_product not in PROCESSING_PATTERN_MAPPING:
        msg = " not known to scene select processing filtering. Disabling processing filtering."
        LOGGER.warn(l1_product + msg)

    ancillary_ob = AncillaryFiles(
        brdf_dir=brdfdir,
        viirs_i_path=i_viirsdir,
        viirs_m_path=m_viirsdir,
        viirs_i_secondary_path=i_viirs_secondary_dir,
        viirs_m_secondary_path=m_viirs_secondary_dir,
        wv_dir=wvdir,
        use_viirs_after=use_viirs_after,
    )
    files2process = set({})
    duplicates = 0
    skipped = 0
    uuids2archive = []
    product_start_time, product_end_time = dc.index.datasets.get_product_time_bounds(
        product=l1_product
    )

    if min_date:
        product_start_time = max(product_start_time, min_date)
    if max_date:
        product_end_time = min(product_end_time, max_date)

    # Query month-by-month to make DB queries smaller.
    # Note that we may receive the same dataset multiple times due to boundaries (hence: results as a set)
    for query_range in iter_month_ranges(product_start_time, product_end_time):
        for l1_dataset in dc.index.datasets.search(
            product=l1_product,
            time=query_range,
        ):
            if sat_key == "ls":
                product_id = l1_dataset.metadata.landsat_product_id
                choppedsceneid = utils.chopped_scene_id(
                    l1_dataset.metadata.landsat_scene_id
                )
            elif sat_key == "s2":
                product_id = l1_dataset.metadata.sentinel_tile_id
                # S2 has no equivalent to a scene id
                # I'm using sentinel_tile_id.  This will work for handling interim to final.
                # it will not catch duplicates.
                choppedsceneid = l1_dataset.metadata.sentinel_tile_id
            else:
                raise ValueError(f"Unknown satellite key: {sat_key}")

            region_code = l1_dataset.metadata.region_code
            file_path = utils.calc_file_path(l1_dataset)

            # Set up the logging
            temp_logger = LOGGER.bind(
                landsat_scene_id=product_id,
                dataset_id=str(l1_dataset.id),
                dataset_path=file_path,
            )

            # Filter out the scenes an operator has told us to never process.
            # (this is first: it's the cheapest filter, and the most definitive)
            if product_id in skip_ids:
                skipped += 1
                temp_logger.debug(SCENEREMOVED, **{REASON: "In the skip list"})
                continue

            # Filter out if the processing level is too low
            if l1_product in PROCESSING_PATTERN_MAPPING:
                prod_pattern = PROCESSING_PATTERN_MAPPING[l1_product]
                if not re.match(prod_pattern, product_id):
                    temp_logger.debug(
                        SCENEREMOVED, **{REASON: "Processing level too low"}
                    )
                    continue

            # Filter out if outside area of interest
            if sat_key is not None and region_code not in region_codes[sat_key]:
                kwargs = {
                    REASON: "Region not in AOI",
                    "region_code": region_code,
                }
                temp_logger.debug(SCENEREMOVED, **kwargs)
                continue

            ancill_there, msg = ancillary_ob.ancillary_files(
                l1_dataset.time.end, brdf_tiles(l1_dataset.extent)
            )
            # Continue here if a maturity level of final cannot be produced
            # since the ancillary files are not there
            if filter_ancillary(
                l1_dataset, ancill_there, msg, interim_days_wait, temp_logger
            ):
                continue

            # FIXME remove the hard-coded list
            if exclude_days(days_to_exclude, l1_dataset.time.end):
                kwargs = {
                    DATASETTIMEEND: l1_dataset.time.end,
                    REASON: "This day is excluded.",
                }
                temp_logger.info(SCENEREMOVED, **kwargs)
                continue

            # Filter out duplicate zips
            if file_path in files2process:
                duplicates += 1
                kwargs = {
                    REASON: "Potential multi-granule duplicate file path removed.",
                    "duplicate count": duplicates,
                }
                temp_logger.debug(SCENEREMOVED, **kwargs)
                continue

            if filter_reprocessed_scenes(
                dc,
                l1_dataset,
                processed_ard_scene_ids,
                find_blocked,
                ancill_there,
                uuids2archive,
                choppedsceneid,
                temp_logger,
            ):
                continue

            # WARNING any filter under here will
            # be executed on interim scenes that it is assumed will
            # be processed

            # LOGGER.debug("location:pre dataset_with_final_child")
            # If any child exists that isn't archived
            if dataset_with_final_child(dc, l1_dataset):
                temp_logger.debug(
                    SCENEREMOVED, **{REASON: "Skipping dataset with children"}
                )
                continue

            files2process.add(file_path)

    if skipped:
        LOGGER.info("skip_list_applied", product=l1_product, scenes_skipped=skipped)

    return list(files2process), uuids2archive, duplicates


def _get_path_date(path: str) -> str:
    """
    >>> _get_path_date('/g/data/da82/AODH/USGS/L1/Landsat/C2/135_097/LC81350972022337/LC08_L1GT_135097_20221203_20221212_02_T2.tar')
    '20221203'
    >>> _get_path_date('/g/data/da82/AODH/USGS/L1/Landsat/C2/135_097/LC91350972023268/LC09_L1GT_135097_20230925_20230925_02_T2.tar')
    '20230925'
    >>> _get_path_date('/g/data/fj7/Copernicus/Sentinel-2/MSI/L1C/2022/2022-07/05S140E-10S145E/S2A_MSIL1C_20220706T005721_N0400_R002_T54LWQ_20220706T022422.zip')
    '20220706T005721'
    """
    filename = os.path.basename(path)
    try:
        if filename.upper().startswith("L"):
            return filename.split("_")[3]
        elif filename.upper().startswith("S"):
            return filename.split("_")[2]
    except IndexError:
        pass

    # If the filename doesn't follow that pattern, just sort it last
    return "00000000"


def l1_scenes_to_process(
    outfile: Path,
    products: List[str],
    brdfdir: Path,
    i_viirsdir: Path,
    m_viirsdir: Path,
    i_viirs_secondary_dir: Path,
    m_viirs_secondary_dir: Path,
    wvdir: Path,
    use_viirs_after: datetime.datetime,
    region_codes: Dict,
    scene_limit: int,
    interim_days_wait: int,
    days_to_exclude: List,
    find_blocked: bool,
    min_date: datetime.datetime,
    max_date: datetime.datetime,
    skip_ids: Set[str],
    config: Optional[Path] = None,
) -> Tuple[int, List[str]]:
    """Writes all the files returned from datacube for level1 to a file."""
    # pylint: disable=R0913
    # R0913: Too many arguments
    # pylint: disable=R0914
    # R0914: Too many local variables
    duplicate_count = 0
    uuids2archive_combined = []
    paths_to_process = []

    scene_limit = min(scene_limit, HARD_SCENE_LIMIT)
    with datacube.Datacube(app="ard-scene-select", config=config) as dc:
        for product in products:
            files2process, uuids2archive, duplicates = l1_filter(
                dc,
                product,
                brdfdir=brdfdir,
                i_viirsdir=i_viirsdir,
                m_viirsdir=m_viirsdir,
                i_viirs_secondary_dir=i_viirs_secondary_dir,
                m_viirs_secondary_dir=m_viirs_secondary_dir,
                use_viirs_after=use_viirs_after,
                wvdir=wvdir,
                region_codes=region_codes,
                interim_days_wait=interim_days_wait,
                days_to_exclude=days_to_exclude,
                min_date=min_date,
                max_date=max_date,
                find_blocked=find_blocked,
                skip_ids=skip_ids,
            )
            uuids2archive_combined += uuids2archive
            paths_to_process.extend(files2process)
            duplicate_count += duplicates

    # If we stopped above as soon as we reached the limit we could end up in a situation where
    # only the first product is ever processed.

    # Sort files so most recent acquisitions are processed first.
    # This is to avoid a backlog holding up recent acquisitions
    paths_to_process.sort(key=_get_path_date, reverse=True)

    # TODO: the old code reduced written records by the duplicate count, seemingly for multi-granule to be counted
    #       multiple times. But it also had a comment saying it wouldn't work well with multi-granule...
    l1_count = min(len(paths_to_process), scene_limit)
    with open(outfile, "w") as fid:
        for path in paths_to_process[:l1_count]:
            fid.write(str(path) + "\n")
    return l1_count, uuids2archive_combined


@click.command()
@click.option(
    "--usgs-level1-files",
    type=click.Path(dir_okay=False, file_okay=True),
    help="full path to a text file containing all "
    "the level-1 USGS/ESA entries to be filtered",
)
@click.option(
    "--allowed-codes",
    type=click.Path(dir_okay=False, file_okay=True, exists=True),
    default=utils.DATA_DIR.joinpath(AOI_FILE),
    help="full path to a json file containing path/row and "
    "MGRS tiles to act as a area of interest filter",
)
@click.option(
    "--config",
    type=click.Path(dir_okay=False, file_okay=True),
    help="Full path to a datacube config text file."
    " This describes the ODC database.",
    default=None,
)
@click.option(
    "--products",
    cls=utils.PythonLiteralOption,
    type=list,
    help="List the ODC products to be processed. e.g."
    ' \'["ga_ls5t_level1_3", "usgs_ls8c_level1_1"]\'',
    default=PRODUCTS,
)
@click.option(
    "--workdir",
    type=click.Path(file_okay=False, writable=True),
    help="The base output working directory.",
    default=Path.cwd(),
)
@click.option(
    "--brdfdir",
    type=click.Path(file_okay=False),
    help="The home directory of BRDF data used by scene select.",
    default=DEFAULT_MODIS_DIR,
)
@click.option(
    "--i-viirsdir",
    type=click.Path(file_okay=False),
    help="The home directory of VIIRS data, band I.",
    default=DEFAULT_VIIRS_I_PATH,
)
@click.option(
    "--m-viirsdir",
    type=click.Path(file_okay=False),
    help="The home directory of VIIRS data, band M.",
    default=DEFAULT_VIIRS_M_PATH,
)
@click.option(
    "--i-viirs-secondary-dir",
    type=click.Path(file_okay=False),
    help="The home directory of backup VIIRS data, band I.",
    default=DEFAULT_VIIRS_I_SECONDARY_PATH,
)
@click.option(
    "--m-viirs-secondary-dir",
    type=click.Path(file_okay=False),
    help="The home directory of backup VIIRS data, band M.",
    default=DEFAULT_VIIRS_M_SECONDARY_PATH,
)
@click.option(
    "--use-viirs-after",
    type=click.DateTime(formats=["%Y-%m-%d"]),
    default=str(DEFAULT_USE_VIIRS_AFTER.strftime("%Y-%m-%d")),
    help="Use VIIRS data, not MODIS, for BRDF calcs's after this date."
    " Format: YYYY-MM-DD",
)
@click.option(
    "--wvdir",
    type=click.Path(file_okay=False),
    help="The home directory of water vapour data used by scene select.",
    default=WV_DIR,
)
@click.option(
    "--scene-limit",
    default=1000,
    type=int,
    help="Safety limit: Maximum number of scenes to process in a run. \
Does not work for multigranule zip files.",
)
@click.option(
    "--interim-days-wait",
    default=40,
    type=int,
    help="Maxi days to wait for ancillary data before processing ARD to "
    "an interim maturity level.",
)
@click.option(
    "--days-to-exclude",
    cls=utils.PythonLiteralOption,
    type=list,
    help="List of ranges of dates to not process, "
    "as (start date: end date) with format (yyyy-mm-dd:yyyy-mm-dd). e.g."
    ' \'["2019-12-22:2019-12-25", "2020-08-09:2020-09-03"]\'',
    default=[],
)
@click.option(
    "--skip-list",
    type=click.Path(dir_okay=False, file_okay=True, exists=True),
    default=None,
    help="A CSV of level-1 ids to never process, such as scenes that are known "
    "to fail in the processor. The first column is a landsat_product_id or "
    "sentinel_tile_id; any further columns are ignored, so a reason can be "
    "recorded alongside each id. Skipped scenes don't count towards the "
    "--scene-limit.",
)
@click.option(
    "--run-ard",
    default=False,
    is_flag=True,
    help="Produce ARD scenes by executing the ard_pbs script.",
)
# These are passed on to ard processing
@click.option(
    "--test",
    default=False,
    is_flag=True,
    help="Test job execution (Don't submit the job to the PBS queue).",
)
@click.option(
    "--log-config",
    type=click.Path(dir_okay=False, file_okay=True, exists=True),
    default=utils.DATA_DIR.joinpath(utils.LOG_CONFIG_FILE),
    help="full path to the logging configuration file",
)
@click.option(
    "--yamls-dir",
    type=click.Path(file_okay=False),
    default="",
    help="The base directory for level-1 dataset documents.",
)
@click.option("--stop-logging", default=False, is_flag=True, help="No logs.")
@click.option("--walltime", help="Job walltime in `hh:mm:ss` format.")
@click.option("--email", help="Notification email address.")
@click.option("--project", default="v10", help="Project code to run under.")
@click.option(
    "--logdir",
    type=click.Path(file_okay=False, writable=True),
    help="The base logging and scripts output directory.",
)
@click.option(
    "--jobdir",
    type=click.Path(file_okay=False, writable=True),
    help="The start ard processing directory. Will be made if it does not exist.",
)
@click.option(
    "--pkgdir",
    type=click.Path(file_okay=False, writable=True),
    help="The base output packaged directory.",
)
@click.option(
    "--env",
    type=click.Path(exists=True, readable=True),
    help="Environment script to source.",
)
@click.option(
    "--index-datacube-env",
    type=click.Path(exists=True, readable=True),
    help="Path to the datacube indexing environment. "
    "Add this to index the ARD results.  "
    "If this option is not defined the ARD results "
    "will not be automatically indexed.",
)
@click.option(
    "--workers",
    type=click.IntRange(1, 48),
    help="The number of workers to request per node.",
)
@click.option("--nodes", help="The number of nodes to request.")
@click.option("--memory", help="The memory in GB to request per node.")
@click.option("--jobfs", help="The jobfs memory in GB to request per node.")
@click.option(
    "--find-blocked",
    default=False,
    is_flag=True,
    help="Find l1 scenes with no children that are not getting processed.",
)
@click.option(
    "--start-date",
    type=click.DateTime(formats=["%Y-%m-%d"]),
    default=lambda: datetime.datetime.utcnow() - datetime.timedelta(days=60),
    help="Start date to select (YYYY-MM-DD).",
)
@click.option(
    "--end-date",
    type=click.DateTime(formats=["%Y-%m-%d"]),
    # Default to outside the 48 hour NRT window.
    default=lambda: datetime.datetime.utcnow() - datetime.timedelta(hours=49),
    help="End date to select (YYYY-MM-DD)",
)
@LogMainFunction()
def scene_select(
    usgs_level1_files: str,
    allowed_codes: str,
    config: str,
    products: list,
    logdir: str,
    jobdir: str,
    brdfdir: str,
    i_viirsdir: str,
    m_viirsdir: str,
    i_viirs_secondary_dir: str,
    m_viirs_secondary_dir: str,
    use_viirs_after: datetime.datetime,
    wvdir: str,
    stop_logging: bool,
    log_config: str,
    scene_limit: int,
    interim_days_wait: int,
    days_to_exclude: list,
    skip_list: str,
    run_ard: bool,
    find_blocked: bool,
    start_date: datetime.datetime,
    end_date: datetime.datetime,
    **ard_click_params: dict,
):
    """
    The keys for ard_click_params;
        test: bool,
        workdir: click.Path,
        pkgdir: click.Path,
        env: click.Path,
        workers: int,
        nodes: int,
        memory: int,
        jobfs: int,
        project: str,
        walltime: str,
        email: str

    :return: Nothing
    """
    # pylint: disable=R0913, R0914
    # R0913: Too many arguments
    # R0914: Too many local variables

    # All times default to UTC
    start_date = default_utc(start_date)
    end_date = default_utc(end_date)

    logdir = Path(logdir).resolve()
    # If we write a file we write it in the job dir
    # set up the scene select job dir in the log dir
    if jobdir is None:
        logdir = Path(logdir).resolve()
        jobdir = logdir.joinpath(FMT2.format(jobid=uuid.uuid4().hex[0:6]))
    else:
        jobdir = Path(jobdir).resolve()
    jobdir.mkdir(exist_ok=True)

    if not stop_logging:
        gen_log_file = jobdir.joinpath(GEN_LOG_FILE).resolve()
        fileConfig(
            log_config,
            disable_existing_loggers=False,
            defaults={"genlogfilename": str(gen_log_file)},
        )
    LOGGER.info("scene_select", **locals())

    # logdir is used both  by scene select and ard
    # So put it in the ard parameter dictionary
    ard_click_params["logdir"] = logdir

    # Load after the log call above, so we don't dump the whole list into the log.
    skip_ids = utils.load_skip_list(Path(skip_list)) if skip_list else set()
    if skip_list:
        LOGGER.info("skip_list_loaded", path=str(skip_list), scene_count=len(skip_ids))

    if not usgs_level1_files:
        usgs_level1_files = jobdir.joinpath(ODC_FILTERED_FILE)
        l1_count, uuids2archive = l1_scenes_to_process(
            usgs_level1_files,
            products=products,
            brdfdir=Path(brdfdir).resolve(),
            i_viirsdir=Path(i_viirsdir).resolve(),
            m_viirsdir=Path(m_viirsdir).resolve(),
            i_viirs_secondary_dir=Path(i_viirs_secondary_dir).resolve(),
            m_viirs_secondary_dir=Path(m_viirs_secondary_dir).resolve(),
            use_viirs_after=use_viirs_after,
            wvdir=Path(wvdir).resolve(),
            region_codes=load_aoi(allowed_codes),
            config=config,
            scene_limit=scene_limit,
            min_date=start_date,
            max_date=end_date,
            interim_days_wait=interim_days_wait,
            days_to_exclude=days_to_exclude,
            find_blocked=find_blocked,
            skip_ids=skip_ids,
        )
    else:
        uuids2archive = []
        l1_count = sum(1 for _ in open(usgs_level1_files))

    do_ard(
        ard_click_params, l1_count, usgs_level1_files, uuids2archive, jobdir, run_ard
    )

    LOGGER.info("info", jobdir=str(jobdir))


if __name__ == "__main__":
    scene_select()
