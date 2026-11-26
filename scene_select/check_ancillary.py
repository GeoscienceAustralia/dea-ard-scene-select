#!/usr/bin/env python3

import datetime
import math
from functools import lru_cache
from pathlib import Path

try:
    import tables  # This is needed when testing locally
except ModuleNotFoundError:
    pass
import os
import h5py
import numpy
import pandas
import structlog
import re


LOG = structlog.get_logger()
MODIS_START_DATE = datetime.datetime(2002, 7, 1)
DEFAULT_MODIS_DIR = "/g/data/v10/eoancillarydata-2/BRDF/MCD43A1.061"
DEFAULT_VIIRS_I_PATH = "/g/data/v10/eoancillarydata-2/BRDF/VJ243IA1.002"  # viirs_i_path
DEFAULT_VIIRS_M_PATH = "/g/data/v10/eoancillarydata-2/BRDF/VJ243MA1.002"  # viirs_m_path
DEFAULT_VIIRS_I_SECONDARY_PATH = "/g/data/v10/eoancillarydata-2/BRDF/VJ143IA1.002"
DEFAULT_VIIRS_M_SECONDARY_PATH = "/g/data/v10/eoancillarydata-2/BRDF/VJ143MA1.002"
DEFAULT_USE_VIIRS_AFTER = datetime.datetime(2026, 11, 30)
WV_DIR = "/g/data/v10/eoancillarydata-2/water_vapour"
WV_FMT = "pr_wtr.eatm.{year}.*.h5"
WV_PATTERN = r"pr_wtr\.eatm\.\d{4}\.(\d{4}-\d{2}-\d{2}-\d{2})\.h5"
S3_BUCKET = os.environ.get("S3_BUCKET")
SINUSOIDAL = "+proj=sinu +lon_0=0 +x_0=0 +y_0=0 +R=6371007.181 +units=m +no_defs"
TILE_SIZE = math.pi * 6371007.181 / 18
PRODUCED_BRDF_TILES = frozenset(
    {f"h{h}v{v:02d}" for h in range(27, 33) for v in range(9, 14)} - {"h27v13", "h32v13"}
    | {"h22v14", "h27v14"}
)

S3_CLIENT = None
if S3_BUCKET:
    import boto3
    import s3fs
    import logging
    for package in ["botocore", "s3transfer", "urllib3"]:
        logging.getLogger(package).setLevel(logging.WARNING)
        logging.getLogger(package).propagate = True
        
    S3_CLIENT = boto3.client("s3")
    _S3FS = s3fs.S3FileSystem()
    LOG.info(f"Using S3 for ancillary data, reading from bucket {S3_BUCKET}")

def read_h5_table(fid, dataset_name):
    """
    From Wagl. Read a HDF5 `TABLE` as a `pandas.DataFrame`.

    :param fid:
        A h5py `Group` or `File` object from which to read the
        dataset from.

    :param dataset_name:
        A `str` containing the pathname of the dataset location.

    :return:
        Either a `pandas.DataFrame` (Default) or a NumPy structured
        array.
    """

    dset = fid[dataset_name]

    # grab the index names if we have them
    idx = dset.attrs.get("index_names")

    if dset.attrs.get("python_type") == "`Pandas.DataFrame`":
        col_names = dset.dtype.names
        dtypes = [dset.attrs[f"{name}_dtype"] for name in col_names]
        dtype = numpy.dtype(list(zip(col_names, dtypes)))
        data = pandas.DataFrame.from_records(dset[:].astype(dtype), index=idx)
    else:
        data = pandas.DataFrame.from_records(dset[:], index=idx)
    return data


class AncillaryFiles:
    def __init__(
        self,
        brdf_dir=DEFAULT_MODIS_DIR,
        wv_dir=WV_DIR,
        viirs_i_path=DEFAULT_VIIRS_I_PATH,
        viirs_m_path=DEFAULT_VIIRS_M_PATH,
        viirs_i_secondary_path=DEFAULT_VIIRS_I_SECONDARY_PATH,
        viirs_m_secondary_path=DEFAULT_VIIRS_M_SECONDARY_PATH,
        use_viirs_after=DEFAULT_USE_VIIRS_AFTER,
        wv_days_tolerance=1,
    ):
        self.brdf_path = Path(brdf_dir)
        self.wv_path = Path(wv_dir)  # water_vapour_dir
        self.viirs_i_path = Path(viirs_i_path)
        self.viirs_m_path = Path(viirs_m_path)
        self.viirs_i_secondary_path = Path(viirs_i_secondary_path)
        self.viirs_m_secondary_path = Path(viirs_m_secondary_path)
        self.use_viirs_after = use_viirs_after
        self.max_tolerance = -datetime.timedelta(days=wv_days_tolerance)

    @lru_cache(maxsize=20000)
    def brdf_day_tiles(self, ymd, base_path):
        brdf_day_of_interest = base_path.joinpath(ymd)
        LOG.debug(f"Searching for folder  {brdf_day_of_interest}")
        return frozenset(
            name.split(".")[2]
            for name in self._list_dir(brdf_day_of_interest)
            if name.endswith(".h5") and not name.startswith(".")
        )

    def check_modis(self, ymd, tiles):
        missing = tiles - self.brdf_day_tiles(ymd, self.brdf_path)
        if not missing:
            return True, ""
        else:
            return False, f"MODIS BRDF data for {ymd} is missing tiles {sorted(missing)}."

    def check_viirs(self, ymd, tiles):
        missing = (tiles - self.brdf_day_tiles(ymd, self.viirs_i_path)) | (
            tiles - self.brdf_day_tiles(ymd, self.viirs_m_path)
        )
        if not missing:
            return True, ""
        else:
            return False, f"VIIRS BRDF data for {ymd} is missing tiles {sorted(missing)}."

    def ancillary_files(self, acquisition_datetime, tiles):
        a_year = acquisition_datetime.year
        s = str(self.wv_path).lstrip("/")
        files = _S3FS.glob(
            f"s3://{S3_BUCKET}/{s}/{WV_FMT.format(year=a_year)}"
        )
        if not files:
            return (
                False,
                "No water vapour data for year {}.".format(a_year),
            )

        pattern = re.compile(WV_PATTERN)
        latest_wv_file = max(
            files,
            key=lambda file: datetime.datetime.strptime(
                pattern.search(file).group(1),
                "%Y-%m-%d-%H",
            ),
        )

        if not Path(latest_wv_file).exists():
            _S3FS.get(latest_wv_file, latest_wv_file)

        with h5py.File(latest_wv_file, "r") as fid:
            index = read_h5_table(fid, "INDEX")

        # Removing timezone info since different UTC formats were clashing.
        acquisition_datetime = acquisition_datetime.replace(tzinfo=None)

        delta = index.timestamp - acquisition_datetime
        afilter = (delta < datetime.timedelta()) & (delta > self.max_tolerance)
        result = delta[afilter]

        if result.shape[0] == 0:
            return (
                False,
                "Water vapour data for {} does not exist.".format(acquisition_datetime),
            )
        else:
            ymd = acquisition_datetime.strftime("%Y.%m.%d")
            if acquisition_datetime < MODIS_START_DATE:
                return True, ""
            elif acquisition_datetime.date() <= self.use_viirs_after.date():
                return self.check_modis(ymd, tiles)
            else:
                # use viirs
                return self.check_viirs(ymd, tiles)
        
    def _to_s3_key(self, path: Path) -> str:
        # Remove the leading slash if present.
        return str(path).lstrip("/")


    def _list_dir(self, path: Path) -> list:
        """List children of the given path, either locally or in S3, depending on configuration."""
        if S3_CLIENT:
            s3_path = self._to_s3_key(path) + "/"
            LOG.debug(f"Listing S3 path at {s3_path}")
            response = S3_CLIENT.list_objects_v2(Bucket=S3_BUCKET, Prefix=s3_path)
            return [Path(obj["Key"]).name for obj in response.get("Contents", [])]
        elif path.is_dir():
            return os.listdir(path)
        else:
            return []


def brdf_tiles(extent):
    left, bottom, right, top = extent.to_crs(SINUSOIDAL).boundingbox
    return PRODUCED_BRDF_TILES & {
        f"h{h:02d}v{v:02d}"
        for h in range(math.floor(left / TILE_SIZE) + 18, math.floor(right / TILE_SIZE) + 19)
        for v in range(math.floor(-top / TILE_SIZE) + 9, math.floor(-bottom / TILE_SIZE) + 10)
    }


if __name__ == "__main__":
    pass
