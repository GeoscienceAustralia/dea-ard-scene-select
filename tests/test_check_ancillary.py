#! /usr/bin/env python3

import datetime
from pathlib import Path

try:
    from wagl.hdf5 import H5CompressionFilter  # don't delete, needed 4 plugins
except ModuleNotFoundError:
    # for non-NCI setup
    pass
import pytz

from datacube.utils.geometry import polygon

from scene_select.check_ancillary import AncillaryFiles, brdf_tiles

__all__ = ("H5CompressionFilter",)  # Stop flake8 F401's

BRDF_TEST_DIR = Path(__file__).parent.joinpath("test_data", "BRDF")
VIIRS_I_TEST_DIR = Path(__file__).parent.joinpath("test_data", "VNP43IA1.001")
VIIRS_M_TEST_DIR = Path(__file__).parent.joinpath("test_data", "VNP43MA1.001")
WV_TEST_DIR = Path(__file__).parent.joinpath("test_data", "water_vapour")
TILES = frozenset({"h29v12"})


def test_viirs():
    # I and M for this date
    af_ob = AncillaryFiles(
        viirs_m_path=VIIRS_M_TEST_DIR,
        viirs_i_path=VIIRS_I_TEST_DIR,
        brdf_dir=BRDF_TEST_DIR,
        wv_dir=WV_TEST_DIR,
    )
    a_dt = datetime.datetime(2020, 8, 1, tzinfo=pytz.UTC)
    ymd = a_dt.strftime("%Y.%m.%d")
    ancill_there, msg = af_ob.check_viirs(ymd, TILES)
    assert ancill_there
    assert msg == "", "Unexpectedly, there is a returned message"

    # I_viirs only for this date
    af_ob = AncillaryFiles(
        viirs_m_path=VIIRS_M_TEST_DIR,
        viirs_i_path=VIIRS_I_TEST_DIR,
        brdf_dir=BRDF_TEST_DIR,
        wv_dir=WV_TEST_DIR,
    )
    a_dt = datetime.datetime(2020, 8, 2, tzinfo=pytz.UTC)
    ymd = a_dt.strftime("%Y.%m.%d")
    ancill_there, msg = af_ob.check_viirs(ymd, TILES)
    assert not ancill_there, "Unexpectedly, there is brdf vii I data"
    assert msg != "", "Unexpectedly, there is no returned message"

    # M only for this date
    af_ob = AncillaryFiles(
        viirs_m_path=VIIRS_M_TEST_DIR,
        viirs_i_path=VIIRS_I_TEST_DIR,
        brdf_dir=BRDF_TEST_DIR,
        wv_dir=WV_TEST_DIR,
    )
    a_dt = datetime.datetime(2020, 8, 3, tzinfo=pytz.UTC)
    ymd = a_dt.strftime("%Y.%m.%d")
    ancill_there, msg = af_ob.check_viirs(ymd, TILES)
    assert not ancill_there
    assert not ancill_there, "Unexpectedly, there is brdf vii I data"


def test_ancillaryfiles_local():
    # no water v data for these years
    af_ob = AncillaryFiles(brdf_dir=BRDF_TEST_DIR, wv_dir=WV_TEST_DIR)
    a_dt = datetime.datetime(1944, 6, 4, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert "year" in msg
    assert not ancill_there

    a_dt = datetime.datetime(2018, 6, 4, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert "year" in msg
    assert not ancill_there

    # no water v data - explore more
    a_dt = datetime.datetime(2020, 8, 13, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert "Water vapour" in msg
    assert not ancill_there

    #  water v data - no BRDF
    a_dt = datetime.datetime(2020, 8, 2, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert "BRDF" in msg
    assert not ancill_there

    #  water v data - no BRDF - but that is ok, before BDF started
    a_dt = datetime.datetime(2002, 2, 2, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert ancill_there

    #  water v data  BRDF
    a_dt = datetime.datetime(2020, 8, 1, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert ancill_there

    #  water v data  BRDF - different time zone format
    a_dt = datetime.datetime(2020, 8, 1, tzinfo=datetime.timezone.utc)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert ancill_there


def test_ancillaryfiles_water():
    # BRDF there. last day out of wv data
    af_ob = AncillaryFiles(brdf_dir=BRDF_TEST_DIR, wv_dir=WV_TEST_DIR)
    a_dt = datetime.datetime(2020, 8, 9, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert ancill_there

    #  BRDF there. one day out from wv data
    a_dt = datetime.datetime(2020, 8, 10, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert ancill_there

    #  BRDF there. two days out from wv data
    a_dt = datetime.datetime(2020, 8, 11, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert "Water vapour" in msg
    assert not ancill_there


def test_ancillaryfiles_actual():
    # BRDF there. last day out of wv data
    af_ob = AncillaryFiles()
    a_dt = datetime.datetime(1944, 8, 10, tzinfo=pytz.UTC)
    ancill_there, msg = af_ob.ancillary_files(a_dt, TILES)
    assert not ancill_there
    assert "year" in msg


def test_viirs_secondary():
    af_ob = AncillaryFiles(
        viirs_i_path=VIIRS_I_TEST_DIR,
        viirs_m_path=VIIRS_M_TEST_DIR,
        viirs_m_secondary_path=VIIRS_I_TEST_DIR,
        brdf_dir=BRDF_TEST_DIR,
        wv_dir=WV_TEST_DIR,
    )
    ancill_there, msg = af_ob.check_viirs("2020.08.02", TILES)
    assert not ancill_there
    assert msg != ""

    ancill_there, msg = af_ob.check_viirs("2020.08.03", TILES)
    assert not ancill_there
    assert msg != ""


def test_brdf_day_missing_a_scene_tile():
    af_ob = AncillaryFiles(brdf_dir=BRDF_TEST_DIR, wv_dir=WV_TEST_DIR)
    ancill_there, msg = af_ob.check_modis("2020.08.01", frozenset({"h29v12", "h30v12"}))
    assert not ancill_there
    assert "h30v12" in msg


def test_brdf_tiles():
    canberra = polygon(
        [(149.0, -35.2), (149.2, -35.2), (149.2, -35.4), (149.0, -35.4), (149.0, -35.2)],
        "EPSG:4326",
    )
    assert brdf_tiles(canberra) == {"h30v12"}

    straddling_h29_h30 = polygon(
        [(600000, 6150000), (810000, 6150000), (810000, 5940000), (600000, 5940000), (600000, 6150000)],
        "EPSG:32755",
    )
    assert brdf_tiles(straddling_h29_h30) == {"h29v12", "h30v12"}

    south_of_the_bight_in_h27v13 = polygon(
        [(125.0, -42.0), (126.0, -42.0), (126.0, -43.0), (125.0, -43.0), (125.0, -42.0)],
        "EPSG:4326",
    )
    assert brdf_tiles(south_of_the_bight_in_h27v13) == set()
