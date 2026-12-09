"""
Tests for the cached waterbody attribute index in flaskr/geometry.py. Each lookup is checked
against the full-shapefile scan it replaced, on a small generated shapefile.

    pip install fiona==1.9.4 geopandas==0.13.2 shapely pyproj requests pytest
    python -m pytest -q tests/test_waterbody_index.py
"""
import importlib.util
import os
import threading
from unittest import mock

import fiona
import pytest
from fiona.crs import CRS

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

NAMES = ["Lake Okeechobee", "Clear Lake", "Lake Tahoe", "Big Bear Lake", "clearwater reservoir",
         "Lake O'Brien", "Mud Lake", "Mud Pond", "LAKE MEAD", ""]
STATES = ["FL", "CA", "NV", "OR", "TX"]


def _feature(i):
    x, y = -120 + i * 0.1, 35 + i * 0.05
    ring = [(x, y), (x + 0.05, y), (x + 0.05, y + 0.05), (x, y + 0.05), (x, y)]
    return {
        "geometry": {"type": "Polygon", "coordinates": [ring]},
        "properties": {
            "OBJECTID": 100000 + i * 7,
            "GNIS_NAME": NAMES[i % len(NAMES)],
            "c_lat": y + 0.025,
            "c_lng": x + 0.025,
            "AREASQKM": round(1.5 + i * 0.37, 3),
            "STATE_ABBR": STATES[i % len(STATES)],
            "OTHER": "not indexed",
        },
    }


@pytest.fixture(scope="module")
def shapefile_dir(tmp_path_factory):
    folder = tmp_path_factory.mktemp("geometry")
    schema = {"geometry": "Polygon", "properties": {
        "OBJECTID": "int", "GNIS_NAME": "str:80", "c_lat": "float", "c_lng": "float",
        "AREASQKM": "float", "STATE_ABBR": "str:2", "OTHER": "str:20"}}
    with fiona.open(str(folder / "waterbodies_9.shp"), "w", driver="ESRI Shapefile",
                    crs=CRS.from_epsg(4326), schema=schema) as dst:
        for i in range(60):
            dst.write(_feature(i))
    return str(folder)


@pytest.fixture
def geometry(shapefile_dir):
    """A fresh copy of flaskr/geometry.py (empty index) reading the generated shapefile."""
    with mock.patch.dict(os.environ, {"WATERBODY_DBF": shapefile_dir}):
        spec = importlib.util.spec_from_file_location("geometry_under_test",
                                                      os.path.join(ROOT, "flaskr", "geometry.py"))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    return module


# ---- the full scans the index replaced (as they were before this change)
def _old_summary(f):
    return {"name": f["properties"]["GNIS_NAME"], "objectid": int(f["properties"]["OBJECTID"]),
            "centroid_lat": float(f["properties"]["c_lat"]), "centroid_lng": float(f["properties"]["c_lng"]),
            "areasqkm": float(f["properties"]["AREASQKM"]), "state_abbr": f["properties"]["STATE_ABBR"]}


def old_fids(path, return_dict=False):
    results = {} if return_dict else []
    with fiona.open(path) as waterbodies:
        for f in waterbodies:
            if return_dict:
                results[int(f["properties"]["OBJECTID"])] = int(f["id"])
            else:
                results.append((int(f["properties"]["OBJECTID"]), int(f["id"])))
    return results


def old_byname(path, gnis_name):
    gnis_name = gnis_name.replace('\'', "").replace('\"', "")
    with fiona.open(path) as waterbodies:
        return [_old_summary(f) for f in waterbodies
                if gnis_name.lower() in (f["properties"]["GNIS_NAME"] or "").lower()]


def old_byid(path, objectid):
    with fiona.open(path) as waterbodies:
        for f in waterbodies:
            if objectid == int(f["properties"]["OBJECTID"]):
                return [_old_summary(f)]
    return []


# ---- tests
def test_fids_match_full_scan(geometry):
    assert geometry.get_waterbody_fids() == old_fids(geometry.WATERBODY_DBF)
    assert geometry.get_waterbody_fids(return_dict=True) == old_fids(geometry.WATERBODY_DBF, return_dict=True)


@pytest.mark.parametrize("query", ["lake", "Lake", "CLEAR", "mud", "o'brien", "OBrien", '"Mead"', "zzz", "e"])
def test_byname_matches_full_scan(geometry, query):
    assert geometry.get_waterbody_byname(query) == old_byname(geometry.WATERBODY_DBF, query)


@pytest.mark.parametrize("query", ["", "   ", "''"])
def test_byname_empty_query_returns_nothing(geometry, query):
    assert geometry.get_waterbody_byname(query) == []


def test_byname_results_are_copies(geometry):
    geometry.get_waterbody_byname("tahoe")[0]["name"] = "changed"
    assert geometry.get_waterbody_byname("tahoe")[0]["name"] == "Lake Tahoe"


@pytest.mark.parametrize("objectid", [100000, 100007, 100000 + 59 * 7, 123])
def test_byid_without_fid_matches_full_scan(geometry, objectid):
    assert geometry.get_waterbody_byID(id=objectid) == old_byid(geometry.WATERBODY_DBF, objectid)


def test_byid_with_fid_still_reads_that_row(geometry):
    fids = geometry.get_waterbody_fids(return_dict=True)
    assert geometry.get_waterbody_byID(id=100014, fid=fids[100014]) == old_byid(geometry.WATERBODY_DBF, 100014)
    # wrong fid falls back to the lookup by id
    assert geometry.get_waterbody_byID(id=100014, fid=fids[100021]) == old_byid(geometry.WATERBODY_DBF, 100014)


def test_area_matches_shapefile_row(geometry):
    fids = geometry.get_waterbody_fids(return_dict=True)
    for objectid in (100000, 100035, 100000 + 59 * 7):
        features, _ = geometry.get_waterbody_by_fids(fids[objectid])
        assert geometry.get_waterbody_area(objectid) == features[0]["properties"]["AREASQKM"]
    with pytest.raises(KeyError):
        geometry.get_waterbody_area(123)


def test_index_reads_attributes_only_and_once(geometry):
    real_open = fiona.open
    calls = []

    def counting_open(*args, **kwargs):
        calls.append(kwargs)
        return real_open(*args, **kwargs)

    with mock.patch.object(geometry.fiona, "open", side_effect=counting_open):
        for _ in range(5):
            geometry.get_waterbody_fids()
            geometry.get_waterbody_byname("lake")
            geometry.get_waterbody_byID(id=100007)
            geometry.get_waterbody_area(100007)
    assert len(calls) == 1
    assert calls[0]["ignore_geometry"] is True
    assert set(calls[0]["include_fields"]) == set(geometry._INDEX_FIELDS)


def test_concurrent_first_use_builds_once(geometry):
    real_open = fiona.open
    builds = []
    start = threading.Barrier(16)
    results = []

    def counting_open(*args, **kwargs):
        builds.append(1)
        return real_open(*args, **kwargs)

    def worker():
        start.wait()
        results.append(len(geometry.get_waterbody_fids()))

    with mock.patch.object(geometry.fiona, "open", side_effect=counting_open):
        threads = [threading.Thread(target=worker) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert len(builds) == 1
    assert results == [60] * 16
