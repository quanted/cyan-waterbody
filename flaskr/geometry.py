import warnings

warnings.simplefilter(action='ignore', category=FutureWarning)

import fiona
import os
import threading
import geopandas as gpd
import random
import requests
import json
import numpy as np
from shapely.geometry import Polygon, MultiPolygon, Point
from pyproj import Proj, transform

import time

WATERBODY_DBF = os.path.join(os.getenv("WATERBODY_DBF", "D:\\data\cyan_rare\\mounts\\geometry"), "waterbodies_9.dbf")
COUNTY_DBF = os.path.join(os.getenv("COUNTY_DBF", "D:\\data\cyan_rare\\mounts\\geometry"), "cb_2020_us_county_500k.dbf")
STATE_DBF = os.path.join(os.getenv("STATE_DBF", "D:\\data\cyan_rare\\mounts\\geometry"), "cb_2020_us_state_500k.dbf")
TRIBE_DBF = os.path.join(os.getenv("TRIBE_DBF", "D:\\data\cyan_rare\\mounts\\geometry"), "cb_2020_us_aiannh_500k.dbf")


# ---------------------------------------------------------------------------------------------
# Waterbody attribute index
# Looking up a waterbody's row (fid), area or name used to read the whole waterbody shapefile,
# geometry included, on every request (~20 s per /waterbody/data/ and /waterbody/search/ call).
# The index holds just the attributes those lookups need. It's built once per worker process,
# on first use, reading attributes only, and is replaced when the worker is recycled
# (uwsgi max-worker-lifetime), so a new shapefile is picked up within the hour.
# ---------------------------------------------------------------------------------------------
_INDEX_FIELDS = ["OBJECTID", "GNIS_NAME", "c_lat", "c_lng", "AREASQKM", "STATE_ABBR"]
_index_lock = threading.Lock()
_index = None


def _summary(properties):
    return {
        "name": properties["GNIS_NAME"],
        "objectid": int(properties["OBJECTID"]),
        "centroid_lat": float(properties["c_lat"]),
        "centroid_lng": float(properties["c_lng"]),
        "areasqkm": float(properties["AREASQKM"]),
        "state_abbr": properties["STATE_ABBR"]
    }


def _waterbody_index():
    global _index
    if _index is None:
        with _index_lock:
            if _index is None:
                t0 = time.time()
                rows = []  # (OBJECTID, fid, summary) in file order
                with fiona.open(WATERBODY_DBF, ignore_geometry=True, include_fields=_INDEX_FIELDS) as waterbodies:
                    for f in waterbodies:
                        summary = _summary(f["properties"])
                        rows.append((summary["objectid"], int(f["id"]), summary))
                by_objectid = {}
                for oid, fid, summary in rows:
                    by_objectid.setdefault(oid, (fid, summary))  # first row wins, like the old scan
                # published only once complete: other threads read _index without taking the lock
                _index = {
                    "rows": rows,
                    "by_objectid": by_objectid,
                    "names": [((summary["name"] or "").lower(), summary) for _, _, summary in rows],
                }
                print(f"Waterbody index built: {len(rows)} waterbodies in {round(time.time() - t0, 3)} sec")
    return _index


def get_waterbody_area(objectid: int):
    """
    Surface area (km^2) of a waterbody, from the attribute index. KeyError if it isn't in the shapefile.
    """
    return _waterbody_index()["by_objectid"][int(objectid)][1]["areasqkm"]


def get_waterbody_fids(return_dict: bool = False):
    rows = _waterbody_index()["rows"]
    if return_dict:
        return {oid: fid for oid, fid, _ in rows}
    return [(oid, fid) for oid, fid, _ in rows]


def get_waterbody_by_fids(fid: int = None, fids: list = None, tojson: bool = False, name_only: bool = False):
    features = []
    names = {}

    if fid is None and fids is None:
        return features
    if tojson:
        with fiona.open(WATERBODY_DBF) as waterbodies:
            crs = waterbodies.crs
            if fid is not None:
                f = waterbodies.get(fid)
                features.append(f)
            if fids is not None:
                for _fid in fids:
                    f = waterbodies.get(_fid)
                    features.append(f)
            geojson = []
            for feature in features:
                if feature["geometry"]["type"] == "MultiPolygon":
                    poly_geos = []
                    for p in feature["geometry"]["coordinates"]:
                        poly_geos.append(Polygon(p[0]))
                    poly = gpd.GeoSeries(MultiPolygon(poly_geos), crs=crs)
                else:
                    poly = gpd.GeoSeries(Polygon(feature["geometry"]["coordinates"][0]), crs=crs)
                geojson.append(poly.to_json())
            return geojson
    else:
        with fiona.open(WATERBODY_DBF) as waterbodies:
            crs = waterbodies.crs

            if fid is not None:
                f = waterbodies.get(fid)
                features.append(f)
                names[int(f["properties"]["OBJECTID"])] = f["properties"]["GNIS_NAME"]
            if fids is not None:
                for _fid in fids:
                    f = waterbodies.get(_fid)
                    features.append(f)
                    names[int(f["properties"]["OBJECTID"])] = f["properties"]["GNIS_NAME"]
        if name_only:
            return names
        return features, crs


def get_waterbody(objectid: int = None, objectids: list = None, tojson: bool = False, all: bool = False):
    features = []
    if tojson:
        with fiona.open(WATERBODY_DBF) as waterbodies:
            crs = waterbodies.crs
            for f in waterbodies:
                if objectid:
                    if objectid == f["properties"]["OBJECTID"]:
                        features.append(f)
                        break
                elif objectids:
                    if f["properties"]["OBJECTID"] in objectids:
                        features.append(f)
                        continue
                else:
                    features.append(f)
            geojson = []
            for feature in features:
                if feature["geometry"]["type"] == "MultiPolygon":
                    poly_geos = []
                    for p in feature["geometry"]["coordinates"]:
                        poly_geos.append(Polygon(p[0]))
                    poly = gpd.GeoSeries(MultiPolygon(poly_geos), crs=crs)
                else:
                    poly = gpd.GeoSeries(Polygon(feature["geometry"]["coordinates"][0]), crs=crs)
                geojson.append(poly.to_json())
            return geojson
    else:
        i = 0
        features_list = []
        with fiona.open(WATERBODY_DBF) as waterbodies:
            crs = waterbodies.crs
            for f in waterbodies:
                i += 1
                if objectid:
                    if objectid == f["properties"]["OBJECTID"]:
                        features.append(f)
                        break
                elif objectids:
                    if f["properties"]["OBJECTID"] in objectids:
                        features.append(f)
                        continue
                elif all:
                    features_list.append(f)
                else:
                    features.append(f)
        if all:
            feature_dict = {
                "type": "FeatureCollection",
                "features": features_list
            }
            features = gpd.GeoDataFrame.from_features(feature_dict, crs=crs)
        return features, crs


def get_waterbody_byname(gnis_name: str):
    gnis_name = gnis_name.replace('\'', "").replace('\"', "").lower()
    if not gnis_name.strip():
        return []  # an empty name matched every waterbody in the country
    # same matching and order as reading the shapefile, from the in-memory index
    return [dict(summary) for name, summary in _waterbody_index()["names"] if gnis_name in name]


def get_waterbody_byID(id: int, fid: int = None):
    if id is None and fid is None:
        return {}
    waterbody = []
    t0 = time.time()
    if not fid:
        found = _waterbody_index()["by_objectid"].get(int(id))
        if found:
            waterbody = [dict(found[1])]
    else:
        with fiona.open(WATERBODY_DBF) as waterbodies:
            f = waterbodies.get(fid)
            if int(f["properties"]["OBJECTID"]) == id:
                wb = {
                    "name": f["properties"]["GNIS_NAME"],
                    "objectid": int(f["properties"]["OBJECTID"]),
                    "centroid_lat": float(f["properties"]["c_lat"]),
                    "centroid_lng": float(f["properties"]["c_lng"]),
                    "areasqkm": float(f["properties"]["AREASQKM"]),
                    "state_abbr": f["properties"]["STATE_ABBR"]
                }
                waterbody = [wb]
            else:
                return get_waterbody_byID(id=id)
    t1 = time.time()
    print(f"Search runtime: {round(t1 - t0, 3)} sec")
    return waterbody


def get_waterbody_properties(objectid: int, fid: int = None):
    metadata = {}
    with fiona.open(WATERBODY_DBF) as waterbodies:
        if fid:
            f = waterbodies.get(fid)
            if objectid == int(f["properties"]["OBJECTID"]):
                metadata = f["properties"]
            else:
                return get_waterbody_properties(objectid=objectid)
        else:
            for f in waterbodies:
                if objectid == int(f["properties"]["OBJECTID"]):
                    metadata = f["properties"]
                    break
    return metadata


def get_waterbody_objectids():
    objectids = []
    with fiona.open(WATERBODY_DBF) as waterbodies:
        for f in waterbodies:
            objectids.append(int(f["properties"]["OBJECTID"]))
    return objectids


def get_waterbody_count():
    n = 0
    with fiona.open(WATERBODY_DBF) as waterbodies:
        n = len(waterbodies)
    return n


def get_county_boundary(geoid, retry: bool = False):
    geoid_alt = geoid.zfill(5)
    with fiona.open(COUNTY_DBF) as counties:
        crs = counties.crs
        for c in counties:
            if geoid == c["properties"]["GEOID"] or geoid_alt == c["properties"]["GEOID"]:
                return c, crs
    return None, None


def get_state_boundary(state):
    with fiona.open(STATE_DBF) as states:
        crs = states.crs
        for c in states:
            if state == c["properties"]["STUSPS"]:
                return c, crs
    return None, None


def get_tribe_boundary(tribe):
    tribe_alt = tribe.zfill(4)
    with fiona.open(TRIBE_DBF) as tribes:
        crs = tribes.crs
        for c in tribes:
            if tribe == c["properties"]["GEOID"] or tribe_alt == c["properties"]["GEOID"]:
                return c, crs
    return None, None


def get_waterbody_elevation(fid: int, n: int = 10, delay: int = 2, countdown: int = 0):
    waterbody, crs = get_waterbody_by_fids(fid=fid)
    waterbody = waterbody[0]
    if waterbody["geometry"]["type"] == "MultiPolygon":
        poly_geos = []
        for p in waterbody["geometry"]["coordinates"]:
            poly_geos.append(Polygon(p[0]))
        poly = gpd.GeoSeries(MultiPolygon(poly_geos), crs=crs)
    else:
        poly = gpd.GeoSeries(Polygon(waterbody["geometry"]["coordinates"][0]), crs=crs)
    points = []
    m = 0
    poly_bounds = poly.geometry.bounds
    while m < n:
        point = Point(random.uniform(poly_bounds['minx'][0], poly_bounds['maxx'][0]),
                      random.uniform(poly_bounds['miny'][0], poly_bounds['maxy'][0]))
        if poly.contains(point)[0]:
            points.append(point)
            m += 1
    del poly
    missing_data = -9999
    bad_request = -9998
    elevations = []
    for point in points:
        query_url = f"https://nationalmap.gov/epqs/pqs.php?x={point.x}&y={point.y}&units=Feet&output=json"
        try:
            response = json.loads(requests.get(query_url).content)
        except Exception:
            if countdown == 0:
                return bad_request, fid
            time.sleep(delay)
            return get_waterbody_elevation(fid=fid, delay=delay + 2, countdown=countdown - 1)
        elev = response["USGS_Elevation_Point_Query_Service"]["Elevation_Query"]["Elevation"]
        if elev != '-1000000':
            elevations.append(elev)
    if len(elevations) == 0:
        return missing_data, fid
    del points
    min_elevation = round(np.min(elevations), 2)
    return fid, min_elevation


def convert_coordinates(x, y, in_crs, out_crs='4326'):
    in_proj = Proj(init=in_crs)
    out_proj = Proj(init=f'epsg:{out_crs}')
    new_x, new_y = transform(in_proj, out_proj, x, y)
    return new_x, new_y