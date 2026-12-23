"""
Export: Base Year Parcels + Existing Zoning
=============================================

Produces a shapefile (or GeoJSON) extract of BAUS parcels joined to their
existing (base) zoning assignment. Every input file and join is called out
below so the source/methodology is fully transparent and reproducible by
anyone with access to the same inputs.

Source files (all paths are derived from RUN_SETUP_FILE below, except #4 which
is not referenced by run_setup):

  1. Parcels table (attributes + geom_id<->parcel_id crosswalk)
       <inputs_dir>/basis_inputs/parcels_buildings_agents/2015_09_01_bayarea_v3.h5
       (HDF5 key "parcels")
       -- same file/table read by baus/datasources.py::parcels()

  2. Zoning category lookup (max_dua, max_far, max_height, allowed use codes)
       <inputs_dir>/basis_inputs/zoning/<run_setup: zoning_lookup_file>
       -- same file read by baus/datasources.py::zoning_lookup()

  3. Parcel -> zoning category assignment
       <inputs_dir>/basis_inputs/zoning/<run_setup: zoning_file>
       -- same file read by baus/datasources.py::zoning_existing(), which:
            a. is keyed on geom_id (not its own PARCEL_ID column)
            b. is joined (inner) to the zoning lookup (#2) on zoning_id
            c. is re-keyed from geom_id to parcel_id using the crosswalk carried
               on the parcels table (#1)
          This script replicates that exact sequence -- see
          baus/utils.py::geom_id_to_parcel_id() for the production logic being
          mirrored in geom_id_to_parcel_id() below.

  4. Parcel polygon geometry (NOT used by the BAUS model itself -- the model only
     carries parcel x/y centroids; this is pulled in solely so this export can
     include geometry)
       M:/urban_modeling/baus/BAUS Inputs/basis_inputs/parcels_buildings_agents
       /urbansim_parcels_topo_fix.parquet
     This file also carries `county`/`jurisdiction` columns -- the same two
     columns (same underlying data, different file format) read by
     baus/datasources.py::parcels_jurisdiction() from the sibling .csv version of
     this file.

Every load/join step below logs row counts so any rows added or dropped (e.g. by
the inner join in step 3b, or parcels with no matching geometry) are visible in
the console/log output rather than happening silently. After writing, the script
re-opens the output to confirm it has a valid CRS (catching a missing/empty .prj
sidecar immediately) and prints every sidecar file that makes up the output, so
none get left behind if it's later copied/moved by hand.

Usage
-----
    # 1) First pass: see everything that's available before deciding what to keep
    python export_baseyear_zoning.py --list-columns

    # 2) Export the trimmed set of columns (edit OUTPUT_COLUMNS below, or pass --columns)
    python export_baseyear_zoning.py --out baseyear_zoning.shp

    # GeoJSON instead of shapefile:
    python export_baseyear_zoning.py --out baseyear_zoning.geojson
"""

import argparse
import glob
import logging
import os

import fiona
import numpy as np
import pandas as pd
import geopandas as gpd
import yaml
from shapely import wkb

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger(__name__)

# BAUS run_setup YAML defining which zoning input files to join. This script is
# only ever run against this one scenario's inputs.
RUN_SETUP_FILE = "run_setup_PBA50_FinalBlueprint.yaml"

# Parcel polygon geometry source -- see file header note #4 above. Not part of
# run_setup because the model itself doesn't use parcel polygons.
PARCEL_GEOMETRY_PARQUET = (
    r"M:\urban_modeling\baus\BAUS Inputs\basis_inputs\parcels_buildings_agents"
    r"\urbansim_parcels_topo_fix.parquet"
)

# Final set of columns to keep in the exported extract ("geometry" is always kept).
#
#   zoning      The zoning name/code 
#   zoning_id   Integer ID for zoning
#   max_dua, max_far, max_height
#               The maximum Dwelling Units per Acre (DUA), Floor Area Ratio (FAR), 
#               or building height allowed by zoning.
#   HS, HT, HM, OF, HO, SC, IL, IW, IH, RS, RB, MR, MT, ME
#               Building type codes allowed by this zoning (each one is also its
#               own top-level "building_category" in the source lookup below).
#               Per MTC's official UrbanSim Building Types lookup:
#               https://data.bayareametro.gov/Equivalencies/UrbanSim-Building-Types/a6fp-zvby
#                 HS  single family residential
#                 HT  townhomes
#                 HM  multi family residential
#                 OF  office
#                 HO  hotel
#                 SC  k12 school
#                 IL  light industrial
#                 IW  warehouse or logistics
#                 IH  heavy industrial
#                 RS  retail general
#                 RB  retail big box or regional
#                 MR  mixed use residential focused
#                 MT  mixed use industrial focused -- "not used much" per the
#                     lookup's own comments
#                 ME  mixed use employment focused
OUTPUT_COLUMNS = [
    "parcel_id", "county", "juris_id", "zoning_id", "zoning",
    "max_dua", "max_far", "max_height",
    "HS", "HT", "HM", "OF", "HO", "SC", "IL", "IW", "IH", "RS", "RB", "MR", "MT", "ME",
]


def load_run_setup(run_setup_path):
    with open(run_setup_path) as f:
        return yaml.safe_load(f)


def load_parcels(inputs_dir):
    """Parcels table: parcel_id index, geom_id crosswalk column. Read straight
    from the same H5 key the live model reads (baus/datasources.py::parcels)."""
    h5_path = os.path.join(
        inputs_dir, "basis_inputs", "parcels_buildings_agents", "2015_09_01_bayarea_v3.h5"
    )
    logger.info("Loading parcels from: %s", h5_path)
    with pd.HDFStore(h5_path, mode="r") as store:
        df = store["parcels"]
    logger.info("  %s parcels loaded (index=%s)", f"{len(df):,}", df.index.name)
    return df


def load_zoning_lookup(inputs_dir, run_setup):
    file_path = os.path.join(inputs_dir, "basis_inputs", "zoning", run_setup["zoning_lookup_file"])
    logger.info("Loading zoning lookup from: %s", file_path)
    df = pd.read_csv(file_path, dtype={"id": np.int64}, index_col="id")
    logger.info("  %s zoning categories loaded", f"{len(df):,}")
    return df


def geom_id_to_parcel_id(df, parcels):
    """Mirrors baus/utils.py::geom_id_to_parcel_id() verbatim: re-indexes a
    dataframe keyed on geom_id to be keyed on parcel_id, using the crosswalk
    carried on the parcels table."""
    s = parcels["geom_id"]
    s = pd.Series(s.index, index=s.values)  # invert: index=geom_id, value=parcel_id

    df = df.copy()
    df["new_index"] = s.loc[df.index]
    dropped = int(df["new_index"].isna().sum())
    if dropped:
        logger.warning(
            "  Dropping %s rows with no matching parcel_id for their geom_id", dropped
        )
    df = df.dropna(subset=["new_index"])
    df["new_index"] = df["new_index"].astype("int64")
    df = df.set_index("new_index", drop=True)
    df.index.name = "parcel_id"
    return df


def load_zoning_existing(inputs_dir, run_setup, parcels, zoning_lookup):
    """Replicates baus/datasources.py::zoning_existing() exactly: reads the
    parcel->zoning assignment file (keyed on geom_id), inner-joins the zoning
    category lookup on zoning_id, then re-keys from geom_id to parcel_id."""
    file_path = os.path.join(inputs_dir, "basis_inputs", "zoning", run_setup["zoning_file"])
    logger.info("Loading zoning parcels from: %s", file_path)
    df = pd.read_csv(
        file_path,
        dtype={"geom_id": np.int64, "PARCEL_ID": np.int64, "zoning_id": np.int64},
        index_col="geom_id",
    )
    logger.info("  %s zoning/parcel (geom_id) rows loaded", f"{len(df):,}")

    before = len(df)
    # Note: default pandas merge is an inner join, matching the production code
    # in datasources.py exactly -- geom_ids with no matching zoning_id are dropped.
    df = pd.merge(df, zoning_lookup, left_on="zoning_id", right_index=True)
    logger.info(
        "  %s rows after inner-joining zoning_lookup on zoning_id (%s dropped)",
        f"{len(df):,}", f"{before - len(df):,}",
    )

    df = geom_id_to_parcel_id(df, parcels)
    logger.info("  %s rows after re-keying geom_id -> parcel_id", f"{len(df):,}")
    return df


def load_parcel_geometry(parquet_path):
    """Parcel polygon geometry + county/jurisdiction, keyed on parcel_id, decoded
    from WKB. See file header note #4 -- this is not part of the BAUS model's own
    inputs, only pulled in here to support exporting geometry."""
    logger.info("Loading parcel geometry from: %s", parquet_path)
    df = pd.read_parquet(
        parquet_path, columns=["parcel_id", "county", "jurisdiction", "geometry"]
    )
    before = len(df)
    df = df.dropna(subset=["parcel_id", "geometry"])
    if len(df) != before:
        logger.warning(
            "  Dropped %s rows with missing parcel_id/geometry", before - len(df)
        )
    df["parcel_id"] = df["parcel_id"].astype("int64")
    df["geometry"] = df["geometry"].apply(wkb.loads)
    df = df.set_index("parcel_id")
    logger.info("  %s parcel geometries loaded", f"{len(df):,}")
    return df


def build_extract(inputs_dir, run_setup):
    """Build the full "extract": one row per parcel, with every parcel attribute,
    zoning column, and polygon geometry joined in (before any column trimming).
    This is the in-memory result that main() later trims to OUTPUT_COLUMNS/
    --columns and writes out as the deliverable file."""
    parcels = load_parcels(inputs_dir)
    zoning_lookup = load_zoning_lookup(inputs_dir, run_setup)
    zoning = load_zoning_existing(inputs_dir, run_setup, parcels, zoning_lookup)

    logger.info("Joining parcel attributes to zoning (left join, on parcel_id)...")
    extract = zoning.join(parcels, how="left", rsuffix="_parcels")
    logger.info("  %s rows after joining parcel attributes", f"{len(extract):,}")

    geometry = load_parcel_geometry(PARCEL_GEOMETRY_PARQUET)
    logger.info("Joining parcel polygon geometry (left join, on parcel_id)...")
    extract = extract.join(geometry, how="left")
    missing_geom = int(extract["geometry"].isna().sum())
    if missing_geom:
        logger.warning(
            "  %s rows have no polygon geometry available", f"{missing_geom:,}"
        )

    extract = extract.reset_index()  # parcel_id index -> column
    return gpd.GeoDataFrame(extract, geometry="geometry", crs="EPSG:4326")


DRIVER_BY_EXTENSION = {
    ".geojson": "GeoJSON",
    ".json": "GeoJSON",
    ".shp": "ESRI Shapefile",
}


def driver_for_path(out_path):
    ext = os.path.splitext(out_path)[1].lower()
    try:
        return DRIVER_BY_EXTENSION[ext]
    except KeyError:
        raise SystemExit(
            f"Unrecognized output extension '{ext}'. Use one of: {sorted(DRIVER_BY_EXTENSION)}"
        )


def check_shapefile_field_names(gdf):
    """The ESRI Shapefile driver silently truncates field names to 10 characters,
    which can make two distinct columns collide. Surface that up front instead of
    letting it happen silently in the output."""
    truncated = {}
    for col in gdf.columns:
        if col == "geometry":
            continue
        short = col[:10]
        truncated.setdefault(short, []).append(col)

    renamed = {cols[0]: short for short, cols in truncated.items() if len(cols[0]) > 10}
    for original, short in renamed.items():
        logger.warning("  Shapefile field name '%s' will be truncated to '%s'", original, short)

    collisions = {short: cols for short, cols in truncated.items() if len(cols) > 1}
    if collisions:
        raise SystemExit(
            "Refusing to write shapefile: these columns collide once truncated to 10 "
            f"characters: {collisions}. Rename/drop columns via --columns, or use "
            "a .geojson output instead."
        )


def verify_output(out_path):
    """Re-open the file we just wrote and confirm it has a valid, non-empty CRS
    (catches a missing/empty .prj sidecar before anyone relies on it), then list
    every sidecar file on disk so none get left behind if the output is later
    copied or moved by hand."""
    with fiona.open(out_path) as src:
        written_crs = src.crs
    if not written_crs:
        raise SystemExit(
            f"Wrote {out_path}, but re-opening it shows no CRS recorded (e.g. a "
            "missing/empty .prj sidecar for a shapefile). Do not distribute this "
            "output until that's fixed."
        )
    logger.info("Confirmed output CRS: %s", written_crs)

    base = os.path.splitext(out_path)[0]
    sidecars = sorted(p for p in glob.glob(base + ".*") if os.path.isfile(p))
    logger.info(
        "Output is made up of %d file(s) -- always copy/move ALL of these together:",
        len(sidecars),
    )
    for p in sidecars:
        logger.info("  - %s", p)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--out",
        default="baseyear_zoning.shp",
        help=(
            "Output path. Format is chosen from the extension: .shp for an ESRI "
            "Shapefile (writes the usual sibling .dbf/.shx/.prj files alongside "
            "it), .geojson/.json for GeoJSON."
        ),
    )
    parser.add_argument(
        "--columns",
        nargs="+",
        default=None,
        help=(
            "Columns to keep in the output ('geometry' is always included). "
            "If omitted, uses OUTPUT_COLUMNS from this script, or all columns if "
            "that is also unset."
        ),
    )
    parser.add_argument(
        "--list-columns",
        action="store_true",
        help="Print all available columns (after all joins) and exit without writing output.",
    )
    args = parser.parse_args()

    run_setup = load_run_setup(RUN_SETUP_FILE)
    inputs_dir = run_setup["inputs_dir"]
    logger.info("Using run_setup: %s (inputs_dir=%s)", RUN_SETUP_FILE, inputs_dir)

    gdf = build_extract(inputs_dir, run_setup)

    logger.info("")
    logger.info("Full set of available columns (%s total, %s rows):", len(gdf.columns), f"{len(gdf):,}")
    for col in gdf.columns:
        logger.info("  - %s (%s)", col, gdf[col].dtype)

    if args.list_columns:
        return

    columns = args.columns or OUTPUT_COLUMNS
    if columns:
        missing = [c for c in columns if c not in gdf.columns and c != "geometry"]
        if missing:
            raise SystemExit(f"Requested columns not found in extract: {missing}")
        keep = [c for c in columns if c != "geometry"] + ["geometry"]
        gdf = gdf[keep]
    else:
        logger.warning(
            "No column trim list set (OUTPUT_COLUMNS / --columns) - writing ALL columns."
        )

    logger.info("")
    logger.info(
        "Writing %s rows x %s columns to: %s", f"{len(gdf):,}", len(gdf.columns), args.out
    )
    driver = driver_for_path(args.out)
    if driver == "ESRI Shapefile":
        check_shapefile_field_names(gdf)
    gdf.to_file(args.out, driver=driver)

    logger.info("")
    verify_output(args.out)
    logger.info("Done.")


if __name__ == "__main__":
    main()
