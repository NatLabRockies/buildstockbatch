# -*- coding: utf-8 -*-

"""
buildstockbatch.postprocessing
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
A module containing utility functions for postprocessing

:author: Noel Merket, Rajendra Adhikari
:copyright: (c) 2018 by The Alliance for Sustainable Energy
:license: BSD-3
"""

import boto3
import boto3.exceptions
import botocore.exceptions
from botocore.config import Config
import dask.bag as db
from dask.distributed import performance_report
import dask
import dask.dataframe as dd
from fsspec.implementations.local import LocalFileSystem
from functools import partial
import gzip
import json
import logging
import math
import numpy as np
import pandas as pd
from pathlib import Path
import pyarrow as pa
from pyarrow import parquet
import random
import re
import s3fs
import tempfile
import time
import sys
from buildstockbatch.utils import get_annual_publishing_pipeline

logger = logging.getLogger(__name__)

# Transient S3 connection failures (EndpointConnectionError/ConnectionClosedError) would otherwise
# abort the entire dask upload, discarding all remaining files in that attempt. Retry them instead.
S3_TRANSFER_CONFIG = Config(
    retries={"max_attempts": 10, "mode": "standard"},
    connect_timeout=30,
    read_timeout=60,
)

# Number of attempts for an upload that fails with SignatureDoesNotMatch (see upload_file).
S3_SIGNING_MAX_ATTEMPTS = 5

MAX_PARQUET_MEMORY = 1000  # maximum size (MB) of the parquet file in memory when combining multiple parquets
MAX_REPLACE_FILES = 9999  # maximum number of files to replace in s3 when using --replace_existing. We don't
# want to automatically delete large number of files using current API for two reasons:
# 1. It is inefficient
# 2. It is easy to make mistakes and wipe out a significant run
MAX_STR_LEN = 100000  # some strings such as eplusout_err and step_errors can be very long, truncate to this length
# Where each job writes its results, under simulation_output: results_parquet/results_jobN.parquet
RESULTS_PARQUET_DIR = "results_parquet"

# Maps buildstockbatch sampler types to the sampler_type expected by resstockpostproc's
# publication pipeline (how weights are allocated to geographies). A precomputed sample is
# published as stratified: ResStock's precomputed buildstocks are now drawn by the stratified
# sampler, so their buildings are allocated to the housing unit catalogue like a stratified run's.
# The flat weight from baseline:n_buildings_represented is not used for the published weights.
SAMPLER_TO_PUBLICATION_TYPE = {
    "residential_stratified": "stratified",
    "residential_quota": "quota",
    "residential_quota_downselect": "quota",
    "precomputed": "stratified",
}

# Published columns the quota-sampler weights-allocation path selects; publication is
# skipped with a warning when the raw results can't produce them.
QUOTA_REQUIRED_PUBLISHED_COLUMNS = [
    "weight",
    "in.sampling_region_id",
    "in.as_simulated_state",
    "in.tenure",
    "in.vacancy_status",
    "in.geometry_building_type_recs",
    "in.vintage",
    "in.heating_fuel",
    "in.federal_poverty_level",
]


def read_data_point_out_json(fs, reporting_measures, filename):
    try:
        with fs.open(filename, "r") as f:
            d = json.load(f)
        if not d:
            return None
    except (FileNotFoundError, json.JSONDecodeError):
        return None
    else:
        sim_out_report = "ReportSimulationOutput"
        if "SimulationOutputReport" in d:
            sim_out_report = "SimulationOutputReport"

        if sim_out_report not in d:
            d[sim_out_report] = {"applicable": False}
        for reporting_measure in reporting_measures:
            if reporting_measure not in d:
                d[reporting_measure] = {"applicable": False}
        return d


def to_camelcase(x):
    s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", x)
    return re.sub("([a-z0-9])([A-Z])", r"\1_\2", s1).lower()


def flatten_datapoint_json(reporting_measures, d):
    new_d = {}
    cols_to_keep = {"ApplyUpgrade": ["upgrade_name", "applicable"]}
    for k1, k2s in cols_to_keep.items():
        for k2 in k2s:
            new_d[f"{k1}.{k2}"] = d.get(k1, {}).get(k2)

    # copy over all the key and values from BuildExistingModel
    col1 = "BuildExistingModel"
    for k, v in d.get(col1, {}).items():
        new_d[f"{col1}.{k}"] = v

    # if there is no units_represented key, default to 1
    # TODO @nmerket @rajeee is there a way to not apply this to Commercial jobs? It doesn't hurt, but it is weird for us
    units = int(new_d.get(f"{col1}.units_represented", 1))
    new_d[f"{col1}.units_represented"] = units
    sim_out_report = "SimulationOutputReport"
    if "ReportSimulationOutput" in d:
        sim_out_report = "ReportSimulationOutput"
    col2 = sim_out_report
    for k, v in d.get(col2, {}).items():
        new_d[f"{col2}.{k}"] = v

    # additional reporting measures
    if sim_out_report == "ReportSimulationOutput":
        reporting_measures += ["ReportUtilityBills"]
        reporting_measures += ["UpgradeCosts"]
    for col in reporting_measures:
        for k, v in d.get(col, {}).items():
            new_d[f"{col}.{k}"] = v

    new_d["building_id"] = new_d["BuildExistingModel.building_id"]
    del new_d["BuildExistingModel.building_id"]

    return new_d


def read_out_osw(fs, filename):
    try:
        with fs.open(filename, "r") as f:
            d = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return None
    else:
        out_d = {}
        keys_to_copy = ["started_at", "completed_at", "completed_status"]
        for key in keys_to_copy:
            out_d[key] = d.get(key, None)
        if "eplusout_err" in d and "EnergyPlus Terminated" in d["eplusout_err"]:
            out_d["eplusout_err"] = d["eplusout_err"][:MAX_STR_LEN]
        else:
            out_d["eplusout_err"] = ""
        step_errors = []
        for step in d.get("steps", []):
            measure_dir_name = step["measure_dir_name"]
            if measure_dir_name == "BuildExistingModel":
                out_d["building_id"] = step["arguments"]["building_id"]

            # Collect error messages from any failed steps.
            if result := step.get("result"):
                if result.get("step_result", "Success") != "Success":
                    step_errors.append({"measure_dir_name": measure_dir_name, "step_errors": result.get("step_errors")})

        if step_errors:
            out_d["step_failures"] = json.dumps(step_errors)[:MAX_STR_LEN]

        return out_d


def read_simulation_outputs(fs, reporting_measures, sim_dir, upgrade_id, building_id):
    """Read the simulation outputs and return as a dict

    :param fs: filesystem to read from
    :type fs: fsspec filesystem
    :param reporting_measures: a list of reporting measure to pull results from
    :type reporting_measures: list[str]
    :param sim_dir: path to simulation output directory
    :type sim_dir: str
    :param upgrade_id: id for upgrade, 0 for baseline, 1, 2...
    :type upgrade_id: int
    :param building_id: building id
    :type building_id: int
    :return: dpout [dict]
    """

    dpout = read_data_point_out_json(fs, reporting_measures, f"{sim_dir}/run/data_point_out.json")
    if dpout is None:
        dpout = {}
    else:
        dpout = flatten_datapoint_json(reporting_measures, dpout)
    out_osw = read_out_osw(fs, f"{sim_dir}/out.osw")
    if out_osw:
        dpout.update(out_osw)
    dpout["upgrade"] = upgrade_id
    dpout["building_id"] = building_id
    return dpout


def write_dataframe_as_parquet(df, fs, filename, schema=None):
    tbl = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    with fs.open(filename, "wb") as f:
        parquet.write_table(tbl, f)


def job_results_dir(sim_output_dir):
    return f"{sim_output_dir}/{RESULTS_PARQUET_DIR}"


def write_job_results(fs, sim_output_dir, job_num, dpouts):
    """Write one job's aggregated dpouts as a parquet file.

    Each job used to dump its dpouts to results_job{N}.json.gz, and combine_results then had to
    parse every one of those twice: once to learn the column types, once to read the rows. Parquet
    settles both -- the types travel with the data, so the schema scan reads footers instead of
    parsing, and the rows come back an order of magnitude faster. Measured on a frame of this
    shape, against gzipped JSON: ~36x quicker to write, a third the size, ~19x quicker to read,
    and the schema scan drops from seconds a file to milliseconds.

    "job_id" is added as a column, which the reader used to recover from the json.gz filename.

    One file a job, deliberately. Splitting a job's rows by upgrade as it writes would let
    combine_results read an upgrade without staging the results first, but a production job holds
    only ~150 rows of a ~4,450-column frame per upgrade, and parquet keeps per-column metadata and
    statistics in every file: measured, that is 1.63x the bytes, 6x the write time and 40x the
    footer-scan cost. Writing each upgrade as its own row group instead prunes correctly on read
    but costs 25x the write time and 1.46x the bytes, for the same reason. Keeping one row group a
    job and letting combine_results stage the split is cheaper than either.
    """
    if not dpouts:
        logger.warning(f"Job {job_num} produced no simulation results, so no results file is written.")
        return

    # from_pylist takes its column names from the first row alone, so a key only some simulations
    # produce -- UpgradeCosts.* on an applicable upgrade, step_failures on a failed one -- is
    # dropped outright when the first row happens to lack it. Padding the first row with the union
    # of the keys fixes that, and costs nothing: types are inferred across every row, so a None
    # here does not make the column null.
    first = dpouts[0]
    missing_from_first = set().union(*(d.keys() for d in dpouts)) - first.keys()
    if missing_from_first:
        dpouts = [{**first, **{key: None for key in missing_from_first}}, *dpouts[1:]]

    table = pa.Table.from_pylist(dpouts)
    table = table.append_column("job_id", pa.array([job_num] * table.num_rows, pa.int64()))

    root = job_results_dir(sim_output_dir)
    fs.makedirs(root, exist_ok=True)
    filename = f"{root}/results_job{job_num}.parquet"
    logger.info(f"Writing {table.num_rows} results for job {job_num} to {filename}")
    with fs.open(filename, "wb") as f:
        parquet.write_table(table, f, compression="zstd")


def get_parquet_schema(fs, filename):
    with fs.open(filename, "rb") as f:
        return parquet.read_schema(f)


def read_parquet_table(fs, filename):
    with fs.open(filename, "rb") as f:
        return parquet.read_table(f)


def read_staged_upgrade(fs, upgrade_dir):
    """Read one upgrade's staged annual results into a single dataframe on the client.

    Each file is read by its own task and comes back to the client on its own; the client joins
    the pieces. This replaces dd.read_parquet(upgrade_dir).compute(), whose compute() first
    concatenates every partition into one on a single worker and then sends that to the client
    as one object. At a million buildings that object is about 40 GB, and the worker holding it
    ran out of memory or stopped answering heartbeats while sending it, was restarted, and
    redid the concatenation -- for hours, without finishing one upgrade.

    The pieces are pyarrow tables, so joining them is concat_tables, which copies nothing. The
    dtypes are the ones dd.read_parquet(dtype_backend="pyarrow") gave, strings included, so the
    code after the read sees the same dataframe it always has.
    """
    filenames = sorted(fs.glob(f"{upgrade_dir}/*.parquet"))
    if not filenames:
        raise FileNotFoundError(f"No staged annual results files in {upgrade_dir}")
    tables = dask.compute(*[dask.delayed(read_parquet_table)(fs, f) for f in filenames])
    table = pa.concat_tables(tables, promote_options="permissive")
    del tables
    return table.to_pandas(types_mapper=_dask_read_dtype)


def _dask_read_dtype(arrow_type):
    # dask turns arrow strings into pandas' pyarrow-backed string dtype, and everything else into
    # ArrowDtype.
    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return pd.StringDtype("pyarrow")
    return pd.ArrowDtype(arrow_type)


def read_results_parquet(fs, filename, all_cols=None):
    """Read one job's results file, padded out to the whole run's columns.

    The padding is not optional. Jobs write independently, so a job whose simulations never
    produced some output has no column for it, and dd.read_parquet over the set of job files
    takes its columns from the first file alone -- a column missing there is dropped from the
    run without a word, however many other files carry it. This mirrors read_results_json, which
    pads for the same reason.
    """
    with fs.open(filename, "rb") as f:
        df = parquet.read_table(f).to_pandas(types_mapper=pd.ArrowDtype)
    if all_cols is not None:
        for missing_col in set(all_cols).difference(df.columns.values):
            df[missing_col] = None
    # Sorting is needed to ensure all dfs have same column order. Dask will fail otherwise.
    return df.reindex(sorted(df.columns), axis=1)


def clean_up_results_df(df, cfg, keep_upgrade_id=False):
    results_df = df.copy()
    cols_to_remove = (
        "build_existing_model.weight",
        "simulation_output_report.weight",
        "build_existing_model.workflow_json",
        "simulation_output_report.upgrade_name",
    )
    for col in cols_to_remove:
        if col in results_df.columns:
            del results_df[col]
    for col in ("started_at", "completed_at"):
        if col in results_df.columns:
            results_df[col] = pd.to_datetime(results_df[col], format="%Y%m%dT%H%M%SZ").astype(
                pd.ArrowDtype(pa.timestamp("s"))
            )
    reference_scenarios = dict([(i, x.get("reference_scenario")) for i, x in enumerate(cfg.get("upgrades", []), 1)])
    results_df["apply_upgrade.reference_scenario"] = (
        results_df["upgrade"].map(reference_scenarios).astype(object).fillna("").astype(str)
    )

    # standardize the column orders
    first_few_cols = [
        "building_id",
        "started_at",
        "completed_at",
        "completed_status",
        "apply_upgrade.applicable",
        "apply_upgrade.upgrade_name",
        "apply_upgrade.reference_scenario",
    ]
    if keep_upgrade_id:
        first_few_cols.insert(1, "upgrade")
    if "job_id" in results_df.columns:
        first_few_cols.insert(2, "job_id")

    build_existing_model_cols = sorted([col for col in results_df.columns if col.startswith("build_existing_model")])
    sim_output_report_cols = sorted([col for col in results_df.columns if col.startswith("simulation_output_report")])
    report_sim_output_cols = sorted([col for col in results_df.columns if col.startswith("report_simulation_output")])
    upgrade_costs_cols = sorted([col for col in results_df.columns if col.startswith("upgrade_costs")])
    sorted_cols = (
        first_few_cols
        + build_existing_model_cols
        + sim_output_report_cols
        + report_sim_output_cols
        + upgrade_costs_cols
    )

    remaining_cols = sorted(set(results_df.columns.values).difference(sorted_cols))
    sorted_cols += remaining_cols

    results_df = results_df.reindex(columns=sorted_cols, copy=False)
    results_df = results_df.convert_dtypes(dtype_backend="pyarrow")

    return results_df


def get_cols(fs, filepath):
    with fs.open(filepath, "rb") as f:
        schema = parquet.read_schema(f)
    return set(schema.names)


def read_results_json(fs, filename, all_cols=None):
    with fs.open(filename, "rb") as f1:
        with gzip.open(f1, "rt", encoding="utf-8") as f2:
            dpouts = json.load(f2)
    df = pd.DataFrame(dpouts)
    df["job_id"] = int(re.search(r"results_job(\d+)\.json\.gz", filename).group(1))
    if all_cols is not None:
        for missing_col in set(all_cols).difference(df.columns.values):
            df[missing_col] = None
    # Sorting is needed to ensure all dfs have same column order. Dask will fail otherwise.
    df = df.reindex(sorted(df.columns), axis=1).convert_dtypes(dtype_backend="pyarrow")
    return df


def get_schema_dict(fs, filename):
    df = read_results_json(fs, filename)
    df = df.replace("", np.nan)  # required to make pa correctly infer the dtypes
    sch = pa.Schema.from_pandas(df)
    sch_dict = {name: type for name, type in zip(sch.names, sch.types)}
    return sch_dict


def merge_schema_dicts(dict1, dict2):
    new_dict = dict(dict1)
    for col, dtype2 in dict2.items():
        dtype1 = new_dict.get(col)
        if col not in new_dict or dtype1 == pa.null():
            new_dict[col] = dtype2
    return new_dict


def read_enduse_timeseries_parquet(fs, all_cols, src_path, bldg_id):
    src_filename = f"{src_path}/bldg{bldg_id:07}.parquet"
    with fs.open(src_filename, "rb") as f:
        df = pd.read_parquet(f, engine="pyarrow")
    df["building_id"] = bldg_id
    df = df.reindex(columns=all_cols)  # fills missing cols with nan
    df.set_index("building_id", inplace=True)
    return df


def concat_and_normalize(fs, all_cols, src_path, dst_path, partition_columns, indx, bldg_ids, partition_vals):
    dfs = []
    for bldg_id in sorted(bldg_ids):
        df = read_enduse_timeseries_parquet(fs, all_cols, src_path, bldg_id)
        dfs.append(df)
    df = pd.concat(dfs)
    del dfs

    dst_filepath = dst_path
    for col, val in zip(partition_columns, partition_vals):
        folder_name = f"{col}={val}"
        dst_filepath = f"{dst_filepath}/{folder_name}"

    fs.makedirs(dst_filepath, exist_ok=True)
    dst_filename = f"{dst_filepath}/group{indx}.parquet"
    with fs.open(dst_filename, "wb") as f:
        df.to_parquet(f, index=True)
    return len(bldg_ids)


def get_null_cols(df):
    sch = pa.Schema.from_pandas(df)
    null_cols = []
    for col, dtype in zip(sch.names, sch.types):
        if dtype == pa.null():
            null_cols.append(col)
    return null_cols


def correct_schema(cur_schema_dict, df):
    sch = pa.Schema.from_pandas(df)
    sch_dict = {name: type for name, type in zip(sch.names, sch.types)}
    unresolved = []
    for col, dtype in sch_dict.items():
        if dtype == pa.null():
            if col in cur_schema_dict:
                indx = sch.get_field_index(col)
                sch = sch.set(indx, pa.field(col, cur_schema_dict.get(col)))
            else:
                unresolved.append(col)
    return sch, unresolved


def split_into_groups(total_size, max_group_size):
    """
    Splits an integer into sum of integers (returned as an array) each not exceeding max_group_size
    e.g. split_into_groups(10, 3) = [3, 3, 2, 2]
    """
    if total_size == 0:
        return []
    total_groups = math.ceil(total_size / max_group_size)
    min_elements_per_group = math.floor(total_size / total_groups)
    split_array = [min_elements_per_group] * total_groups
    remainder = total_size - min_elements_per_group * total_groups
    assert 0 <= remainder < len(split_array)
    for i in range(remainder):
        split_array[i] += 1
    return split_array


def get_partitioned_bldg_groups(partition_df, partition_columns, files_per_partition):
    """
    Returns intelligent grouping of building_ids by partition columns.
    1. Group the building_ids by partition columns. For each group, say (CO, Jefferson), we have a list of building
       ids. The total number of such groups is ngroups
    2. Concatenate those list to get bldg_id_list, which will have all the bldg_ids but ordered such that that
       buildings belonging to the same group are close together.
    3. Split the list of building in each group in 1 to multiple subgroups so that total number of buildings
       in each subgroup is less than or equal to files_per_partition. This will give the bldg_id_groups (list of
       list) used to read the dataframe. The buildings within the inner list will be concatenated.
       len(bldg_id_groups) is equal to number of such concatenation, and eventually, number of output parquet files.
    """
    total_building = len(partition_df)
    if partition_columns:
        bldg_id_list_df = partition_df.reset_index().groupby(partition_columns)["building_id"].apply(list)
        ngroups = len(bldg_id_list_df)
        bldg_id_list = bldg_id_list_df.sum()
        nfiles_in_each_group = [nfiles for nfiles in bldg_id_list_df.map(lambda x: len(x))]
        files_groups = [split_into_groups(n, files_per_partition) for n in nfiles_in_each_group]
        flat_groups = [n for group in files_groups for n in group]  # flatten list of list into a list (maintain order)
    else:
        # no partitioning by a column. Just put buildings into groups of files_per_partition
        ngroups = 1
        bldg_id_list = list(partition_df.index)
        flat_groups = split_into_groups(total_building, files_per_partition)

    cum_files_count = np.cumsum(flat_groups)
    assert cum_files_count[-1] == total_building
    cur_index = 0
    bldg_id_groups = []
    for indx in cum_files_count:
        bldg_id_groups.append(bldg_id_list[cur_index:indx])
        cur_index = indx

    return bldg_id_groups, bldg_id_list, ngroups


def get_upgrade_list(cfg):
    upgrade_start = 1 if cfg["baseline"].get("skip_sims", False) else 0
    upgrade_end = len(cfg.get("upgrades", [])) + 1
    return list(range(upgrade_start, upgrade_end))


def write_metadata_files(fs, parquet_root_dir, partition_columns):
    df = dd.read_parquet(parquet_root_dir, filesystem=fs)
    sch = pa.Schema.from_pandas(df._meta_nonempty)
    parquet.write_metadata(sch, f"{parquet_root_dir}/_common_metadata", filesystem=fs)
    logger.info(f"Written _common_metadata to {parquet_root_dir}")


def combine_results(fs, results_dir, cfg, do_timeseries=True):
    """Combine the results of the batch simulations.

    :param fs: fsspec filesystem (currently supports local, s3, gcs)
    :type fs: fsspec filesystem
    :param results_dir: directory where results are stored and written
    :type results_dir: str
    :param cfg: project configuration (contents of yaml file)
    :type cfg: dict
    :param do_timeseries: process timeseries results, defaults to True
    :type do_timeseries: bool, optional
    """
    pp_cfg = cfg.get("postprocessing") or {}
    sim_output_dir = f"{results_dir}/simulation_output"
    ts_in_dir = f"{sim_output_dir}/timeseries"
    parquet_dir = f"{results_dir}/parquet"
    ts_dir = f"{results_dir}/parquet/timeseries"
    staging_dir = f"{results_dir}/annual_staging"
    dirs = [parquet_dir]
    if do_timeseries:
        dirs.append(ts_dir)

    # create the postprocessing results directories
    for dr in dirs:
        if not fs.exists(dr):
            fs.makedirs(dr)

    # The annual results. Jobs write results_parquet/results_jobN.parquet; runs from before that
    # wrote results_job*.json.gz, which are still read, just more slowly.
    job_parquet_files = fs.glob(f"{job_results_dir(sim_output_dir)}/results_job*.parquet")
    results_json_files = [] if job_parquet_files else fs.glob(f"{sim_output_dir}/results_job*.json.gz")
    if not (job_parquet_files or results_json_files):
        raise ValueError("No simulation results found to post-process.")

    if job_parquet_files:
        # The types travel with the data, so the scan reads footers rather than parsing every file.
        # Jobs are written independently, so a column absent from one job and present in another,
        # or null in one and typed in another, has to be reconciled here -- which is what
        # unify_schemas does, permissively so that null yields to a real type and int to double.
        # The fold keeps the reduction on the workers: one schema of several thousand columns is
        # not small, and a production run has thousands of job files.
        logger.info(f"Collecting the schema of {len(job_parquet_files)} job results parquet files.")
        job_results_schema = (
            db.from_sequence(job_parquet_files, partition_size=100)
            .map(partial(get_parquet_schema, fs))
            .fold(lambda x, y: pa.unify_schemas([x, y], promote_options="permissive"))
            .compute()
        )
        all_schema_dict = dict(zip(job_results_schema.names, job_results_schema.types))
    else:
        logger.info("Collecting all the columns and datatypes in results_job*.json.gz parquet files.")
        all_schema_dict = (
            db.from_sequence(results_json_files)
            .map(partial(get_schema_dict, fs))
            .fold(lambda x, y: merge_schema_dicts(x, y))
            .compute()
        )
    logger.info(f"Got {len(all_schema_dict)} columns")
    all_results_cols = list(all_schema_dict.keys())
    # Keep the pre-camelcase copy: it is the schema of the results as they come out of the
    # json.gz, which is what the staged parquet below is written with.
    raw_schema_dict = dict(all_schema_dict)
    all_schema_dict = {to_camelcase(key): value for key, value in all_schema_dict.items()}
    logger.info(f"Got this schema: {all_schema_dict}\n")
    read_job_file = read_results_parquet if job_parquet_files else read_results_json
    delayed_results_dfs = [
        dask.delayed(partial(read_job_file, fs, all_cols=all_results_cols))(x)
        for x in (job_parquet_files or results_json_files)
    ]
    results_df = dd.from_delayed(delayed_results_dfs, verify_meta=False)

    if do_timeseries:
        # Look at all the parquet files to see what columns are in all of them.
        logger.info("Collecting all the columns in timeseries parquet files.")
        do_timeseries = False
        all_ts_cols = set()
        for upgrade_folder in fs.glob(f"{ts_in_dir}/up*"):
            ts_filenames = fs.ls(upgrade_folder)
            if ts_filenames:
                do_timeseries = True
                logger.info(f"Found {len(ts_filenames)} files for upgrade {Path(upgrade_folder).name}.")
                files_bag = db.from_sequence(ts_filenames, partition_size=100)
                all_ts_cols |= files_bag.map(partial(get_cols, fs)).fold(lambda x, y: x.union(y)).compute()
                logger.info("Collected all the columns")
            else:
                logger.info(f"There are no timeseries files for upgrade {Path(upgrade_folder).name}.")

        if do_timeseries:
            # Sort the columns
            all_ts_cols_sorted = ["building_id"] + sorted(x for x in all_ts_cols if x.startswith("time"))
            all_ts_cols.difference_update(all_ts_cols_sorted)
            all_ts_cols_sorted.extend(sorted(x for x in all_ts_cols if not x.endswith("]")))
            all_ts_cols.difference_update(all_ts_cols_sorted)
            all_ts_cols_sorted.extend(sorted(all_ts_cols))
            logger.info(f"Got {len(all_ts_cols_sorted)} columns in total")
            logger.info(f"The columns are: {all_ts_cols_sorted}")
        else:
            # Asked to combine, found nothing to combine. That is a broken run, not a choice.
            logger.warning(f"A timeseries combine was asked for, but {ts_in_dir} holds no files for any upgrade.")
    elif not pp_cfg.get("combine_timeseries", True):
        # The caller passes do_timeseries=False both for a project that wants no timeseries at all
        # and for one that wants the per-simulation files left alone. Neither is a fault, and the
        # second is the normal raw_timeseries_s3 arrangement, so neither gets a warning.
        logger.info(
            "Not combining the timeseries: postprocessing:combine_timeseries is false, so each "
            "simulation's own file is left for the consumer to read."
        )
    else:
        logger.info("Not combining the timeseries: the workflow was not asked to write any.")

    upgrade_list = get_upgrade_list(cfg)
    partition_columns = pp_cfg.get("partition_columns", [])
    partition_columns = [c.lower() for c in partition_columns]
    df_partition_columns = [f"build_existing_model.{c}" for c in partition_columns]
    # Validated even when nothing will be partitioned, so that a typo in the project file is
    # caught on the run that has it rather than on the first run that combines.
    missing_cols = set(df_partition_columns) - set(all_schema_dict.keys())
    if missing_cols:
        raise ValueError(f"The following partitioning columns are not found in results.json: {missing_cols}")
    if partition_columns and do_timeseries:
        logger.info(f"The timeseries files will be partitioned by {partition_columns}.")

    logger.info(f"Will postprocess the following upgrades {upgrade_list}")

    # Stage the annual results as parquet, partitioned by upgrade.
    #
    # A job's results file holds rows for every upgrade, so there is no way to read one upgrade
    # without reading the lot. This loop used to ask dask for
    # results_df.groupby("upgrade").get_group(upgrade_id), and every one of those computes re-read
    # every job file from scratch: one full pass over the whole run per upgrade, which is
    # quadratic in the number of upgrades. Writing the results out once, partitioned by upgrade,
    # turns that into a single pass plus a cheap columnar read per upgrade. The staged copy is
    # deleted once the loop finishes.
    #
    # dask infers the schema from the first job file, so a column that happens to be empty there
    # arrives as pyarrow null and then refuses the rows of every other file. Those columns -- and
    # only those -- are overridden with the type the whole run's schema found for them. "upgrade"
    # is left out because partition_on consumes it.
    staging_schema = {}
    for field in pa.Schema.from_pandas(results_df._meta):
        merged_type = raw_schema_dict.get(field.name, pa.null())
        if field.name != "upgrade" and field.type == pa.null() and merged_type != pa.null():
            staging_schema[field.name] = merged_type
    if staging_schema:
        logger.info(f"Overriding the staged schema for {len(staging_schema)} column(s) empty in the first job file")
    if fs.exists(staging_dir):
        logger.info(f"Removing a staged copy left behind by an earlier run: {staging_dir}")
        fs.rm(staging_dir, recursive=True)
    logger.info(f"Staging the annual results by upgrade in {staging_dir}")
    results_df.to_parquet(
        staging_dir,
        engine="pyarrow",
        partition_on=["upgrade"],
        write_index=False,
        write_metadata_file=False,
        schema=staging_schema or "infer",
        filesystem=fs,
    )
    logger.info("Finished staging the annual results")

    for upgrade_id in upgrade_list:
        logger.info(f"Processing upgrade {upgrade_id}. ")
        upgrade_dir = f"{staging_dir}/upgrade={upgrade_id}"
        if not fs.exists(upgrade_dir):
            logger.warning(f"There are no annual results for upgrade {upgrade_id}. Skipping it.")
            continue
        df = read_staged_upgrade(fs, upgrade_dir)
        # partition_on moved "upgrade" into the directory name; the code below still wants it.
        df["upgrade"] = upgrade_id
        logger.info(f"Obtained results_df for {upgrade_id} with {len(df)} datapoints. ")
        df.rename(columns=to_camelcase, inplace=True)
        df = clean_up_results_df(df, cfg, keep_upgrade_id=True)
        del df["upgrade"]
        df.set_index("building_id", inplace=True)
        df.sort_index(inplace=True)
        schema = None
        partition_df = df[df_partition_columns].copy()
        partition_df.rename(
            columns={df_c: c for df_c, c in zip(df_partition_columns, partition_columns)},
            inplace=True,
        )

        if upgrade_id > 0:
            # Remove building characteristics for upgrade scenarios.
            cols_to_keep = list(filter(lambda x: not x.startswith("build_existing_model."), df.columns))
            df = df[cols_to_keep]
            null_cols = get_null_cols(df)
            # If certain column datatype is null (happens when it doesn't have any data), the datatype
            # for that column is attempted to be determined based on datatype in other upgrades
            if null_cols:
                logger.info(f"Upgrade {upgrade_id} has null cols: {null_cols}")
                schema, unresolved = correct_schema(all_schema_dict, df)
                if unresolved:
                    logger.info(f"The types for {unresolved} columns couldn't be determined.")
                else:
                    logger.info("All columns were successfully assigned a datatype based on other upgrades.")
        # Write Parquet
        if upgrade_id == 0:
            results_parquet_dir = f"{parquet_dir}/baseline"
        else:
            results_parquet_dir = f"{parquet_dir}/upgrades/upgrade={upgrade_id}"

        fs.makedirs(results_parquet_dir)
        parquet_filename = f"{results_parquet_dir}/results_up{upgrade_id:02d}.parquet"
        logger.info(f"Writing {parquet_filename}")
        write_dataframe_as_parquet(df.reset_index(), fs, parquet_filename, schema=schema)

        if do_timeseries:
            # Get the names of the timeseries file for each simulation in this upgrade
            ts_upgrade_path = f"{ts_in_dir}/up{upgrade_id:02d}"
            try:
                ts_filenames = [ts_upgrade_path + ts_filename for ts_filename in fs.ls(ts_upgrade_path)]
            except FileNotFoundError:
                # Upgrade directories may be empty if the upgrade is invalid. In some cloud
                # filesystems, there aren't actual directories, and trying to list a directory with
                # no files in it can fail. Just continue post-processing (other upgrades).
                logger.warning(f"Listing '{ts_upgrade_path}' failed. Skipping this upgrade.")
                continue
            ts_bldg_ids = [int(re.search(r"bldg(\d+).parquet", flname).group(1)) for flname in ts_filenames]
            if not ts_filenames:
                logger.warning(f"There are no timeseries files for upgrade{upgrade_id}.")
                continue
            logger.info(f"There are {len(ts_filenames)} timeseries files for upgrade{upgrade_id}.")

            # Calculate the mean and estimate the total memory usage
            read_ts_parquet = partial(read_enduse_timeseries_parquet, fs, all_ts_cols_sorted, ts_upgrade_path)
            get_ts_mem_usage_d = dask.delayed(lambda x: read_ts_parquet(x).memory_usage(deep=True).sum())
            sample_size = min(len(ts_bldg_ids), 36 * 3)
            mean_mem = np.mean(dask.compute(map(get_ts_mem_usage_d, random.sample(ts_bldg_ids, sample_size)))[0])

            # Determine how many files should be in each partition and group the files
            parquet_memory = int(
                cfg.get("kestrel", {}).get("postprocessing", {}).get("parquet_memory_mb", MAX_PARQUET_MEMORY)
            )
            logger.info(f"Max parquet memory: {parquet_memory} MB")
            max_files_per_partition = max(1, math.floor(parquet_memory / (mean_mem / 1e6)))
            partition_df = partition_df.loc[ts_bldg_ids].copy()
            logger.info(f"partition_df for the upgrade has {len(partition_df)} rows.")
            bldg_id_groups, bldg_id_list, ngroup = get_partitioned_bldg_groups(
                partition_df, partition_columns, max_files_per_partition
            )
            logger.info(
                f"Processing {len(bldg_id_list)} building timeseries by combining max of "
                f"{max_files_per_partition} parquets together. This will create {len(bldg_id_groups)} parquet "
                f"partitions which go into {ngroup} column group(s) of {partition_columns}"
            )

            ts_out_loc = f"{ts_dir}/upgrade={upgrade_id}"

            fs.makedirs(ts_out_loc)
            logger.info(f"Created directory {ts_out_loc} for writing. Now concatenating ...")

            src_path = f"{ts_in_dir}/up{upgrade_id:02d}"
            concat_partial = dask.delayed(
                partial(
                    concat_and_normalize,
                    fs,
                    all_ts_cols_sorted,
                    src_path,
                    ts_out_loc,
                    partition_columns,
                )
            )
            partition_vals_list = [
                (list(partition_df.loc[bldg_id_list[0]].values) if partition_columns else [])
                for bldg_id_list in bldg_id_groups
            ]

            with tempfile.TemporaryDirectory() as tmpdir:
                tmpfilepath = Path(tmpdir, "dask-report.html")
                with performance_report(filename=str(tmpfilepath)):
                    try:
                        dask.compute(
                            map(
                                concat_partial,
                                *zip(*enumerate(bldg_id_groups)),
                                partition_vals_list,
                            )
                        )
                    except:
                        logger.warning("Exception `dask.compute(map(concat_partial, ...` exception", exc_info=True)
                        sys.exit(1)
                if tmpfilepath.exists():
                    fs.put_file(
                        str(tmpfilepath),
                        f"{results_dir}/dask_combine_report{upgrade_id}.html",
                    )

            logger.info(f"Finished combining and saving timeseries for upgrade{upgrade_id}.")
    logger.info("All aggregation completed. ")
    if fs.exists(staging_dir):
        logger.info(f"Removing the staged annual results in {staging_dir}")
        fs.rm(staging_dir, recursive=True)
    if do_timeseries:
        logger.info("Writing timeseries metadata files")
        write_metadata_files(fs, ts_dir, partition_columns)


def _get_publication_col_maps():
    # Deferred import: resstockpostproc is only required when publish_annual_results is enabled
    from resstockpostproc.utils import get_col_maps

    return get_col_maps()


def _missing_quota_publication_columns(fs, baseline_parquet_path):
    """Return the published columns required by the quota-sampler publication path that
    cannot be produced from the raw baseline results.

    The publication pipeline renames raw columns to published names per resstockpostproc's
    sdr_column_definitions.csv, so each required published column is translated back to
    its raw source column and checked against the baseline parquet schema.
    """
    published_to_raw = {
        col_map["published_name"]: col_map["column_name"]
        for col_map in _get_publication_col_maps()
        if col_map["column_name"] and col_map["import_from_raw"] == "yes"
    }
    raw_cols = get_cols(fs, baseline_parquet_path)
    missing = []
    for published_name in QUOTA_REQUIRED_PUBLISHED_COLUMNS:
        raw_name = published_to_raw.get(published_name)
        if raw_name is None or raw_name not in raw_cols:
            missing.append(published_name)
    return missing


def publish_annual_results(fs, results_dir, cfg):
    """Run the resstockpostproc publication pipeline on the combined annual results.

    Reads the results_upXX.parquet files written by combine_results and writes the
    publication output tree (cached simulation outputs, allocated weights, and the
    metadata_and_annual_results geographic exports).

    :param fs: fsspec filesystem (local or s3 only)
    :param results_dir: directory where results are stored and written
    :type results_dir: str
    :param cfg: project configuration (contents of yaml file)
    :type cfg: dict
    """
    stock_type = cfg.get("stock_type", "residential")
    export_metadata_and_annual_results = get_annual_publishing_pipeline(stock_type)

    sampler_name = cfg["sampler"]["type"]
    publication_sampler_type = SAMPLER_TO_PUBLICATION_TYPE.get(sampler_name)
    if publication_sampler_type is None:
        raise ValueError(
            f"Sampler type '{sampler_name}' is not supported by publish_annual_results. "
            f"Supported samplers: {sorted(SAMPLER_TO_PUBLICATION_TYPE)}"
        )

    if not isinstance(fs, (LocalFileSystem, s3fs.S3FileSystem)):
        raise NotImplementedError(
            f"publish_annual_results only supports local and S3 filesystems, got {type(fs).__name__}"
        )

    parquet_dir = f"{results_dir}/parquet"
    baseline_path = f"{parquet_dir}/baseline/results_up00.parquet"
    upgrade_paths = [
        f"{parquet_dir}/upgrades/upgrade={upgrade_id}/results_up{upgrade_id:02d}.parquet"
        for upgrade_id in get_upgrade_list(cfg)
        if upgrade_id > 0
    ]

    if publication_sampler_type == "quota":
        missing_cols = _missing_quota_publication_columns(fs, baseline_path)
        if missing_cols:
            logger.warning(
                "Skipping publish_annual_results: the results are missing columns required "
                f"by the quota-sampler publication path: {missing_cols}. "
                "The rest of postprocessing is unaffected."
            )
            return

    publication_cfg = cfg.get("postprocessing", {}).get("publication", {})
    output_dir = publication_cfg.get("output_dir", f"{results_dir}/publication")

    raw_results_url = parquet_dir
    if isinstance(fs, s3fs.S3FileSystem) and not raw_results_url.startswith("s3://"):
        raw_results_url = f"s3://{raw_results_url}"

    # Only pass optional knobs the user configured so the pipeline's defaults apply otherwise
    optional_kwargs = {}
    if "seed" in publication_cfg:
        optional_kwargs["allocation_seed"] = publication_cfg["seed"]
    if "rename_upgrades" in publication_cfg:
        optional_kwargs["rename_upgrades_path"] = publication_cfg["rename_upgrades"]
    if "write_workers" in publication_cfg:
        optional_kwargs["write_workers"] = publication_cfg["write_workers"]
    if "slice_rows" in publication_cfg:
        optional_kwargs["slice_rows"] = publication_cfg["slice_rows"]
    # The two knobs that depend on the run rather than on the machine. The stratified
    # allocation joins the ACS catalogue to the sample on in.sampling_region_id, so it has to
    # read the same sampling_regions_<version>.json the sample was drawn with; join it against
    # another version and the id sets are disjoint, every catalogue row misses, and the
    # publication fails having done an hour of work first. resstockpostproc has a default, but
    # it tracks whichever version is current rather than whichever version this run used.
    if "sampling_region_version" in publication_cfg:
        optional_kwargs["sampling_region_version"] = publication_cfg["sampling_region_version"]
    if "null_building_threshold" in publication_cfg:
        optional_kwargs["null_building_threshold"] = publication_cfg["null_building_threshold"]

    logger.info(f"Publishing annual results to {output_dir}")
    export_metadata_and_annual_results(
        raw_results_url,
        output_dir,
        sampler_type=publication_sampler_type,
        baseline_file=baseline_path,
        upgrade_files=upgrade_paths,
        **optional_kwargs,
    )
    logger.info("Publishing annual results completed.")


# Subdirectory of the run's S3 prefix that raw_timeseries_s3 writes the per-simulation parquet to.
# upload_results() has to know the name so it does not mistake those files for a half-finished
# upload of its own.
RAW_TIMESERIES_SUBDIR = "timeseries_raw"
TIMESERIES_COLUMNS_DIR = "_columns"
TIMESERIES_COLUMNS_FILE = "_columns.json"


def write_timeseries_columns(fs, ts_dir, job_num, columns):
    """Record the timeseries columns one job wrote, for combine_timeseries_columns() to fold.

    The raw per-simulation files have a ragged schema -- a home with no garage, no PV and no heat
    pump carries far fewer columns than one with all three -- and a consumer that writes a single
    Athena table has to reindex every building to the same superset. Collecting it this way folds
    a few hundred to a few thousand column lists instead of reading the footer of every file
    written, of which a full production run has tens of millions.
    """
    with fs.open(f"{ts_dir}/{TIMESERIES_COLUMNS_DIR}/job{job_num:03d}.json", "w") as f:
        json.dump(sorted(columns), f)


def combine_timeseries_columns(fs, ts_dir):
    """Fold the per-job column lists into one sorted superset beside the raw timeseries.

    Returns the superset. ``timestamp`` leads, as it does in the files themselves; the rest are
    sorted, so the order does not depend on which job happened to report a column first.
    """
    job_files = fs.glob(f"{ts_dir}/{TIMESERIES_COLUMNS_DIR}/job*.json")
    if not job_files:
        raise ValueError(f"No per-job timeseries column lists found in {ts_dir}/{TIMESERIES_COLUMNS_DIR}")
    all_cols = set()
    for job_file in job_files:
        with fs.open(job_file, "r") as f:
            all_cols.update(json.load(f))
    leading = [col for col in ("timestamp",) if col in all_cols]
    all_cols.difference_update(leading)
    superset = leading + sorted(all_cols)
    logger.info(f"Folded {len(job_files)} job column lists into {len(superset)} timeseries columns")
    with fs.open(f"{ts_dir}/{TIMESERIES_COLUMNS_FILE}", "w") as f:
        json.dump(superset, f, indent=1)
    logger.info(f"Written the timeseries column superset to {ts_dir}/{TIMESERIES_COLUMNS_FILE}")
    return superset


def remove_intermediate_files(fs, results_dir, keep_individual_timeseries=False):
    # Remove aggregated files to save space
    sim_output_dir = f"{results_dir}/simulation_output"
    job_results = job_results_dir(sim_output_dir)
    if fs.exists(job_results):
        logger.info(f"Removing {job_results}")
        fs.rm(job_results, recursive=True)
    results_job_json_glob = f"{sim_output_dir}/results_job*.json.gz"
    logger.info("Removing results_job*.json.gz")
    for filename in fs.glob(results_job_json_glob):
        fs.rm(filename)
    if not keep_individual_timeseries:
        ts_in_dir = f"{sim_output_dir}/timeseries"
        fs.rm(ts_in_dir, recursive=True)


def list_previous_upload_keys(bucket, s3_prefix_output):
    """The keys under the run's S3 prefix that a previous upload_results could have written.

    Under raw_timeseries_s3 the simulations have already written their parquet files to
    <s3_prefix_output>timeseries_raw/. They are this run's own output, not a previous upload, and
    nothing here ever writes into that subdirectory, so they must not count as existing files:
    otherwise every such run stops here, and --replace_existing would delete the timeseries.

    They must not be listed either. A production run puts tens of millions of objects there, and
    listing them to throw them away takes S3 hours (about 1,500 keys a second, so ~6 h for 32M),
    which is longer than the postprocessing job has left. So list the run prefix one level deep
    first, then list in full only the subdirectories other than timeseries_raw/.
    """
    raw_ts_prefix = s3_prefix_output + RAW_TIMESERIES_SUBDIR + "/"
    keys = []
    subprefixes = []
    paginator = bucket.meta.client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket.name, Prefix=s3_prefix_output, Delimiter="/"):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
        subprefixes.extend(p["Prefix"] for p in page.get("CommonPrefixes", []))
    for subprefix in subprefixes:
        if subprefix != raw_ts_prefix:
            keys.extend(obj.key for obj in bucket.objects.filter(Prefix=subprefix))
    return keys


def upload_results(
    aws_conf, output_dir, results_dir, buildstock_csv_filename, continue_upload=False, replace_existing=False
):
    logger.info("Uploading the parquet files to s3")

    output_folder_name = Path(output_dir).name
    parquet_dir = Path(results_dir).joinpath("parquet")
    ts_dir = parquet_dir / "timeseries"
    if not parquet_dir.is_dir():
        logger.error(f"{parquet_dir} does not exist. Please make sure postprocessing has been done.")
        raise FileNotFoundError(parquet_dir)

    all_files = []
    for file in parquet_dir.rglob("*.parquet"):
        all_files.append(file.relative_to(parquet_dir))
    for file in [*ts_dir.glob("_common_metadata"), *ts_dir.glob("_metadata")]:
        all_files.append(file.relative_to(parquet_dir))
    logger.info(f"{len(all_files)} parquet files will be uploaded.")
    s3_prefix = aws_conf.get("s3", {}).get("prefix", "").rstrip("/")
    s3_bucket = aws_conf.get("s3", {}).get("bucket", None)
    if not (s3_prefix and s3_bucket):
        logger.error("YAML file missing postprocessing:aws:s3:prefix and/or bucket entry.")
        return
    s3_prefix_output = s3_prefix + "/" + output_folder_name + "/"

    region_name = aws_conf.get("region_name", "us-west-2")
    s3 = boto3.resource("s3", region_name=region_name, config=S3_TRANSFER_CONFIG)
    bucket = s3.Bucket(s3_bucket)
    existing_keys = list_previous_upload_keys(bucket, s3_prefix_output)
    existing_files = {key.removeprefix(s3_prefix_output) for key in existing_keys}

    if len(existing_files) > 0:
        logger.info(f"There are already {len(existing_files)} files in the s3 folder {s3_bucket}/{s3_prefix_output}.")
        if not continue_upload and not replace_existing:
            raise FileExistsError("Either use --continue_upload or --replace_existing or delete files from s3")
        if replace_existing and len(existing_files) > MAX_REPLACE_FILES:
            raise FileExistsError(
                f"{len(existing_files)} files exist in s3://{s3_bucket}/{s3_prefix_output} folder."
                f"Can't replace more than {MAX_REPLACE_FILES} files."
            )
        if replace_existing:
            # Delete the keys counted above, one explicit list, rather than everything under the
            # prefix: the raw timeseries excluded above are this run's output and must survive.
            # DeleteObjects takes at most 1,000 keys a call and MAX_REPLACE_FILES allows 9,999.
            for i in range(0, len(existing_keys), 1000):
                bucket.delete_objects(Delete={"Objects": [{"Key": k} for k in existing_keys[i : i + 1000]]})
            logger.info(f"Deleted {len(existing_files)} files from s3://{s3_bucket}/{s3_prefix_output} folder.")
            logger.info(f"Now uploading all {len(all_files)} files.")
        else:
            all_files = [file for file in all_files if str(file) not in existing_files]
            logger.info(f"Only uploading the rest of the {len(all_files)} files")

    # botocore's standard retry mode treats SignatureDoesNotMatch (HTTP 403) as fatal, so a single
    # transient signing failure on a multipart UploadPart aborts the whole dask graph and discards
    # every remaining upload. Retry those here with a fresh client and exponential backoff.
    def upload_file(filepath, s3key=None):
        full_path = filepath if filepath.is_absolute() else parquet_dir.joinpath(filepath)
        if s3key is None:
            s3key = Path(s3_prefix_output).joinpath(filepath).as_posix()
        for attempt in range(1, S3_SIGNING_MAX_ATTEMPTS + 1):
            s3 = boto3.resource("s3", region_name=region_name, config=S3_TRANSFER_CONFIG)
            bucket = s3.Bucket(s3_bucket)
            try:
                bucket.upload_file(str(full_path), str(s3key))
                return
            except (boto3.exceptions.S3UploadFailedError, botocore.exceptions.ClientError) as ex:
                if "SignatureDoesNotMatch" not in str(ex) or attempt == S3_SIGNING_MAX_ATTEMPTS:
                    raise
                delay = 2**attempt + random.uniform(0, 1)
                logger.warning(
                    f"SignatureDoesNotMatch uploading {s3key} (attempt {attempt} of "
                    f"{S3_SIGNING_MAX_ATTEMPTS}); retrying in {delay:.1f}s"
                )
                time.sleep(delay)

    tasks = list(map(dask.delayed(upload_file), all_files))
    if buildstock_csv_filename is not None:
        buildstock_csv_filepath = Path(buildstock_csv_filename)
        if f"buildstock_csv/{buildstock_csv_filepath.name}" in existing_files:
            logger.info("Buildstock CSV already exists in s3.")
        elif buildstock_csv_filepath.exists():
            tasks.append(
                dask.delayed(upload_file)(
                    buildstock_csv_filepath,
                    f"{s3_prefix_output}buildstock_csv/{buildstock_csv_filepath.name}",
                )
            )
        else:
            logger.warning(f"{buildstock_csv_filename} doesn't exist, can't upload.")
    dask.compute(tasks)
    logger.info(f"Upload to S3 completed. The files are uploaded to: {s3_bucket}/{s3_prefix_output}")
    return s3_bucket, s3_prefix_output


def create_athena_tables(aws_conf, tbl_prefix, s3_bucket, s3_prefix):
    logger.info("Creating Athena tables using glue crawler")

    region_name = aws_conf.get("region_name", "us-west-2")
    db_name = aws_conf.get("athena", {}).get("database_name", None)
    role = aws_conf.get("athena", {}).get("glue_service_role", "service-role/AWSGlueServiceRole-default")
    max_crawling_time = aws_conf.get("athena", {}).get("max_crawling_time", 600)
    assert db_name, "athena:database_name not supplied"

    # Check that there are files in the s3 bucket before creating and running glue crawler
    s3 = boto3.resource("s3", region_name=region_name, config=S3_TRANSFER_CONFIG)
    bucket = s3.Bucket(s3_bucket)
    s3_path = f"s3://{s3_bucket}/{s3_prefix}"
    # Only whether anything is there matters, and under raw_timeseries_s3 this prefix holds tens of
    # millions of objects, so stop at the first one instead of listing them all.
    if not any(True for _ in bucket.objects.filter(Prefix=s3_prefix).limit(1)):
        logger.warning(f"There are no files in {s3_path}, Athena tables will not be created as intended")
        return

    glueClient = boto3.client("glue", region_name=region_name)
    crawlTarget = {
        "S3Targets": [
            {
                "Path": s3_path,
                # Exclusions are relative to the include path. The raw per-simulation timeseries of
                # a raw_timeseries_s3 run live under this prefix but are not a table: crawling them
                # would walk tens of millions of objects and infer a partitioning no one wants.
                "Exclusions": ["**_metadata", "**_common_metadata", f"{RAW_TIMESERIES_SUBDIR}/**"],
                "SampleSize": 2,
            }
        ]
    }
    crawler_name = db_name + "_" + tbl_prefix
    tbl_prefix = tbl_prefix + "_"

    def create_crawler():
        glueClient.create_crawler(
            Name=crawler_name,
            Role=role,
            Targets=crawlTarget,
            DatabaseName=db_name,
            TablePrefix=tbl_prefix,
        )

    try:
        create_crawler()
    except glueClient.exceptions.AlreadyExistsException:
        logger.info(f"Deleting existing crawler: {crawler_name}. And creating new one.")
        glueClient.delete_crawler(Name=crawler_name)
        time.sleep(1)  # A small delay after deleting is required to prevent AlreadyExistsException again
        create_crawler()

    try:
        existing_tables = [x["Name"] for x in glueClient.get_tables(DatabaseName=db_name)["TableList"]]
    except glueClient.exceptions.EntityNotFoundException:
        existing_tables = []

    to_be_deleted_tables = [x for x in existing_tables if x.startswith(tbl_prefix)]
    if to_be_deleted_tables:
        logger.info(f"Deleting existing tables in db {db_name}: {to_be_deleted_tables}. And creating new ones.")
        glueClient.batch_delete_table(DatabaseName=db_name, TablesToDelete=to_be_deleted_tables)

    glueClient.start_crawler(Name=crawler_name)
    logger.info("Crawler started")
    start_time = time.time()
    elapsed_time = 0
    while elapsed_time < (3 * max_crawling_time):
        time.sleep(30)
        elapsed_time = time.time() - start_time
        crawler = glueClient.get_crawler(Name=crawler_name)["Crawler"]
        crawler_state = crawler["State"]
        logger.info(f"Crawler is {crawler_state}")
        if crawler_state == "RUNNING":
            if elapsed_time > max_crawling_time:
                logger.error("Crawler is taking too long. Aborting ...")
                glueClient.stop_crawler(Name=crawler_name)
        elif crawler_state == "STOPPING":
            logger.debug("Waiting for crawler to stop")
        else:
            assert crawler_state == "READY"
            metrics = glueClient.get_crawler_metrics(CrawlerNameList=[crawler_name])["CrawlerMetricsList"][0]
            logger.info(f"Crawler has completed running. It is {crawler_state}.")
            logger.info(
                f"TablesCreated: {metrics['TablesCreated']} "
                f"TablesUpdated: {metrics['TablesUpdated']} "
                f"TablesDeleted: {metrics['TablesDeleted']} "
            )
            break

    logger.info(f"Crawl {crawler['LastCrawl']['Status']}")
    logger.info(f"Deleting crawler {crawler_name}")
    try:
        glueClient.delete_crawler(Name=crawler_name)
    except botocore.exceptions.ClientError as error:
        logger.error(f"Could not delete crawler {crawler_name}. Please delete it manually from the AWS console.")
        raise error
