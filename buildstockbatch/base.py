# -*- coding: utf-8 -*-

"""
buildstockbatch.base
~~~~~~~~~~~~~~~
This is the base class mixed into the deployment specific classes (i.e. kestrel, local)

:author: Noel Merket
:copyright: (c) 2018 by The Alliance for Sustainable Energy
:license: BSD-3
"""

from dask.distributed import Client
import difflib
from fsspec.implementations.local import LocalFileSystem
import importlib.util
import logging
from lxml import objectify
import os
import numpy as np
import pandas as pd
import pyarrow as pa
import re
import requests
import semver
import shutil
import subprocess
import tempfile
import yamale
import yaml
import zipfile
import csv
from collections import defaultdict, Counter
import pprint

from buildstockbatch.__version__ import __schema_version__
from buildstockbatch import sampler, workflow_generator, postprocessing
from buildstockbatch.exc import SimulationExists, ValidationError
from buildstockbatch.utils import path_rel_to_file, get_project_configuration, read_csv
from buildstockbatch.__version__ import __version__ as bsb_version

logger = logging.getLogger(__name__)

# Zone-condition families, as OpenStudio names them: "<family>: <zone>".
ZONE_FAMILIES = frozenset(
    {
        "Temperature",
        "Dewpoint Temperature",
        "Operative Temperature",
        "Radiant Temperature",
        "Humidity Ratio",
        "Relative Humidity",
    }
)
# Only the conditioned space is published. The two setpoints share the "Temperature: " prefix but
# are not zones -- dropping them as if they were loses the published setpoint series.
KEEP_ZONES = frozenset({"Conditioned Space", "Heating Setpoint", "Cooling Setpoint"})


def keep_timeseries_column(col: str) -> bool:
    """Should this raw OpenStudio timeseries column be written out?

    Drops two families of column that are generated but never published:

    * Zone conditions for anything but the conditioned space. Six columns per extra zone,
      1.29 MB of a 28.68 MB building-year, and the consumer keeps only the conditioned space.
    * The redundant emissions variants. Every Cambium scenario emits Net, Total,
      Electricity: Net and Electricity: Total, and all four are the identical series: the
      Cambium scenarios carry no combustion-fuel emissions (those live in the separate Fuel
      scenario), and Net differs from Total only with PV export. Verified on 210 files across
      all 35 upgrades -- 3,660 of 3,690 scenario-instances identical, the 30 exceptions being
      exactly the 2 files with PV. Keeping scenario-level Net only takes 60 columns to 15.
      Non-electric fuel totals are kept: they are the only source of the published
      out.emissions.<fuel>.total column.

    Dropping is by name and unconditional. Dropping "columns that happen to be equal" would make
    the schema depend on whether a building has PV.
    """
    family, sep, rest = col.partition(": ")
    if sep and family in ZONE_FAMILIES:
        return rest in KEEP_ZONES

    if col.startswith("Emissions: "):
        parts = col.split(": ")
        # Emissions: CO2e: <scenario>: <Net|Total>
        if len(parts) == 4:
            return parts[3] == "Net"
        # Emissions: CO2e: <scenario>: <Fuel>: <Net|Total>
        if len(parts) == 5:
            return parts[3] != "Electricity" and parts[4] == "Total"

    return True


# Key under which run_building() hands a simulation's timeseries column names back to
# run_job_batch(), which folds them and removes the key before the dpouts are written out.
TIMESERIES_COLUMNS_KEY = "__timeseries_columns__"

_timeseries_dest_cache: dict = {}


def timeseries_destination(cfg, output_dir):
    """Where a simulation's timeseries parquet goes: (filesystem, directory, key_buckets).

    With ``postprocessing.raw_timeseries_s3`` the parquet goes straight to S3 and nothing lands
    on the cluster filesystem. The filesystem object is cached per worker process: building one
    is cheap but not free, and this is called once per simulation.
    """
    pp = cfg.get("postprocessing") or {}
    if not pp.get("raw_timeseries_s3"):
        return LocalFileSystem(), f"{output_dir}/results/simulation_output/timeseries", 0

    s3_cfg = (pp.get("aws") or {}).get("s3")
    if not s3_cfg:
        raise ValidationError("postprocessing.raw_timeseries_s3 requires postprocessing.aws.s3 to say where to write.")
    run_name = os.path.basename(str(output_dir).rstrip("/\\"))
    ts_dir = f"{s3_cfg['bucket']}/{s3_cfg['prefix'].strip('/')}/{run_name}/{postprocessing.RAW_TIMESERIES_SUBDIR}"
    if ts_dir not in _timeseries_dest_cache:
        import s3fs  # noqa: PLC0415  -- imported lazily; it is slow and only needed for this path

        _timeseries_dest_cache[ts_dir] = s3fs.S3FileSystem()
    # 256 prefixes per upgrade, from the first PUT rather than after S3 repartitions a hot one
    return _timeseries_dest_cache[ts_dir], ts_dir, 256


class BuildStockBatchBase(object):
    # http://openstudio-builds.s3-website-us-east-1.amazonaws.com
    CONTAINER_RUNTIME = None
    LOGO = """
     _ __         _     __,              _ __
    ( /  )    o  //   /(    _/_       / ( /  )     _/_    /
     /--< , ,,  // __/  `.  /  __ _, /<  /--< __,  /  _, /
    /___/(_/_(_(/_(_/_(___)(__(_)(__/ |_/___/(_/(_(__(__/ /_
      Executing BuildStock projects with grace since 2018

"""

    def __init__(self, project_filename):
        self.project_filename = os.path.abspath(project_filename)

        # Load project file to self.cfg
        self.cfg = get_project_configuration(project_filename)

        self.buildstock_dir = self.cfg["buildstock_directory"]
        if not os.path.isdir(self.buildstock_dir):
            raise FileNotFoundError(f"buildstock_directory = {self.buildstock_dir} is not a directory.")
        self.project_dir = os.path.join(self.buildstock_dir, self.cfg["project_directory"])
        if not os.path.isdir(self.project_dir):
            raise FileNotFoundError(f"project_directory = {self.project_dir} is not a directory.")

        # Load in OS_VERSION and OS_SHA arguments if they exist in the YAML,
        # otherwise use defaults specified here.
        self.os_version = self.cfg["os_version"]
        self.os_sha = self.cfg["os_sha"]
        logger.debug(f"Using OpenStudio version: {self.os_version} with SHA: {self.os_sha}")

    @property
    def num_upgrades(self):
        return len(self.cfg.get("upgrades", []))

    @staticmethod
    def get_sampler_class(sampler_name):
        sampler_class_name = "".join(x.capitalize() for x in sampler_name.strip().split("_")) + "Sampler"
        return getattr(sampler, sampler_class_name)

    @staticmethod
    def get_workflow_generator_class(workflow_generator_block):
        generator_type = workflow_generator_block["type"]
        # version can be missing in older schema -> default to latest
        generator_version = workflow_generator_block.get("version", "2024.07.18")
        if generator_version not in workflow_generator.version2GeneratorClass[generator_type]:
            raise ValidationError(
                f"Invalid generator version {generator_version} for {generator_type}."
                f"Available versions are {workflow_generator.version2GeneratorClass[generator_type].keys()}"
            )
        return workflow_generator.version2GeneratorClass[generator_type][generator_version]

    @property
    def sampler(self):
        # Select a sampler
        Sampler = self.get_sampler_class(self.cfg["sampler"]["type"])
        return Sampler(self, **self.cfg["sampler"].get("args", {}))

    @staticmethod
    def openstudio_exe():
        return os.environ.get("OPENSTUDIO_EXE", "openstudio")

    def path_rel_to_projectfile(self, x):
        return path_rel_to_file(self.project_filename, x)

    def _get_weather_files(self):
        if "weather_files_path" in self.cfg:
            logger.debug("Copying weather files")
            weather_file_path = self.cfg["weather_files_path"]
            with zipfile.ZipFile(weather_file_path, "r") as zf:
                logger.debug("Extracting weather files to: {}".format(self.weather_dir))
                zf.extractall(self.weather_dir)
        else:
            logger.debug("Downloading weather files")
            r = requests.get(self.cfg["weather_files_url"], stream=True)
            with tempfile.TemporaryFile(dir=os.environ.get("LOCAL_SCRATCH")) as f:
                for chunk in r.iter_content(chunk_size=1024):
                    if chunk:
                        f.write(chunk)
                f.seek(0)
                with zipfile.ZipFile(f, "r") as zf:
                    logger.debug("Extracting weather files to: {}".format(self.weather_dir))
                    zf.extractall(self.weather_dir)

    @property
    def weather_dir(self):
        raise NotImplementedError

    @property
    def results_dir(self):
        raise NotImplementedError

    @property
    def output_dir(self):
        raise NotImplementedError

    @property
    def skip_baseline_sims(self):
        baseline_skip = self.cfg["baseline"].get("skip_sims", False)
        return baseline_skip

    @classmethod
    def get_reporting_measures(cls, cfg):
        if "reporting_measure_names" in cfg:
            return cfg["reporting_measure_names"]

        WorkflowGenerator = cls.get_workflow_generator_class(cfg["workflow_generator"])
        wg = WorkflowGenerator(cfg, 1)  # Number of datapoints doesn't really matter here
        return wg.reporting_measures()

    def run_batch(self):
        raise NotImplementedError

    @classmethod
    def create_osw(cls, cfg, n_datapoints, *args, **kwargs):
        WorkflowGenerator = cls.get_workflow_generator_class(cfg["workflow_generator"])
        osw_generator = WorkflowGenerator(cfg, n_datapoints)
        return osw_generator.create_osw(*args, **kwargs)

    @staticmethod
    def make_sim_dir(building_id, upgrade_idx, base_dir, overwrite_existing=False):
        real_upgrade_idx = 0 if upgrade_idx is None else upgrade_idx + 1
        sim_id = "bldg{:07d}up{:02d}".format(building_id, real_upgrade_idx)

        # Check to see if the simulation is done already and skip it if so.
        sim_dir = os.path.join(
            base_dir,
            "up{:02d}".format(real_upgrade_idx),
            "bldg{:07d}".format(building_id),
        )
        if os.path.exists(sim_dir) and not overwrite_existing:
            if os.path.exists(os.path.join(sim_dir, "run", "finished.job")):
                raise SimulationExists(
                    "{} exists and finished successfully".format(sim_id),
                    sim_id,
                    sim_dir,
                )
            elif os.path.exists(os.path.join(sim_dir, "run", "failed.job")):
                raise SimulationExists("{} exists and failed".format(sim_id), sim_id, sim_dir)
            else:
                shutil.rmtree(sim_dir)

        # Create the simulation directory
        os.makedirs(sim_dir, exist_ok=overwrite_existing)

        return sim_id, sim_dir

    @staticmethod
    def cleanup_sim_dir(
        sim_dir,
        dest_fs,
        simout_ts_dir,
        upgrade_id,
        building_id,
        low_disk=False,
        key_buckets=0,
        keep_timeseries_csv=False,
    ):
        """Clean up the output directory for a single simulation.

        :param sim_dir: simulation directory
        :type sim_dir: str
        :param dest_fs: filesystem destination of timeseries parquet file
        :type dest_fs: fsspec filesystem
        :param simout_ts_dir: simulation_output/timeseries directory to deposit timeseries parquet file
        :type simout_ts_dir: str
        :param upgrade_id: upgrade number for the simulation 0 for baseline, etc.
        :type upgrade_id: int
        :param building_id: building id from buildstock.csv
        :type building_id: int
        :param low_disk: If true, remove the simulation directory entirely to save disk space
        :type low_disk: bool
        :param key_buckets: If non-zero, insert a hash bucket directory between the upgrade and
            the file, spreading the keys over this many prefixes. S3 scales request rate per
            prefix and takes 30-60 minutes to repartition a hot one, so a run that opens with
            tens of thousands of concurrent PUTs into ``up00/`` can be throttled before S3
            reacts. Zero keeps the flat layout, which is what a POSIX destination wants.
        :type key_buckets: int
        :param keep_timeseries_csv: If true, leave run/results_timeseries.csv in place after
            writing its parquet. The local runner sets it: its runs are small, and ResStock's CI
            reads the raw CSV, which carries columns the parquet drops (see
            ``keep_timeseries_column``) under their unsuffixed OpenStudio names.
        :type keep_timeseries_csv: bool
        :return: the column names written to the timeseries parquet, or None if there was no
            timeseries to write. The raw schema is ragged across buildings -- a home with no
            garage, no PV and no heat pump has far fewer columns than one with all three -- and
            nothing reads every file to find the superset, so each simulation reports its own
            and the job folds them together (see ``write_timeseries_columns``).
        :rtype: list[str] | None
        """

        # Convert the timeseries data to parquet
        # and copy it to the results directory
        timeseries_columns = None
        output_dir = os.path.join(sim_dir, "run")
        timeseries_filepath = os.path.join(output_dir, "results_timeseries.csv")
        # FIXME: Allowing both names here for compatibility. Should consolidate on one timeseries filename.
        if os.path.isfile(timeseries_filepath):
            units_dict = read_csv(timeseries_filepath, nrows=1).transpose().to_dict()[0]
            skiprows = [1]
        else:
            timeseries_filepath = os.path.join(sim_dir, "run", "enduse_timeseries.csv")
            units_dict = {}
            skiprows = []

        schedules_filepaths = []
        for file in os.listdir(output_dir):
            if re.match(r"in.schedules.*\.csv", file):
                schedules_filepaths.append(os.path.join(output_dir, file))

        if os.path.isfile(timeseries_filepath):
            # Find the time columns present in the enduse_timeseries file
            possible_time_cols = ["time", "Time", "TimeDST", "TimeUTC"]
            cols = read_csv(timeseries_filepath, index_col=False, nrows=0).columns.tolist()
            actual_time_cols = [c for c in cols if c in possible_time_cols]
            if not actual_time_cols:
                logger.error(f"Did not find any time column ({possible_time_cols}) in {timeseries_filepath}.")
                raise RuntimeError(f"Did not find any time column ({possible_time_cols}) in {timeseries_filepath}.")

            tsdf = read_csv(timeseries_filepath, parse_dates=actual_time_cols, skiprows=skiprows)
            for col in actual_time_cols:
                tsdf[col] = tsdf[col].astype(pd.ArrowDtype(pa.timestamp("s")))
            for schedules_filepath in schedules_filepaths:
                schedules = read_csv(schedules_filepath, dtype=np.float64)
                # "Schedules: ceiling_fan", to match the OpenStudio naming of every other column.
                # The merge key is assigned after the rename on purpose: renaming it too would
                # make it "Schedules: TimeDST" and the merge would fail.
                schedules.rename(columns=lambda x: f"Schedules: {x}", inplace=True)
                schedules["TimeDST"] = tsdf["Time"]
                tsdf = tsdf.merge(schedules, how="left", on="TimeDST")

            # Build the published timestamp here rather than downstream, where it cost a per-row
            # Python call (293 ms/building). ResStock timestamps are end-of-interval, so step
            # back one interval before forcing the year and step forward again.
            #
            # Converting to EST pushes some intervals out of the simulation year, and forcing the
            # year wraps them round to the other end -- that rotation is the published
            # convention. Which end depends on the building's own timezone: east of EST the
            # series shifts back and the leading intervals wrap to December, west of it the
            # series shifts forward and the trailing intervals wrap to January. Both directions
            # happen in one run, so both are handled.
            if "TimeUTC" in actual_time_cols:
                local_time = tsdf["Time"].astype("datetime64[s]")
                timestep = local_time.diff().iloc[1]
                sim_year = local_time.iloc[0].year
                start = tsdf["TimeUTC"].astype("datetime64[s]") - pd.Timedelta(hours=5) - timestep
                behind = start.dt.year < sim_year
                if behind.any():
                    start = start.mask(behind, start + pd.DateOffset(years=1))
                ahead = start.dt.year > sim_year
                if ahead.any():
                    start = start.mask(ahead, start - pd.DateOffset(years=1))
                # Concatenate rather than insert: pandas 3 read_csv leaves one block per column, and
                # inserting into a frame with more than 100 blocks raises a PerformanceWarning.
                timestamp = (start + timestep).astype("datetime64[s]").rename("timestamp")
                tsdf = pd.concat([tsdf.drop(columns=actual_time_cols), timestamp], axis=1)
            else:
                # Legacy enduse_timeseries.csv has no TimeUTC to shift from; leave its time
                # columns alone rather than inventing a timestamp with different semantics.
                logger.warning(f"No TimeUTC column in {timeseries_filepath}; not building a timestamp column.")

            tsdf = tsdf[[col for col in tsdf.columns if keep_timeseries_column(col)]]

            def with_units(x):
                """End Use: Natural Gas: Range/Oven -> End Use: Natural Gas: Range/Oven: kBtu

                The raw OpenStudio name with the unit appended after ": ". A colon rather than
                HPXML's own "(MBtu)" convention because timeseries units contain parentheses and
                slashes -- Btu/(hr*ft^2), kgWater/kgDryAir -- so a parenthesised suffix cannot be
                parsed back out. With a colon the unit is always the last split(": ") element.
                """
                unit = units_dict.get(x)  # missing units (e.g. for time) gets nan
                unit = unit if isinstance(unit, str) else ""
                return f"{x}: {unit}" if unit else x

            tsdf.rename(columns=with_units, inplace=True)

            # float32 holds ~7 significant digits, which is more than the simulation resolves.
            # The timestamp column is datetime64 and so is not selected.
            float64_cols = tsdf.select_dtypes(include=["float64"]).columns
            tsdf[float64_cols] = tsdf[float64_cols].astype("float32")

            bucket = f"{building_id % key_buckets:02x}/" if key_buckets else ""
            postprocessing.write_dataframe_as_parquet(
                tsdf,
                dest_fs,
                f"{simout_ts_dir}/up{upgrade_id:02d}/{bucket}bldg{building_id:07d}.parquet",
            )
            timeseries_columns = list(tsdf.columns)
            del tsdf

            # The parquet now holds everything the published results need, so drop the CSV unless
            # asked to keep it: otherwise it is tarred into simulations_job*.tar.gz and kept for the
            # life of the run. It is by far the largest thing a simulation leaves behind -- 42 MB of text
            # against a 7.6 MB parquet, 86% of one job's tarball in the raw_ts_test_1k run -- so
            # at a million datapoints over 35 upgrades keeping it costs a few hundred TB that the
            # cluster filesystem does not have. Only the file just converted is removed; a run
            # whose timeseries could not be written keeps its CSV to be diagnosed from.
            if not keep_timeseries_csv:
                os.remove(timeseries_filepath)

        if low_disk:
            shutil.rmtree(sim_dir, ignore_errors=True)
            return timeseries_columns

        # Remove files already in data_point.zip
        zipfilename = os.path.join(sim_dir, "run", "data_point.zip")
        if os.path.isfile(zipfilename):
            with zipfile.ZipFile(zipfilename, "r") as zf:
                for filename in zf.namelist():
                    for filepath in (
                        os.path.join(sim_dir, "run", filename),
                        os.path.join(sim_dir, filename),
                    ):
                        if os.path.exists(filepath):
                            os.remove(filepath)

        # Remove reports dir
        reports_dir = os.path.join(sim_dir, "reports")
        if os.path.isdir(reports_dir):
            shutil.rmtree(reports_dir, ignore_errors=True)

        return timeseries_columns

    @classmethod
    def validate_project(cls, project_file):
        assert cls.validate_stratified_schema_version(project_file)
        assert cls.validate_project_schema(project_file)
        assert cls.validate_sampler(project_file)
        assert cls.validate_workflow_generator(project_file)
        assert cls.validate_misc_constraints(project_file)
        assert cls.validate_n_buildings_represented(project_file)
        assert cls.validate_xor_nor_schema_keys(project_file)
        assert cls.validate_reference_scenario(project_file)
        assert cls.validate_options_lookup(project_file)
        assert cls.validate_logic(project_file)
        assert cls.validate_measure_references(project_file)
        assert cls.validate_postprocessing_spec(project_file)
        assert cls.validate_publish_annual_results(project_file)
        assert cls.validate_resstock_or_comstock_version(project_file)
        assert cls.validate_openstudio_version(project_file)
        assert cls.validate_number_of_options(project_file)
        logger.info("Base Validation Successful")
        return True

    @staticmethod
    def get_buildstock_dir(project_file, cfg):
        buildstock_dir = cfg["buildstock_directory"]
        if os.path.isabs(buildstock_dir):
            return os.path.abspath(buildstock_dir)
        else:
            return os.path.abspath(os.path.join(os.path.dirname(project_file), buildstock_dir))

    @classmethod
    def validate_openstudio_path(cls, project_file):
        cfg = get_project_configuration(project_file)
        os_version = cfg["os_version"]
        os_sha = cfg["os_sha"]
        try:
            proc_out = subprocess.run(
                [cls.openstudio_exe(), "openstudio_version"],
                capture_output=True,
                text=True,
            )
        except FileNotFoundError:
            raise ValidationError(f"Cannot find openstudio at `{cls.openstudio_exe()}`")
        if proc_out.returncode != 0:
            raise ValidationError(f"OpenStudio failed with the following error {proc_out.stderr}")
        actual_os_version, actual_os_sha = proc_out.stdout.strip().split("+")
        if os_version != actual_os_version:
            raise ValidationError(f"OpenStudio version is {actual_os_version}, expected is {os_version}")
        if os_sha != actual_os_sha:
            raise ValidationError(
                f"OpenStudio version is correct at {os_version}, but the shas don't match. "
                f"Got {actual_os_sha}, expected {os_sha}"
            )
        return True

    @staticmethod
    def validate_sampler(project_file):
        cfg = get_project_configuration(project_file)
        sampler_name = cfg["sampler"]["type"]
        try:
            Sampler = BuildStockBatchBase.get_sampler_class(sampler_name)
        except AttributeError:
            raise ValidationError(f"Sampler class `{sampler_name}` is not available.")
        args = cfg["sampler"]["args"]
        Sampler.validate_args(project_file, **args)
        if issubclass(Sampler, sampler.PrecomputedSampler):
            sample_file = cfg["sampler"]["args"]["sample_file"]
            if not os.path.isabs(sample_file):
                sample_file = os.path.join(os.path.dirname(project_file), sample_file)
            else:
                sample_file = os.path.abspath(sample_file)
            buildstock_df = read_csv(sample_file, dtype=str)
            return BuildStockBatchBase.validate_buildstock_csv(project_file, buildstock_df)
        return True

    @staticmethod
    def validate_buildstock_csv(project_file, buildstock_df):
        param_option_dict, _ = BuildStockBatchBase.get_param_option_dict(project_file)
        # verify that all the Columns in buildstock_df only have values available in param_option_dict
        # param_option_dict has format: {column_name: [valid_option1, valid_option2, ...], ...}
        errors = []
        for column in buildstock_df.columns:
            if column in {"Building"}:
                continue
            if column not in param_option_dict:
                errors.append(f"Column {column} in buildstock_csv is not available in options_lookup.tsv")
                continue
            if "*" in param_option_dict[column]:
                continue  # skip validating options when wildcard is present
            for option in buildstock_df[column].unique():
                if option not in param_option_dict[column]:
                    errors.append(
                        f"Option {option} in column {column} of buildstock_csv is not available "
                        "in options_lookup.tsv"
                    )
        if errors:
            raise ValidationError("\n".join(errors))

        return True

    @classmethod
    def validate_workflow_generator(cls, project_file):
        cfg = get_project_configuration(project_file)
        WorkflowGenerator = cls.get_workflow_generator_class(cfg["workflow_generator"])
        return WorkflowGenerator(cfg, 1).validate()

    @staticmethod
    def validate_project_schema(project_file):
        cfg = get_project_configuration(project_file)
        schema_version = cfg.get("schema_version")
        version_schema = os.path.join(os.path.dirname(__file__), "schemas", f"v{schema_version}.yaml")
        if not os.path.isfile(version_schema):
            logger.error(f"Could not find validation schema for YAML version {schema_version}")
            raise FileNotFoundError(version_schema)
        schema = yamale.make_schema(version_schema)
        data = yamale.make_data(project_file, parser="ruamel")
        return yamale.validate(schema, data, strict=True)

    @staticmethod
    def validate_misc_constraints(project_file):
        # validate other miscellaneous constraints
        cfg = get_project_configuration(project_file)  # noqa F841

        return True

    @staticmethod
    def validate_stratified_schema_version(project_file):
        """Require schema_version 0.7 or later with the residential_stratified sampler.

        Schemas before 0.7 require baseline:n_buildings_represented, which the stratified sampler rejects (see
        validate_n_buildings_represented). Runs before the schema check, so that a stratified project on an
        older schema gets this message rather than the schema's "n_buildings_represented: Required field missing".
        """
        with open(project_file) as f:
            cfg = yaml.safe_load(f)
        if (cfg.get("sampler") or {}).get("type") != "residential_stratified":
            return True
        schema_version = str(cfg.get("schema_version", ""))
        try:
            schema_major_minor = tuple(int(x) for x in schema_version.split("."))
        except ValueError:
            return True  # Not a version number; the schema check reports it
        if schema_major_minor < (0, 7):
            raise ValidationError(
                f"The residential_stratified sampler requires schema_version 0.7 or later (got {schema_version}). "
                "Set schema_version: '0.7' and remove baseline:n_buildings_represented: building weights come "
                "from allocating the ACS housing unit catalogue to the sample, not from that key."
            )
        return True

    @staticmethod
    def validate_n_buildings_represented(project_file):
        """Require baseline:n_buildings_represented, except with the stratified sampler, which rejects it.

        The residential_stratified sampler's buildings are weighted by allocating the ACS housing unit
        catalogue to them in the publication pipeline, so the size of the published stock is set by the
        catalogue. A uniform n_buildings_represented / n_datapoints weight would be wrong for a stratified
        sample, so rather than silently ignore the key, refuse it.
        """
        cfg = get_project_configuration(project_file)
        sampler_name = cfg.get("sampler", {}).get("type")
        has_n_bldgs = "n_buildings_represented" in cfg["baseline"]
        if sampler_name == "residential_stratified":
            if has_n_bldgs:
                raise ValidationError(
                    "baseline:n_buildings_represented is not used with the residential_stratified sampler. "
                    "Building weights come from allocating the ACS housing unit catalogue to the sample "
                    "(postprocessing:publish_annual_results), so the catalogue sets the size of the stock. "
                    "Remove baseline:n_buildings_represented from the project file."
                )
        elif not has_n_bldgs:
            raise ValidationError(
                f"baseline:n_buildings_represented is required with the {sampler_name} sampler. "
                "It sets the weight of each simulated building (n_buildings_represented / n_datapoints)."
            )
        return True

    @staticmethod
    def validate_postprocessing_spec(project_file):
        cfg = get_project_configuration(project_file)  # noqa F841
        param_option_dict, _ = BuildStockBatchBase.get_param_option_dict(project_file)
        partition_cols = cfg.get("postprocessing", {}).get("partition_columns", [])
        invalid_cols = [c for c in partition_cols if c not in param_option_dict.keys()]
        if invalid_cols:
            raise ValidationError(f"The following partition columns are not valid: {invalid_cols}")
        return True

    @staticmethod
    def validate_publish_annual_results(project_file, force=False):
        """Validate requirements of the annual-results publication pipeline before a run starts.

        :param force: check even when postprocessing:publish_annual_results is not set. The
            --publishannualonly CLI flag publishes regardless of that config value, so the
            checks below have to run for it too; otherwise an unsupported sampler or a missing
            resstockpostproc is only discovered after the job has queued and started.
        """
        cfg = get_project_configuration(project_file)
        if not (force or cfg.get("postprocessing", {}).get("publish_annual_results", False)):
            return True
        errors = []
        if cfg.get("baseline", {}).get("skip_sims", False):
            errors.append(
                "postprocessing:publish_annual_results requires baseline simulations, but "
                "baseline:skip_sims is set. The publication pipeline allocates weights from "
                "baseline characteristics."
            )
        sampler_name = cfg.get("sampler", {}).get("type")
        if sampler_name not in postprocessing.SAMPLER_TO_PUBLICATION_TYPE:
            errors.append(
                f"Sampler type '{sampler_name}' is not supported by publish_annual_results. "
                f"Supported samplers: {sorted(postprocessing.SAMPLER_TO_PUBLICATION_TYPE)}"
            )
        if importlib.util.find_spec("resstockpostproc") is None:
            errors.append(
                "publish_annual_results requires the resstockpostproc package, which is not "
                "installed. Install it with `pip install <path-to-resstock>/postprocessing` "
                "(install.sh and create_kestrel_env.sh install it automatically when a resstock "
                "checkout with a postprocessing folder is found)."
            )
        if errors:
            raise ValidationError("\n".join(errors))
        return True

    @staticmethod
    def validate_xor_nor_schema_keys(project_file):
        cfg = get_project_configuration(project_file)
        major, minor = cfg.get("version", __schema_version__).split(".")
        if int(major) >= 0:
            if int(minor) >= 0:
                # xor
                if ("weather_files_url" in cfg.keys()) is ("weather_files_path" in cfg.keys()):
                    raise ValidationError("Both/neither weather_files_url and weather_files_path found in yaml root")

        return True

    @staticmethod
    def get_param_option_dict(project_file):
        cfg = get_project_configuration(project_file)
        param_option_dict = defaultdict(set)
        buildstock_dir = BuildStockBatchBase.get_buildstock_dir(project_file, cfg)
        options_lookup_path = f"{buildstock_dir}/resources/options_lookup.tsv"

        # fill in the param_option_dict with {'param1':['valid_option1','valid_option2' ...]} from options_lookup.tsv
        try:
            with open(options_lookup_path, "r") as f:
                options = csv.DictReader(f, delimiter="\t")
                invalid_options_lookup_str = ""  # Holds option/parameter names with invalid characters
                for row in options:
                    for col in ["Parameter Name", "Option Name"]:
                        invalid_chars = set(row[col]).intersection(set("|&()"))
                        invalid_chars = "".join(invalid_chars)
                        if invalid_chars:
                            invalid_options_lookup_str += f"{col}: '{row[col]}', Invalid chars: '{invalid_chars}' \n"
                    param_name, opt_name = row["Parameter Name"], row["Option Name"]
                    param_option_dict[row["Parameter Name"]].add(row["Option Name"])
                    if opt_name == "*" and row["Measure Dir"]:
                        invalid_options_lookup_str += f"{param_name}: '*' cannot pass arguments to measure.\n"
                    if "*" in param_option_dict[param_name] and len(param_option_dict[param_name]) > 1:
                        invalid_options_lookup_str += f"{param_name}: '*' cannot be mixed with other options\n"
        except FileNotFoundError as err:
            logger.error(f"Options lookup file not found at: '{options_lookup_path}'")
            raise err
        return param_option_dict, invalid_options_lookup_str

    @staticmethod
    def validate_options_lookup(project_file):
        """
        Validates that the parameter|options specified in the project yaml file is available in the options_lookup.tsv
        """
        cfg = get_project_configuration(project_file)
        (
            param_option_dict,
            invalid_options_lookup_str,
        ) = BuildStockBatchBase.get_param_option_dict(project_file)
        invalid_option_spec_counter = Counter()
        invalid_param_counter = Counter()
        invalid_option_counter_dict = defaultdict(Counter)

        def get_errors(source_str, option_str):
            """
            Gives multiline descriptive error message if the option_str is invalid. Returns '' otherwise
            :param source_str: the descriptive location where the option_str occurs in the yaml configuration.
            :param option_str: the param|option string representing the option choice. Can be joined by either || or &&
                               to form composite string. eg. param1|option1||param2|option2
            :return: returns empty string if the param|option is valid i.e. they are found in options_lookup.tsv
                     if not returns error message, close matches, and specifies where the error occurred (source_str)
            """
            if "||" in option_str and "&&" in option_str:
                invalid_option_spec_counter[(option_str, "has both || and && (not supported)")] += 1
                return ""

            if "||" in option_str or "&&" in option_str:
                splitter = "||" if "||" in option_str else "&&"
                errors = ""
                broken_options = option_str.split(splitter)
                if broken_options[-1] == "":
                    invalid_option_spec_counter[(option_str, "has trailing 'splitter'")] += 1
                    return ""
                for broken_option_str in broken_options:
                    new_source_str = source_str + f" in composite option '{option_str}'"
                    errors += get_errors(new_source_str, broken_option_str)
                return errors

            if not option_str or "|" == option_str:
                return f"* Option name empty. {source_str}\n"

            try:
                parameter_name, option_name = option_str.split("|")
            except ValueError:
                invalid_option_spec_counter[
                    (
                        option_str,
                        "has has too many or too few '|' (exactly 1 required).",
                    )
                ] += 1
                return ""

            if parameter_name not in param_option_dict:
                close_match = difflib.get_close_matches(parameter_name, param_option_dict.keys(), 1)
                close_match = close_match[0] if close_match else ""
                invalid_param_counter[(parameter_name, close_match)] += 1
                return ""

            if not option_name or option_name not in param_option_dict[parameter_name]:
                close_match = difflib.get_close_matches(option_name, list(param_option_dict[parameter_name]), 1)
                close_match = close_match[0] if close_match else ""
                invalid_option_counter_dict[parameter_name][(option_name, close_match)] += 1
                return ""

            return ""

        def get_all_option_str(source_str, inp):
            """
            Returns a list of (source_str, option_str) tuple by recursively traversing the logic inp structure.
            Check the get_errors function for more info about source_str and option_str
            :param source_str: the descriptive location where the inp logic is found
            :param inp: A nested apply_logic structure
            :return: List of tuples of (source_str, option_str) where source_str is the location in inp where the
                    option_str is found.
            """
            if not inp:
                return []
            if type(inp) == str:
                return [(source_str, inp)]
            elif type(inp) == list:
                return sum(
                    [get_all_option_str(source_str + f", in entry {count}", entry) for count, entry in enumerate(inp)],
                    [],
                )
            elif type(inp) == dict:
                if len(inp) > 1:
                    raise ValidationError(f"{source_str} the logic is malformed. Dict can't have more than one entry")
                source_str += f", in {list(inp.keys())[0]}"
                return sum([get_all_option_str(source_str, i) for i in inp.values()], [])

        # store all of the option_str in the project file as a list of (source_str, option_str) tuple
        source_option_str_list = []

        if "upgrades" in cfg:
            for upgrade_count, upgrade in enumerate(cfg["upgrades"]):
                upgrade_name = upgrade.get("upgrade_name", "") + f" (Upgrade Number: {upgrade_count})"
                source_str_upgrade = f"In upgrade '{upgrade_name}'"
                for option_count, option in enumerate(upgrade["options"]):
                    option_name = option.get("option", "") + f" (Option Number: {option_count})"
                    source_str_option = source_str_upgrade + f", in option '{option_name}'"
                    source_option_str_list.append((source_str_option, option.get("option")))
                    if "apply_logic" in option:
                        source_str_logic = source_str_option + ", in apply_logic"
                        source_option_str_list += get_all_option_str(source_str_logic, option["apply_logic"])

                if "package_apply_logic" in upgrade:
                    source_str_package = source_str_upgrade + ", in package_apply_logic"
                    source_option_str_list += get_all_option_str(source_str_package, upgrade["package_apply_logic"])

        #  TODO: refactor this into Sampler.validate_args
        if "downselect" in cfg or "downselect" in cfg.get("sampler", {}).get("type"):
            source_str = "In downselect"
            logic = cfg["downselect"]["logic"] if "downselect" in cfg else cfg["sampler"]["args"]["logic"]
            source_option_str_list += get_all_option_str(source_str, logic)

        # Gather all the errors in the option_str, if any
        error_message = ""
        for source_str, option_str in source_option_str_list:
            error_message += get_errors(source_str, option_str)

        if error_message:
            error_message = "Following option/parameter entries have problem:\n" + error_message + "\n"

        if invalid_option_spec_counter:
            error_message += "* Following option/parameter entries have problem:\n"
            for (invalid_entry, error), count in invalid_option_spec_counter.items():
                error_message += f"  '{invalid_entry}' {error} - used '{count}' times\n"

        if invalid_param_counter:
            error_message += "* Following parameters do not exist in options_lookup.tsv\n"
            for (param, close_match), count in invalid_param_counter.items():
                error_message += f"  '{param}' - used '{count}' times."
                if close_match:
                    error_message += f" Maybe you meant to use '{close_match}'.\n"
                else:
                    error_message += "\n"

        if invalid_option_counter_dict:
            "* Following options do not exist in options_lookup.tsv\n"
            for param, options_counter in invalid_option_counter_dict.items():
                for (option, close_match), count in options_counter.items():
                    error_message += f"For param '{param}', invalid option '{option}' - used {count} times."
                    if close_match:
                        error_message += f" Maybe you meant to use '{close_match}'.\n"
                    else:
                        error_message += "\n"

        if invalid_options_lookup_str:
            error_message = (
                "Following option/parameter names(s) have invalid characters in the options_lookup.tsv\n"
                + invalid_options_lookup_str
                + "*" * 80
                + "\n"
                + error_message
            )
        if not error_message:
            return True
        else:
            logger.error(error_message)
            raise ValidationError(error_message)

    @staticmethod
    def validate_logic(project_file):
        """
        Validates that the apply logic has basic consistency.
        Currently checks the following rules:
        1. A 'and' block or a 'not' block doesn't contain two identical options entry. For example, the following is an
        invalid block because no building can have both of those characteristics.
        not:
           - HVAC Heating Efficiency|ASHP, SEER 10, 6.2 HSPF
           - HVAC Heating Efficiency|ASHP, SEER 13, 7.7 HSPF
        """
        cfg = get_project_configuration(project_file)

        printer = pprint.PrettyPrinter()

        def get_option(element):
            return element.split("|")[0] if isinstance(element, str) else None

        def get_logic_problems(logic, parent=None):
            if isinstance(logic, list):
                all_options = [opt for el in logic if (opt := get_option(el))]
                problems = []
                if parent in ["not", "and", None, "&&"]:
                    for opt, count in Counter(all_options).items():
                        if count > 1:
                            parent_name = parent or "and"
                            problem_text = (
                                f"Option '{opt}' occurs {count} times in a '{parent_name}' block. "
                                f"It should occur at max one times. This is the block:\n{printer.pformat(logic)}"
                            )
                            if parent is None:
                                problem_text += "\nRemember a list without a parent is considered an 'and' block."
                            problems.append(problem_text)
                for el in logic:
                    problems += get_logic_problems(el)
                return problems
            elif isinstance(logic, dict):
                assert len(logic) == 1
                for key, val in logic.items():
                    if key not in ["or", "and", "not"]:
                        raise ValidationError(f"Invalid key {key}. Only 'or', 'and' and 'not' is allowed.")
                    return get_logic_problems(val, parent=key)
            elif isinstance(logic, str):
                if "&&" not in logic:
                    return []
                entries = logic.split("&&")
                return get_logic_problems(entries, parent="&&")
            else:
                raise ValidationError(f"Invalid logic element {logic} with type {type(logic)}")

        all_problems = []
        if "upgrades" in cfg:
            for upgrade_count, upgrade in enumerate(cfg["upgrades"]):
                upgrade_name = upgrade.get("upgrade_name", "")
                source_str_upgrade = f"upgrade '{upgrade_name}' (Upgrade Number:{upgrade_count})"
                for option_count, option in enumerate(upgrade["options"]):
                    option_name = option.get("option", "")
                    source_str_option = source_str_upgrade + f", option '{option_name}' (Option Number:{option_count})"
                    if "apply_logic" in option:
                        if problems := get_logic_problems(option["apply_logic"]):
                            all_problems.append((source_str_option, problems, option["apply_logic"]))

                if "package_apply_logic" in upgrade:
                    source_str_package = source_str_upgrade + ", in package_apply_logic"
                    if problems := get_logic_problems(upgrade["package_apply_logic"]):
                        all_problems.append(
                            (
                                source_str_package,
                                problems,
                                upgrade["package_apply_logic"],
                            )
                        )

        #  TODO: refactor this into Sampler.validate_args
        if "downselect" in cfg or "downselect" in cfg.get("sampler", {}).get("type"):
            source_str = "in downselect logic"
            logic = cfg["downselect"]["logic"] if "downselect" in cfg else cfg["sampler"]["args"]["logic"]
            if problems := get_logic_problems(logic):
                all_problems.append((source_str, problems, logic))

        if all_problems:
            error_str = ""
            for location, problems, logic in all_problems:
                error_str += f"There are following problems in {location} with this logic\n{printer.pformat(logic)}\n"
                problem_str = "\n".join(problems)
                error_str += f"The problems are:\n{problem_str}\n"
            raise ValidationError(error_str)
        else:
            return True

    @staticmethod
    def validate_measure_references(project_file):
        """
        Validates that the measures specified in the project yaml file are
        referenced in the options_lookup.tsv
        """
        cfg = get_project_configuration(project_file)
        measure_dirs = set()
        buildstock_dir = BuildStockBatchBase.get_buildstock_dir(project_file, cfg)
        options_lookup_path = f"{buildstock_dir}/resources/options_lookup.tsv"

        # fill in the param_option_dict with {'param1':['valid_option1','valid_option2' ...]} from options_lookup.tsv
        try:
            with open(options_lookup_path, "r") as f:
                options = csv.DictReader(f, delimiter="\t")
                for row in options:
                    if row["Measure Dir"]:
                        measure_dirs.add(row["Measure Dir"])
        except FileNotFoundError as err:
            logger.error(f"Options lookup file not found at: '{options_lookup_path}'")
            raise err

        def get_errors(source_str, measure_str):
            """
            Gives multiline descriptive error message if the measure_str is invalid. Returns '' otherwise
            :param source_str: the descriptive location where the measure_str occurs in the yaml configuration.
            :param measure_str: the string containing a reference to a measure directory
            :return: returns empty string if the measure_str is a valid measure
                     directory name as referenced in the options_lookup.tsv.
                     if not returns error message, close matches, and specifies
                     where the error occurred (source_str).
            """
            if measure_str not in measure_dirs:
                closest = difflib.get_close_matches(measure_str, list(measure_dirs))
                return f"Measure directory {measure_str} not found. Closest matches: {closest}" f" {source_str}\n"
            return ""

        source_measures_str_list = []

        if "measures_to_ignore" in cfg["baseline"]:
            source_str = "In baseline 'measures_to_ignore'"
            for measure_str in cfg["baseline"]["measures_to_ignore"]:
                source_measures_str_list.append((source_str, measure_str))

        error_message = ""
        for source_str, measure_str in source_measures_str_list:
            error_message += get_errors(source_str, measure_str)

        if not error_message:
            return True
        else:
            error_message = "Measure name(s)/directory(ies) is(are) invalid. \n" + error_message
            logger.error(error_message)
            raise ValidationError(error_message)

    @staticmethod
    def validate_reference_scenario(project_file):
        """
        Checks if the reference_scenario mentioned in an upgrade points to a valid upgrade
        """
        cfg = get_project_configuration(project_file)

        # collect all upgrade_names
        upgrade_names = set()
        for upgrade_count, upgrade in enumerate(cfg.get("upgrades", [])):
            upgrade_names.add(upgrade.get("upgrade_name", ""))

        warning_string = ""
        # check if the reference_scenario matches with any upgrade_names
        for upgrade_count, upgrade in enumerate(cfg.get("upgrades", [])):
            if "reference_scenario" in upgrade:
                if upgrade["reference_scenario"] not in upgrade_names:
                    warning_string += (
                        f"* In Upgrade '{upgrade.get('upgrade_name', '')}', reference_scenario: "
                        f"'{upgrade['reference_scenario']}' does not match any existing upgrade names \n"
                    )
                elif upgrade["reference_scenario"] == upgrade.get("upgrade_name", ""):
                    warning_string += (
                        f"* In Upgrade '{upgrade.get('upgrade_name', '')}', reference_scenario: "
                        f"'{upgrade['reference_scenario']}' points to the same upgrade \n"
                    )

        if warning_string:
            logger.warning(warning_string)

        return True  # Only print the warning, but always pass the validation

    @staticmethod
    def get_stock_version_info(project_file):
        cfg = get_project_configuration(project_file)
        buildstock_dir = BuildStockBatchBase.get_buildstock_dir(project_file, cfg)
        version_rb = os.path.join(buildstock_dir, "resources/buildstock.rb")
        if not os.path.exists(version_rb):
            return {}

        with open(version_rb, "r") as f:
            versions = dict(
                re.findall(
                    r"^\s*(ResStock|ComStock|BuildStockBatch|WorkflowGenerator)_Version\s*=\s*'(.+)'",
                    f.read(),
                    re.MULTILINE,
                )
            )
            return versions

    @staticmethod
    def validate_resstock_or_comstock_version(project_file):
        """
        Checks the minimum required version of BuildStockBatch against the version being used
        """
        cfg = get_project_configuration(project_file)
        version_info = BuildStockBatchBase.get_stock_version_info(project_file)
        if not version_info:
            return True
        BuildStockBatch_Version = semver.Version.parse(version_info["BuildStockBatch"])
        if bsb_version < BuildStockBatch_Version:
            if "ResStock" in version_info.keys():
                stock_version = version_info["ResStock"]
            elif "ComStock" in version_info.keys():
                stock_version = version_info["ComStock"]
            else:
                stock_version = "Unknown"
            val_err = (
                f"BuildStockBatch version {BuildStockBatch_Version} or above is required"
                f" for ResStock or ComStock version {stock_version}. Found {bsb_version}"
            )
            raise ValidationError(val_err)
        wg_version = cfg["workflow_generator"].get("version", "2024.07.18")
        wg_type = cfg["workflow_generator"]["type"]
        if wg_version not in workflow_generator.version2info[wg_type]:
            raise ValidationError(f"Workflow generator version {wg_version} not found")
        expected_version = version_info.get("WorkflowGenerator", "2024.07.18")
        if wg_version != expected_version:
            raise ValidationError(
                f"Workflow generator version {expected_version} is required by the buildstock."
                f"The yaml is asking for {wg_version}"
            )

        return True

    @staticmethod
    def validate_number_of_options(project_file):
        """Checks that there aren't more options than are allowed in the ApplyUpgrade measure.

        :param project_file: path to project file
        :type project_file: str
        :raises ValidationError: if there are more options defined than there are in the measure.
        :return: whether validation passes or not
        :rtype: bool
        """
        cfg = get_project_configuration(project_file)
        measure_xml_filename = os.path.join(cfg["buildstock_directory"], "measures", "ApplyUpgrade", "measure.xml")
        if os.path.exists(measure_xml_filename):
            measure_xml_tree = objectify.parse(measure_xml_filename)
            measure_xml = measure_xml_tree.getroot()
            n_options_in_measure = 0
            n_costs_per_option_in_measure = 0
            for argument in measure_xml.arguments.argument:
                m_option = re.match(r"^option_(\d+)$", str(argument.name))
                if m_option:
                    option_number = int(m_option.group(1))
                    n_options_in_measure = max(option_number, n_options_in_measure)
                m_costs = re.match(r"^option_(\d+)_cost_(\d+)_value", str(argument.name))
                if m_costs:
                    cost_number = int(m_costs.group(2))
                    n_costs_per_option_in_measure = max(cost_number, n_costs_per_option_in_measure)
            n_options_in_cfg = 0
            n_costs_in_cfg = 0
            for upgrade in cfg.get("upgrades", []):
                options = upgrade.get("options", [])
                n_options = len(options)
                n_costs = max(len(option.get("costs", [])) for option in options)
                n_options_in_cfg = max(n_options, n_options_in_cfg)
                n_costs_in_cfg = max(n_costs, n_costs_in_cfg)
            err_msgs = []
            if n_options_in_cfg > n_options_in_measure:
                err_msgs.append(
                    f"There are {n_options_in_cfg} options in an upgrade in your project file and only "
                    f"{n_options_in_measure} in the ApplyUpgrade measure."
                )
            if n_costs_in_cfg > n_costs_per_option_in_measure:
                err_msgs.append(
                    f"There are {n_costs_in_cfg} costs on an option in your project file and only "
                    f"{n_costs_per_option_in_measure} in the ApplyUpgrade measure."
                )
            if err_msgs:
                err_msgs.append(
                    "See https://github.com/NREL/buildstockbatch/wiki/Adding-Options-to-the-ApplyUpgrade-measure"
                )
                raise ValidationError("\n".join(err_msgs))

        return True

    @staticmethod
    def validate_openstudio_version(project_file):
        """
        Checks the required version of OpenStudio against the version being used
        """
        cfg = get_project_configuration(project_file)

        os_version = cfg["os_version"]
        version_path = "resources/hpxml-measures/HPXMLtoOpenStudio/resources/version.rb"
        version_rb = os.path.join(cfg["buildstock_directory"], version_path)
        if os.path.exists(version_rb):
            versions = {}
            with open(version_rb, "r") as f:
                for line in f:
                    line = line.strip()
                    for tool in ["OS_HPXML_Version", "OS_Version"]:
                        if line.startswith(tool):
                            lhs, rhs = line.split("=")
                            version, _ = rhs.split("#")
                            versions[tool] = eval(version.strip())
            OS_HPXML_Version = versions["OS_HPXML_Version"]
            OS_Version = versions["OS_Version"]
            if not os_version.startswith(OS_Version):
                val_err = (
                    f"OS version {OS_Version} is required"
                    f" for OS-HPXML version {OS_HPXML_Version}. Found {os_version}"
                )
                raise ValidationError(val_err)

        return True

    def get_dask_client(self):
        return Client()

    def cleanup_dask(self):
        pass

    def get_fs(self):
        return LocalFileSystem()

    def upload_results(self, *args, **kwargs):
        return postprocessing.upload_results(*args, **kwargs)

    def process_results(
        self,
        skip_combine=False,
        use_dask_cluster=True,
        continue_upload=False,
        replace_existing=False,
        publish_only=False,
    ):
        """Run the postprocessing steps that follow the simulations.

        :param publish_only: run only publish_annual_results, against the parquet an earlier
            postprocessing run already wrote. Nothing is combined, uploaded or removed. The
            publication pipeline is polars, not dask, so this path wants no dask cluster.
        """
        if use_dask_cluster:
            self.get_dask_client()  # noqa F841

        try:
            do_timeseries = False
            wfg_args = self.cfg["workflow_generator"].get("args", {})
            if self.cfg["workflow_generator"]["type"] == "residential_hpxml":
                if "simulation_output_report" in wfg_args.keys():
                    if "timeseries_frequency" in wfg_args["simulation_output_report"].keys():
                        do_timeseries = wfg_args["simulation_output_report"]["timeseries_frequency"] != "none"
            else:
                do_timeseries = "timeseries_csv_export" in wfg_args.keys()

            pp_cfg = self.cfg.get("postprocessing") or {}
            # The consumer may read the raw per-building files instead of the combined ones.
            do_combine = pp_cfg.get("combine_timeseries", True)

            fs = self.get_fs()
            if not (skip_combine or publish_only):
                postprocessing.combine_results(
                    fs, self.results_dir, self.cfg, do_timeseries=do_timeseries and do_combine
                )

            # Publish the superset of the raw files' ragged columns, which the combine would
            # otherwise have been the only thing to work out. Done whether or not the combine
            # ran, because the consumer of the raw files needs it either way.
            if do_timeseries and pp_cfg.get("raw_timeseries_s3") and not publish_only:
                ts_fs, ts_dir, _ = timeseries_destination(self.cfg, self.output_dir)
                postprocessing.combine_timeseries_columns(ts_fs, ts_dir)

            aws_conf = self.cfg.get("postprocessing", {}).get("aws", {})
            if ("s3" in aws_conf or "aws" in self.cfg) and not publish_only:
                s3_bucket, s3_prefix = self.upload_results(
                    aws_conf,
                    self.output_dir,
                    self.results_dir,
                    self.sampler.csv_path,
                    continue_upload=continue_upload,
                    replace_existing=replace_existing,
                )
                if "athena" in aws_conf:
                    postprocessing.create_athena_tables(
                        aws_conf,
                        os.path.basename(self.output_dir),
                        s3_bucket,
                        s3_prefix,
                    )

            # keep_individual_timeseries named a cleanup that nothing ever called, so runs that
            # asked for the per-simulation files to be removed kept them anyway. Under
            # raw_timeseries_s3 there is nothing here to remove: the files went straight to S3.
            if not pp_cfg.get("raw_timeseries_s3") and not publish_only:
                postprocessing.remove_intermediate_files(
                    fs,
                    self.results_dir,
                    keep_individual_timeseries=pp_cfg.get("keep_individual_timeseries", False),
                )

            # Publishing reads only the annual parquet the combine wrote and writes outside the
            # tree upload_results sweeps, so it depends on nothing above and nothing above
            # depends on it. It goes last so that a failure in this step -- the optional one,
            # and the one with no measured runtime at production scale -- leaves the uploaded
            # results and the Athena tables intact, and is cheap to retry on its own with
            # --publishannualonly.
            if publish_only or pp_cfg.get("publish_annual_results", False):
                postprocessing.publish_annual_results(fs, self.results_dir, self.cfg)
        finally:
            if use_dask_cluster:
                self.cleanup_dask()
