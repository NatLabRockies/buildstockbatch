from fsspec.implementations.local import LocalFileSystem
import gzip
import json
import logging
import os
import pandas as pd
import pathlib
import re
import pytest
import shutil
from unittest.mock import patch, MagicMock

from buildstockbatch import postprocessing
from buildstockbatch.base import BuildStockBatchBase
from buildstockbatch.exc import ValidationError
from buildstockbatch.utils import get_project_configuration

postprocessing.performance_report = MagicMock()


def test_report_additional_results_csv_columns(basic_residential_project_file):
    reporting_measures = ["ReportingMeasure1", "ReportingMeasure2"]
    project_filename, results_dir = basic_residential_project_file(
        raw=True, update_args={"reporting_measures": reporting_measures}
    )

    fs = LocalFileSystem()

    results_dir = pathlib.Path(results_dir)
    sim_out_dir = results_dir / "simulation_output"

    dpouts2 = []
    for filename in sim_out_dir.rglob("data_point_out.json"):
        with filename.open("rt", encoding="utf-8") as f:
            dpout = json.load(f)

        sim_dir = str(filename.parent.parent)
        upgrade_id = int(re.search(r"up(\d+)", sim_dir).group(1))
        building_id = int(re.search(r"bldg(\d+)", sim_dir).group(1))

        if dpout:  # Only for successful sims
            dpout["ReportingMeasure1"] = {"column_1": 1, "column_2": 2}
            dpout["ReportingMeasure2"] = {"column_3": 3, "column_4": 4}

        with filename.open("wt", encoding="utf-8") as f:
            json.dump(dpout, f)

        dpouts2.append(postprocessing.read_simulation_outputs(fs, reporting_measures, sim_dir, upgrade_id, building_id))

    with gzip.open(sim_out_dir / "results_job0.json.gz", "wt", encoding="utf-8") as f:
        json.dump(dpouts2, f)

    cfg = get_project_configuration(project_filename)

    postprocessing.combine_results(fs, results_dir, cfg, do_timeseries=False)

    for parquet_path in (
        results_dir / "parquet" / "baseline" / "results_up00.parquet",
        results_dir / "parquet" / "upgrades" / "upgrade=1" / "results_up01.parquet",
    ):
        df = pd.read_parquet(parquet_path)
        assert "Measure Failed" in df[df["building_id"] == 3]["step_failures"].iloc[0]
        assert (
            "EnergyPlus Terminated with Error: Building ID is 3" in df[df["building_id"] == 3]["eplusout_err"].iloc[0]
        )
        df = df[df["building_id"] != 3]
        assert (df["reporting_measure1.column_1"] == 1).all()
        assert (df["reporting_measure1.column_2"] == 2).all()
        assert (df["reporting_measure2.column_3"] == 3).all()
        assert (df["reporting_measure2.column_4"] == 4).all()


def test_empty_results_assertion(basic_residential_project_file, capsys):
    project_filename, results_dir = basic_residential_project_file({})

    fs = LocalFileSystem()
    results_dir = pathlib.Path(results_dir)
    sim_out_dir = results_dir / "simulation_output"
    shutil.rmtree(sim_out_dir)  # no results
    cfg = get_project_configuration(project_filename)

    with pytest.raises(ValueError, match=r"No simulation results found to post-process"):
        assert postprocessing.combine_results(fs, results_dir, cfg, do_timeseries=False)


def test_large_parquet_combine(basic_residential_project_file):
    # Test a simulated scenario where the individual timeseries parquet are larger than the max memory per partition
    # allocated for the parquet file combining.

    project_filename, results_dir = basic_residential_project_file()

    with patch.object(BuildStockBatchBase, "weather_dir", None), patch.object(
        BuildStockBatchBase, "get_dask_client"
    ), patch.object(BuildStockBatchBase, "results_dir", results_dir), patch.object(
        postprocessing, "MAX_PARQUET_MEMORY", 1
    ):  # set the max memory to just 1MB
        bsb = BuildStockBatchBase(project_filename)
        bsb.process_results()  # this would raise exception if the postprocessing could not handle the situation


def test_upgrade_missing_ts(basic_residential_project_file, mocker, caplog):
    caplog.set_level(logging.WARNING, logger="buildstockbatch.postprocessing")

    project_filename, results_dir = basic_residential_project_file()
    results_path = pathlib.Path(results_dir)
    for filename in (results_path / "simulation_output" / "timeseries" / "up01").glob("*.parquet"):
        os.remove(filename)

    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    bsb = BuildStockBatchBase(project_filename)
    bsb.process_results()

    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelname == "WARNING"
    assert record.message == "There are no timeseries files for upgrade1."


def test_no_combine_is_not_a_warning(basic_residential_project_file, mocker, caplog):
    """combine_timeseries: false is a choice, so it must not look like a fault in the log.

    This is the normal raw_timeseries_s3 arrangement: every simulation has already written its own
    file somewhere else, and nothing is meant to be combined here. A warning on that path sends
    whoever reads the log hunting for a problem that is not there.
    """
    caplog.set_level(logging.INFO, logger="buildstockbatch.postprocessing")

    project_filename, results_dir = basic_residential_project_file({"postprocessing": {"combine_timeseries": False}})
    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    BuildStockBatchBase(project_filename).process_results()

    assert [r.message for r in caplog.records if r.levelname == "WARNING"] == []
    assert any("combine_timeseries is false" in r.message for r in caplog.records)
    # The partitioning of timeseries files is not news on a run that writes none.
    assert not any("will be partitioned by" in r.message for r in caplog.records)


def test_combine_with_nothing_to_combine_warns(basic_residential_project_file, mocker, caplog):
    """A combine that was asked for and found no files anywhere is a broken run, and does warn."""
    caplog.set_level(logging.WARNING, logger="buildstockbatch.postprocessing")

    project_filename, results_dir = basic_residential_project_file()
    for upgrade_dir in (pathlib.Path(results_dir) / "simulation_output" / "timeseries").glob("up*"):
        for filename in upgrade_dir.glob("*.parquet"):
            os.remove(filename)

    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    BuildStockBatchBase(project_filename).process_results()

    messages = [r.message for r in caplog.records if r.levelname == "WARNING"]
    assert any("timeseries combine was asked for" in m for m in messages), messages


def test_publish_annual_results(basic_residential_project_file, mocker):
    """publish_annual_results invokes the resstockpostproc pipeline with the files bsb wrote."""
    project_filename, results_dir = basic_residential_project_file(
        {
            "schema_version": "0.6",
            "postprocessing": {"publish_annual_results": True, "publication": {"seed": 99}},
        }
    )

    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    mock_pipeline = mocker.MagicMock()
    mocker.patch.object(postprocessing, "get_annual_publishing_pipeline", return_value=mock_pipeline)
    # The fixture project uses the residential_quota sampler; pretend the results
    # have all the columns the quota publication path needs
    mocker.patch.object(postprocessing, "_missing_quota_publication_columns", return_value=[])

    bsb = BuildStockBatchBase(project_filename)
    bsb.process_results()

    assert mock_pipeline.call_count == 1
    args, kwargs = mock_pipeline.call_args
    assert args[0] == f"{results_dir}/parquet"
    assert args[1] == f"{results_dir}/publication"
    assert kwargs["sampler_type"] == "quota"
    assert kwargs["baseline_file"] == f"{results_dir}/parquet/baseline/results_up00.parquet"
    assert kwargs["upgrade_files"] == [f"{results_dir}/parquet/upgrades/upgrade=1/results_up01.parquet"]
    assert kwargs["allocation_seed"] == 99

    # The old partial-publication outputs must no longer be written
    results_path = pathlib.Path(results_dir)
    assert not (results_path / "results_csvs_pub").exists()
    assert not (results_path / "parquet" / "pub_annual").exists()

    # Unconfigured knobs are left to the pipeline's own defaults rather than pinned here
    assert "sampling_region_version" not in kwargs
    assert "null_building_threshold" not in kwargs
    assert "write_workers" not in kwargs


def test_publish_annual_results_passes_the_allocation_knobs(basic_residential_project_file, mocker):
    """The sample's region version reaches the allocation.

    The stratified allocation joins the ACS catalogue to the sample on in.sampling_region_id.
    resstockpostproc defaults to whichever sampling_regions_<version>.json is current, not to
    whichever one this run was sampled with, so a run on any other version has to say so or
    every catalogue row misses.
    """
    project_filename, results_dir = basic_residential_project_file(
        {
            "schema_version": "0.6",
            "postprocessing": {
                "publish_annual_results": True,
                "publication": {"sampling_region_version": "v6", "null_building_threshold": 0.02},
            },
        }
    )

    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    mock_pipeline = mocker.MagicMock()
    mocker.patch.object(postprocessing, "get_annual_publishing_pipeline", return_value=mock_pipeline)
    mocker.patch.object(postprocessing, "_missing_quota_publication_columns", return_value=[])

    BuildStockBatchBase(project_filename).process_results()

    _, kwargs = mock_pipeline.call_args
    assert kwargs["sampling_region_version"] == "v6"
    assert kwargs["null_building_threshold"] == 0.02


def test_publish_annual_results_skips_when_quota_columns_missing(basic_residential_project_file, mocker, caplog):
    """Missing quota-required columns produce a warning and skip publication only."""
    caplog.set_level(logging.WARNING, logger="buildstockbatch.postprocessing")
    project_filename, results_dir = basic_residential_project_file(
        {"schema_version": "0.6", "postprocessing": {"publish_annual_results": True}}
    )

    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    mock_pipeline = mocker.MagicMock()
    mocker.patch.object(postprocessing, "get_annual_publishing_pipeline", return_value=mock_pipeline)
    mocker.patch.object(
        postprocessing, "_missing_quota_publication_columns", return_value=["weight", "in.sampling_region_id"]
    )

    bsb = BuildStockBatchBase(project_filename)
    bsb.process_results()  # must complete despite skipping publication

    mock_pipeline.assert_not_called()
    assert any(
        "Skipping publish_annual_results" in record.message and "weight" in record.message for record in caplog.records
    )
    # Regular outputs are unaffected
    assert (pathlib.Path(results_dir) / "parquet" / "baseline" / "results_up00.parquet").exists()


def test_publish_annual_results_unsupported_filesystem(basic_residential_project_file, mocker):
    """Non-local, non-S3 filesystems (e.g. GCS) are rejected with a clear error."""
    project_filename, results_dir = basic_residential_project_file(
        {"schema_version": "0.6", "postprocessing": {"publish_annual_results": True}}
    )
    mocker.patch.object(postprocessing, "get_annual_publishing_pipeline", return_value=mocker.MagicMock())
    cfg = get_project_configuration(project_filename)

    class FakeGCSFileSystem:
        pass

    with pytest.raises(NotImplementedError, match="local and S3"):
        postprocessing.publish_annual_results(FakeGCSFileSystem(), results_dir, cfg)


def test_publish_annual_results_unsupported_sampler(basic_residential_project_file, mocker):
    project_filename, results_dir = basic_residential_project_file(
        {"schema_version": "0.6", "postprocessing": {"publish_annual_results": True}}
    )
    mocker.patch.object(postprocessing, "get_annual_publishing_pipeline", return_value=mocker.MagicMock())
    cfg = get_project_configuration(project_filename)
    cfg["sampler"]["type"] = "commercial_sobol"

    with pytest.raises(ValueError, match="not supported by publish_annual_results"):
        postprocessing.publish_annual_results(LocalFileSystem(), results_dir, cfg)


def test_validate_publish_annual_results_not_enabled(basic_residential_project_file):
    # Not enabled: passes regardless of other settings
    project_filename, _ = basic_residential_project_file({"baseline": {"skip_sims": True}})
    assert BuildStockBatchBase.validate_publish_annual_results(project_filename)


def test_validate_publish_annual_results_ok(basic_residential_project_file, mocker):
    # Enabled with everything satisfied (resstockpostproc presence mocked)
    mocker.patch("importlib.util.find_spec", return_value=object())
    project_filename, _ = basic_residential_project_file(
        {"schema_version": "0.6", "postprocessing": {"publish_annual_results": True}}
    )
    assert BuildStockBatchBase.validate_publish_annual_results(project_filename)


def test_validate_publish_annual_results_skip_sims(basic_residential_project_file, mocker):
    mocker.patch("importlib.util.find_spec", return_value=object())
    project_filename, _ = basic_residential_project_file(
        {
            "schema_version": "0.6",
            "baseline": {"skip_sims": True},
            "postprocessing": {"publish_annual_results": True},
        }
    )
    with pytest.raises(ValidationError, match="skip_sims"):
        BuildStockBatchBase.validate_publish_annual_results(project_filename)


def test_validate_publish_annual_results_unsupported_sampler(basic_residential_project_file, mocker):
    mocker.patch("importlib.util.find_spec", return_value=object())
    project_filename, _ = basic_residential_project_file(
        {
            "schema_version": "0.6",
            "sampler": {"type": "commercial_sobol", "args": {}},
            "postprocessing": {"publish_annual_results": True},
        }
    )
    with pytest.raises(ValidationError, match="not supported by publish_annual_results"):
        BuildStockBatchBase.validate_publish_annual_results(project_filename)


def test_validate_publish_annual_results_force(basic_residential_project_file, mocker):
    """--publishannualonly publishes with the config flag off, so its checks must still run."""
    mocker.patch("importlib.util.find_spec", return_value=object())
    project_filename, _ = basic_residential_project_file(
        {"schema_version": "0.6", "sampler": {"type": "commercial_sobol", "args": {}}}
    )
    # Without force the config flag is off, so validation is a no-op
    assert BuildStockBatchBase.validate_publish_annual_results(project_filename)
    with pytest.raises(ValidationError, match="not supported by publish_annual_results"):
        BuildStockBatchBase.validate_publish_annual_results(project_filename, force=True)


def _mock_publication_pipeline(mocker, results_dir):
    """Patch out everything publish_annual_results would reach outside bsb."""
    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    mocker.patch.object(postprocessing, "_missing_quota_publication_columns", return_value=[])
    return mocker.patch.object(postprocessing, "get_annual_publishing_pipeline", return_value=mocker.MagicMock())


def test_combine_results_does_not_publish(basic_residential_project_file, mocker):
    """Publishing is a step of process_results now, not the tail of the combine."""
    project_filename, results_dir = basic_residential_project_file(
        {"schema_version": "0.6", "postprocessing": {"publish_annual_results": True}}
    )
    mock_get_pipeline = _mock_publication_pipeline(mocker, results_dir)

    cfg = get_project_configuration(project_filename)
    postprocessing.combine_results(LocalFileSystem(), results_dir, cfg, do_timeseries=False)

    mock_get_pipeline.assert_not_called()


def test_publish_only_runs_nothing_else(basic_residential_project_file, mocker):
    """publish_only publishes and does not combine, upload or clean up."""
    project_filename, results_dir = basic_residential_project_file(
        {
            "schema_version": "0.6",
            "postprocessing": {
                "publish_annual_results": True,
                "aws": {"s3": {"bucket": "testbucket", "prefix": "testprefix"}},
            },
        }
    )
    mock_get_pipeline = _mock_publication_pipeline(mocker, results_dir)
    mock_combine = mocker.patch.object(postprocessing, "combine_results")
    mock_upload = mocker.patch.object(BuildStockBatchBase, "upload_results")
    mock_remove = mocker.patch.object(postprocessing, "remove_intermediate_files")

    BuildStockBatchBase(project_filename).process_results(publish_only=True)

    assert mock_get_pipeline.return_value.call_count == 1
    mock_combine.assert_not_called()
    mock_upload.assert_not_called()
    mock_remove.assert_not_called()


def test_publish_only_ignores_the_config_flag(basic_residential_project_file, mocker):
    """--publishannualonly publishes even when postprocessing:publish_annual_results is off,
    which is what lets a project keep postprocessing and publishing apart."""
    project_filename, results_dir = basic_residential_project_file({"schema_version": "0.6"})
    mock_get_pipeline = _mock_publication_pipeline(mocker, results_dir)
    mocker.patch.object(postprocessing, "combine_results")

    bsb = BuildStockBatchBase(project_filename)
    # A normal run with the flag off publishes nothing ...
    bsb.process_results()
    mock_get_pipeline.return_value.assert_not_called()
    # ... but asking for it explicitly does
    bsb.process_results(publish_only=True)
    assert mock_get_pipeline.return_value.call_count == 1


def test_validate_publish_annual_results_missing_package(basic_residential_project_file, mocker):
    mocker.patch("importlib.util.find_spec", return_value=None)
    project_filename, _ = basic_residential_project_file(
        {"schema_version": "0.6", "postprocessing": {"publish_annual_results": True}}
    )
    with pytest.raises(ValidationError, match="resstockpostproc"):
        BuildStockBatchBase.validate_publish_annual_results(project_filename)


@pytest.mark.parametrize(
    "scenario",
    [
        {"replace_existing": True, "continue_upload": False, "should_raise_error": False},
        {"replace_existing": False, "continue_upload": False, "should_raise_error": True},
        {"replace_existing": False, "continue_upload": True, "should_raise_error": False},
    ],
)
def test_replace_existing(basic_residential_project_file, mocker, scenario):
    """Test the replace_existing functionality."""
    # Set up a mock S3 environment
    mocker.patch("s3fs.S3FileSystem", new=mocker.MagicMock())
    mocker.patch("boto3.resource", new=mocker.MagicMock())

    # Create a basic residential project file
    project_filename, results_dir = basic_residential_project_file(
        {"postprocessing": {"aws": {"s3": {"bucket": "dummy", "prefix": "dummy"}}}}
    )

    # Mock the necessary objects
    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)

    # Create an instance of BuildStockBatchBase
    bsb = BuildStockBatchBase(project_filename)

    # Create some dummy result files
    results_path = pathlib.Path(results_dir)
    sim_out_dir = results_path / "simulation_output"
    sim_out_dir.mkdir(parents=True, exist_ok=True)
    (sim_out_dir / "results_job0.json.gz").touch()
    parquet_dir = results_path / "parquet"
    parquet_dir.mkdir(parents=True, exist_ok=True)

    # Mock the S3 filesystem and existing files
    mock_s3_resource = mocker.patch("boto3.resource").return_value
    mock_bucket = mock_s3_resource.Bucket.return_value
    run_prefix = f"dummy/{results_path.name}/"
    mock_bucket.meta.client.get_paginator.return_value.paginate.return_value = [
        {"CommonPrefixes": [{"Prefix": f"{run_prefix}baseline/"}]}
    ]
    mock_objects_filter_return_value = mocker.MagicMock()
    mock_objects_filter_return_value.delete.return_value = None
    mock_bucket.objects.filter.return_value = mock_objects_filter_return_value
    mock_objects_filter_return_value.__iter__.return_value = [mocker.MagicMock(key="dummy/path/results.csv.gz")]

    if scenario["should_raise_error"]:
        with pytest.raises(FileExistsError):
            bsb.upload_results(
                aws_conf=bsb.cfg.get("postprocessing", {}).get("aws", {}),
                output_dir=results_dir,
                results_dir=results_dir,
                buildstock_csv_filename=None,
                replace_existing=scenario["replace_existing"],
                continue_upload=scenario["continue_upload"],
            )
    else:
        bsb.upload_results(
            aws_conf=bsb.cfg.get("postprocessing", {}).get("aws", {}),
            output_dir=results_dir,
            results_dir=results_dir,
            buildstock_csv_filename=None,
            replace_existing=scenario["replace_existing"],
            continue_upload=scenario["continue_upload"],
        )
        if scenario["replace_existing"]:
            # The existing key is deleted by name, not by wiping the whole prefix
            mock_bucket.delete_objects.assert_called_once_with(
                Delete={"Objects": [{"Key": "dummy/path/results.csv.gz"}]}
            )
        else:
            mock_bucket.delete_objects.assert_not_called()


def test_upload_does_not_see_the_raw_timeseries_as_a_previous_upload(basic_residential_project_file, mocker):
    """The per-simulation parquet of a raw_timeseries_s3 run shares the run's prefix.

    It is this run's own output, so it must neither block the upload nor be deleted by
    --replace_existing.
    """
    mocker.patch("s3fs.S3FileSystem", new=mocker.MagicMock())
    mocker.patch("boto3.resource", new=mocker.MagicMock())

    project_filename, results_dir = basic_residential_project_file(
        {"postprocessing": {"aws": {"s3": {"bucket": "dummy", "prefix": "dummy"}}}}
    )
    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    bsb = BuildStockBatchBase(project_filename)

    results_path = pathlib.Path(results_dir)
    (results_path / "simulation_output").mkdir(parents=True, exist_ok=True)
    (results_path / "simulation_output" / "results_job0.json.gz").touch()
    (results_path / "parquet").mkdir(parents=True, exist_ok=True)

    mock_bucket = mocker.patch("boto3.resource").return_value.Bucket.return_value
    run_prefix = f"dummy/{results_path.name}/"
    mock_bucket.meta.client.get_paginator.return_value.paginate.return_value = [
        {"CommonPrefixes": [{"Prefix": f"{run_prefix}{postprocessing.RAW_TIMESERIES_SUBDIR}/"}]}
    ]

    # Nothing but raw timeseries is there, so this is a first upload: no flag needed, no error.
    bsb.upload_results(
        aws_conf=bsb.cfg.get("postprocessing", {}).get("aws", {}),
        output_dir=results_dir,
        results_dir=results_dir,
        buildstock_csv_filename=None,
    )
    mock_bucket.delete_objects.assert_not_called()
    # ... and the raw timeseries are never listed: there are tens of millions of them.
    mock_bucket.objects.filter.assert_not_called()


def test_previous_upload_keys_skip_the_raw_timeseries(mocker):
    """Only the run's own upload subdirectories are listed in full, never timeseries_raw/."""
    run_prefix = "prefix/run/"
    bucket = mocker.MagicMock()
    bucket.name = "bucket"
    bucket.meta.client.get_paginator.return_value.paginate.return_value = [
        {
            "Contents": [{"Key": f"{run_prefix}stray.txt"}],
            "CommonPrefixes": [
                {"Prefix": f"{run_prefix}baseline/"},
                {"Prefix": f"{run_prefix}{postprocessing.RAW_TIMESERIES_SUBDIR}/"},
            ],
        },
        {"CommonPrefixes": [{"Prefix": f"{run_prefix}upgrades/"}]},
    ]
    listed = {
        f"{run_prefix}baseline/": [mocker.MagicMock(key=f"{run_prefix}baseline/results_up00.parquet")],
        f"{run_prefix}upgrades/": [mocker.MagicMock(key=f"{run_prefix}upgrades/upgrade=1/results_up01.parquet")],
    }
    bucket.objects.filter.side_effect = lambda Prefix: listed[Prefix]

    keys = postprocessing.list_previous_upload_keys(bucket, run_prefix)

    assert keys == [
        f"{run_prefix}stray.txt",
        f"{run_prefix}baseline/results_up00.parquet",
        f"{run_prefix}upgrades/upgrade=1/results_up01.parquet",
    ]
    bucket.meta.client.get_paginator.return_value.paginate.assert_called_once_with(
        Bucket="bucket", Prefix=run_prefix, Delimiter="/"
    )
    assert [c.kwargs["Prefix"] for c in bucket.objects.filter.call_args_list] == [
        f"{run_prefix}baseline/",
        f"{run_prefix}upgrades/",
    ]


def _dpouts_from_raw_simulations(fs, sim_out_dir, reporting_measures=()):
    """Rebuild the dpouts a job would have aggregated, from the raw simulation output."""
    dpouts = []
    for filename in sim_out_dir.rglob("data_point_out.json"):
        sim_dir = str(filename.parent.parent)
        upgrade_id = int(re.search(r"up(\d+)", sim_dir).group(1))
        building_id = int(re.search(r"bldg(\d+)", sim_dir).group(1))
        dpouts.append(
            postprocessing.read_simulation_outputs(fs, list(reporting_measures), sim_dir, upgrade_id, building_id)
        )
    return dpouts


def test_write_job_results_keeps_every_column(basic_residential_project_file, tmp_path):
    """A job writes one parquet file, and no column is lost on the way in."""
    _, results_dir = basic_residential_project_file(raw=True)
    fs = LocalFileSystem()
    dpouts = _dpouts_from_raw_simulations(fs, pathlib.Path(results_dir) / "simulation_output")
    assert {d["upgrade"] for d in dpouts} == {0, 1}

    postprocessing.write_job_results(fs, str(tmp_path), 7, dpouts)

    written = pd.read_parquet(tmp_path / postprocessing.RESULTS_PARQUET_DIR / "results_job7.parquet")
    assert len(written) == len(dpouts)
    assert (written["job_id"] == 7).all()  # job_id is a column now, not something parsed from the filename
    assert sorted(written["upgrade"].unique()) == [0, 1]
    # UpgradeCosts.* exist only on the upgrade rows, which are not the first dpout, and
    # step_failures only on the failed one. pyarrow takes its column names from the first row
    # alone, so without the padding in write_job_results these would be dropped without a word.
    assert set().union(*(d.keys() for d in dpouts)) <= set(written.columns)
    assert written["UpgradeCosts.option_01_cost_usd"].notna().any()
    assert written["step_failures"].notna().any()


def test_write_job_results_with_no_simulations(tmp_path, caplog):
    """A job that produced nothing writes no file and says so, rather than an unreadable one."""
    caplog.set_level(logging.WARNING, logger="buildstockbatch.postprocessing")
    postprocessing.write_job_results(LocalFileSystem(), str(tmp_path), 3, [])

    assert not (tmp_path / postprocessing.RESULTS_PARQUET_DIR).exists()
    assert any("no simulation results" in record.message for record in caplog.records)


def test_job_parquet_and_json_gz_give_the_same_annual_results(basic_residential_project_file):
    """The parquet job layout produces what the legacy results_job*.json.gz produced.

    Runs combine_results over both layouts of the same simulations and compares the annual
    parquet, which is the whole point of the change: the layout is faster to write and read but
    must not alter a single value.
    """
    project_filename, results_dir = basic_residential_project_file(raw=True)
    fs = LocalFileSystem()
    results_dir = pathlib.Path(results_dir)
    sim_out_dir = results_dir / "simulation_output"
    dpouts = _dpouts_from_raw_simulations(fs, sim_out_dir)
    cfg = get_project_configuration(project_filename)

    annual = ("parquet/baseline/results_up00.parquet", "parquet/upgrades/upgrade=1/results_up01.parquet")

    with gzip.open(sim_out_dir / "results_job0.json.gz", "wt", encoding="utf-8") as f:
        json.dump(dpouts, f)
    postprocessing.combine_results(fs, results_dir, cfg, do_timeseries=False)
    from_json = {path: pd.read_parquet(results_dir / path) for path in annual}

    shutil.rmtree(results_dir / "parquet")
    (sim_out_dir / "results_job0.json.gz").unlink()
    postprocessing.write_job_results(fs, str(sim_out_dir), 0, dpouts)
    postprocessing.combine_results(fs, results_dir, cfg, do_timeseries=False)
    from_parquet = {path: pd.read_parquet(results_dir / path) for path in annual}

    for path in annual:
        pd.testing.assert_frame_equal(
            from_parquet[path].sort_index(axis=1), from_json[path].sort_index(axis=1), check_dtype=False
        )


def test_a_column_only_one_job_produced_survives(basic_residential_project_file):
    """Jobs write independently, so the run's columns are the union of theirs, not the first's.

    dd.read_parquet over a set of files takes its columns from the first file alone, so a column
    that job 0 never produced -- an upgrade cost where that job ran only baselines, a step failure
    where none of its simulations failed -- would be dropped from the whole run without a word.
    """
    project_filename, results_dir = basic_residential_project_file(raw=True)
    fs = LocalFileSystem()
    results_dir = pathlib.Path(results_dir)
    sim_out_dir = results_dir / "simulation_output"
    dpouts = _dpouts_from_raw_simulations(fs, sim_out_dir)

    # Split the simulations across two jobs so that one of them alone has the upgrade columns
    baselines = [d for d in dpouts if d["upgrade"] == 0]
    upgrades = [d for d in dpouts if d["upgrade"] == 1]
    assert baselines and upgrades
    postprocessing.write_job_results(fs, str(sim_out_dir), 0, baselines)
    postprocessing.write_job_results(fs, str(sim_out_dir), 1, upgrades)
    assert "UpgradeCosts.option_01_cost_usd" not in pd.read_parquet(
        sim_out_dir / postprocessing.RESULTS_PARQUET_DIR / "results_job0.parquet"
    )

    postprocessing.combine_results(fs, results_dir, get_project_configuration(project_filename), do_timeseries=False)

    up01 = pd.read_parquet(results_dir / "parquet" / "upgrades" / "upgrade=1" / "results_up01.parquet")
    assert "upgrade_costs.option_01_cost_usd" in up01.columns
    assert up01["upgrade_costs.option_01_cost_usd"].notna().any()


def test_annual_results_are_parquet_only(basic_residential_project_file, mocker):
    """Every upgrade lands as parquet, no CSVs are written, and the staged copy is cleaned up."""
    project_filename, results_dir = basic_residential_project_file()

    mocker.patch.object(BuildStockBatchBase, "weather_dir", None)
    mocker.patch.object(BuildStockBatchBase, "get_dask_client")
    mocker.patch.object(BuildStockBatchBase, "results_dir", results_dir)
    bsb = BuildStockBatchBase(project_filename)
    bsb.process_results()

    results_path = pathlib.Path(results_dir)
    assert (results_path / "parquet" / "baseline" / "results_up00.parquet").exists()
    assert (results_path / "parquet" / "upgrades" / "upgrade=1" / "results_up01.parquet").exists()
    assert not (results_path / "results_csvs").exists()
    assert list(results_path.rglob("results_up*.csv.gz")) == []
    # annual_staging is scratch space for splitting the results by upgrade, not an output
    assert not (results_path / "annual_staging").exists()


def test_read_staged_upgrade_matches_dask_read(tmp_path):
    """The per-upgrade read gives the same dataframe dd.read_parquet(...).compute() did.

    It exists so that no one task has to hold, and send to the client, a whole upgrade at once.
    """
    import dask.dataframe as dd

    n = 40
    df = pd.DataFrame(
        {
            "building_id": range(n),
            "upgrade": [0, 1] * (n // 2),
            "build_existing_model.state": ["CO", "TX", None, "WA"] * (n // 4),
            "report_simulation_output.energy_use_total_m_btu": [float(i) for i in range(n)],
            "apply_upgrade.applicable": [True, False, None, True] * (n // 4),
        }
    )
    staging_dir = tmp_path / "annual_staging"
    dd.from_pandas(df, npartitions=7).to_parquet(
        str(staging_dir), engine="pyarrow", partition_on=["upgrade"], write_index=False, write_metadata_file=False
    )
    fs = LocalFileSystem()
    for upgrade_id in (0, 1):
        upgrade_dir = str(staging_dir / f"upgrade={upgrade_id}")
        expected = dd.read_parquet(upgrade_dir, filesystem=fs, dtype_backend="pyarrow").compute()
        # dask reads "upgrade" back out of the directory name; combine_results sets it itself.
        expected = expected.drop(columns="upgrade")
        got = postprocessing.read_staged_upgrade(fs, upgrade_dir)
        assert len(fs.glob(f"{upgrade_dir}/*.parquet")) > 1
        pd.testing.assert_frame_equal(
            got.sort_values("building_id").reset_index(drop=True),
            expected.sort_values("building_id").reset_index(drop=True),
        )


def test_read_staged_upgrade_with_no_files(tmp_path):
    (tmp_path / "upgrade=3").mkdir()
    with pytest.raises(FileNotFoundError):
        postprocessing.read_staged_upgrade(LocalFileSystem(), str(tmp_path / "upgrade=3"))
