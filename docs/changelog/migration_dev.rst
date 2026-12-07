.. |version| replace:: development

=======================================
What's new in buildstockbatch |version|
=======================================

.. admonition:: About this Document

    This document describes changes between buildstockbatch version 2022.11.0 and
    buildstockbatch version |version|

General
=======

This version should be backwards compatible with previous versions of
buildstockbatch.

See :doc:`changelog_dev` for details of this change.

New Flags
=========
A new flag ``low-disk`` has been added to ``buildstock_local`` to delete unused results and minimize hard-drive space used by buildstockbatch.

.. code-block:: text

  buildstock_local --help

  usage: buildstock_local [-h] [-j J] [-m] [--low-disk] [--postprocessonly | --uploadonly | --continue_upload | --validateonly | --samplingonly] project_filename

  positional arguments:
    project_filename

  options:
    -h, --help           show this help message and exit
    -j J                 Number of parallel simulations. Default: all cores.
    -m, --measures_only  Only apply the measures, but don't run simulations. Useful for debugging.
    --low-disk           Delete unused simulation result files immediately after processing to save disk space.
    --postprocessonly    Only do postprocessing, useful for when the simulations are already done
    --uploadonly         Only upload to S3, useful when postprocessing is already done. Ignores the upload flag in yaml. Errors out if files already exists in s3
    --continue_upload    Continue uploading to S3, useful when previous upload was interrupted.
    --validateonly       Only validate the proj

Schema Updates
==============

Added the ``publish_annual_results`` configuration option to the postprocessing section in project yaml. When set to ``true``, additional processed annual results will be generated in both CSV and Parquet formats. This functionality, which only works for ResStock, leverages the ``resstockpostproc`` module's publishing functions. The processed results are stored in a ``results_csvs_pub`` directory and a ``pub_annual`` subdirectory within the parquet directory. Default is ``false``.

Added the ``raw_timeseries_s3`` and ``combine_timeseries`` configuration options to the postprocessing section in project yaml. With ``raw_timeseries_s3: true`` each simulation writes its timeseries parquet straight to S3 under ``timeseries_raw/upXX/``, so nothing lands on the cluster filesystem. With ``combine_timeseries: false`` those per-simulation files are not combined into the partitioned group files. Both default to the previous behaviour (``false`` and ``true`` respectively).

Annual postprocessing
=====================

**The ``results_csvs`` directory is no longer written.** ``results_upXX.csv.gz`` held exactly the same rows as ``parquet/baseline/results_up00.parquet`` and ``parquet/upgrades/upgrade=X/results_upXX.parquet``, which is what Athena and the downstream tooling read. Writing it was also the most expensive thing left in annual postprocessing: ``df.to_csv`` into a gzip stream is single-threaded Python formatting over several thousand columns a row, measured at roughly 17 ms a row, so a million dwelling units came to about four and a half hours per upgrade and no amount of hardware improved on it. Anything that read the CSVs should read the parquet instead.

**Each job now writes its results as parquet**, to ``results/simulation_output/results_parquet/results_jobN.parquet``, in place of ``results/simulation_output/results_jobN.json.gz``. ``job_id`` is a column of that file rather than something the reader parsed out of the filename. On a frame of this shape parquet is roughly 36x quicker to write than gzipped JSON, a third the size, and 19x quicker to read back, and the schema scan that used to parse every file end to end is now a read of their footers. Runs made before this still postprocess: ``combine_results`` falls back to ``results_job*.json.gz`` when there is no ``results_parquet`` directory.

The annual results are still staged once as parquet partitioned by upgrade, in an ``annual_staging`` directory beside ``parquet``, and each upgrade is read back from its own partition; the staged copy is deleted when the loop finishes. Previously each upgrade asked dask for ``results_df.groupby("upgrade").get_group(upgrade_id)``, and every one of those re-read every job file from scratch: one full pass over the whole run per upgrade, so the cost grew with the square of the number of upgrades. Jobs deliberately do not split their own results by upgrade, which would remove the staging pass: a production job holds only about 150 rows of a 4,450-column frame per upgrade, and parquet keeps per-column metadata and statistics in every file, so splitting costs 1.63x the bytes, 6x the write time and 40x the footer-scan cost. Writing each upgrade as its own row group instead prunes correctly on read but costs 25x the write time and 1.46x the bytes.
