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

Added the ``write_results_csvs`` configuration option to the postprocessing section in project yaml. Set it to ``false`` to skip ``results_csvs/results_upXX.csv.gz``, which duplicates the annual parquet. Default is ``true``.

Annual postprocessing performance
=================================

Two changes to ``combine_results``, neither of which changes its output:

* The annual results are now staged once as parquet partitioned by upgrade, and each upgrade is read back from its own partition. Previously each upgrade asked dask for ``results_df.groupby("upgrade").get_group(upgrade_id)``, and every one of those re-read every ``results_job*.json.gz`` from scratch: one full pass over the whole run per upgrade, so the cost grew with the square of the number of upgrades. The staged copy is written to an ``annual_staging`` directory beside ``parquet`` and deleted once the loop finishes.

* ``results_upXX.csv.gz`` is now formatted and compressed in parallel across the cluster, in slices of 10,000 rows whose gzip streams are concatenated into a single file. ``df.to_csv`` into a gzip stream is single-threaded Python formatting that runs at roughly 17 ms a row on a wide annual results frame, and no amount of hardware improved on it.
