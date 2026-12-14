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

A new flag ``--publishannualonly`` has been added to ``buildstock_local`` and
``buildstock_kestrel``. It runs only ``publish_annual_results``, against the annual parquet an
earlier postprocessing run already wrote, and does nothing else: no combine, no upload, no
cleanup. See `Publishing the annual results separately`_.

Schema Updates
==============

Added the ``publication`` section to the kestrel configuration, holding ``time`` and
``node_memory_mb`` for the job ``--publishannualonly`` submits. It has no ``n_workers`` or
``n_procs``, because that job is a single polars process rather than a dask cluster.

Added ``sampling_region_version`` and ``null_building_threshold`` to
``postprocessing:publication``. The stratified allocation matches housing unit catalogue rows to
simulated buildings on ``in.sampling_region_id``, so it has to read the same
``sampling_regions_<version>.json`` the sample was drawn with; against any other version the two
sets of region ids are disjoint and every row misses. ``resstockpostproc`` has a default, but it
follows whichever version is current rather than whichever version produced the run, so pin it
in the project file for any run you expect to republish later.

Added the ``publish_annual_results`` configuration option to the postprocessing section in project yaml. When set to ``true``, additional processed annual results will be generated in both CSV and Parquet formats. This functionality, which only works for ResStock, leverages the ``resstockpostproc`` module's publishing functions. The output goes to ``postprocessing:publication:output_dir``, which defaults to a ``publication`` directory beside ``parquet``. Default is ``false``.

Added the ``raw_timeseries_s3`` and ``combine_timeseries`` configuration options to the postprocessing section in project yaml. With ``raw_timeseries_s3: true`` each simulation writes its timeseries parquet straight to S3 under ``timeseries_raw/upXX/``, so nothing lands on the cluster filesystem. With ``combine_timeseries: false`` those per-simulation files are not combined into the partitioned group files. Both default to the previous behaviour (``false`` and ``true`` respectively).

Annual postprocessing
=====================

**The ``results_csvs`` directory is no longer written.** ``results_upXX.csv.gz`` held exactly the same rows as ``parquet/baseline/results_up00.parquet`` and ``parquet/upgrades/upgrade=X/results_upXX.parquet``, which is what Athena and the downstream tooling read. Writing it was also the most expensive thing left in annual postprocessing: ``df.to_csv`` into a gzip stream is single-threaded Python formatting over several thousand columns a row, measured at roughly 17 ms a row, so a million dwelling units came to about four and a half hours per upgrade and no amount of hardware improved on it. Anything that read the CSVs should read the parquet instead.

**Each job now writes its results as parquet**, to ``results/simulation_output/results_parquet/results_jobN.parquet``, in place of ``results/simulation_output/results_jobN.json.gz``. ``job_id`` is a column of that file rather than something the reader parsed out of the filename. On a frame of this shape parquet is roughly 36x quicker to write than gzipped JSON, a third the size, and 19x quicker to read back, and the schema scan that used to parse every file end to end is now a read of their footers. Runs made before this still postprocess: ``combine_results`` falls back to ``results_job*.json.gz`` when there is no ``results_parquet`` directory.

The annual results are still staged once as parquet partitioned by upgrade, in an ``annual_staging`` directory beside ``parquet``, and each upgrade is read back from its own partition; the staged copy is deleted when the loop finishes. Previously each upgrade asked dask for ``results_df.groupby("upgrade").get_group(upgrade_id)``, and every one of those re-read every job file from scratch: one full pass over the whole run per upgrade, so the cost grew with the square of the number of upgrades. Jobs deliberately do not split their own results by upgrade, which would remove the staging pass: a production job holds only about 150 rows of a 4,450-column frame per upgrade, and parquet keeps per-column metadata and statistics in every file, so splitting costs 1.63x the bytes, 6x the write time and 40x the footer-scan cost. Writing each upgrade as its own row group instead prunes correctly on read but costs 25x the write time and 1.46x the bytes.

Publishing the annual results separately
========================================

``publish_annual_results`` used to be called from the last two lines of ``combine_results``, so
it could only ever happen as part of a combine. It is now a step of its own at the end of
``process_results``, and ``--publishannualonly`` runs that step alone.

The publication pipeline reads the annual parquet the combine wrote
(``parquet/baseline/results_up00.parquet`` and
``parquet/upgrades/upgrade=X/results_upXX.parquet``) and writes outside the tree the S3 upload
sweeps, so it depends on nothing else in postprocessing and nothing depends on it. Two
consequences:

* Publishing now runs **after** the upload and the Athena tables rather than before them. A
  failure in the optional step no longer costs you the essential ones.
* ``--publishannualonly`` publishes **whether or not** ``postprocessing:publish_annual_results``
  is set. A project that wants the two fully separated leaves the option ``false``, runs
  postprocessing, and publishes when it is ready. No existing project file changes behaviour.

On Kestrel this is a separate, single-node job rather than the heterogeneous postprocessing
job. ``resstockpostproc`` is polars with its own ``write_workers`` thread pool and has no dask
in it at all, so the postprocessing job's scheduler and its ``n_workers`` worker nodes were
idle for the whole of the publish. Size the new job with ``kestrel:publication:time`` and
``kestrel:publication:node_memory_mb``.

Unlike the other jobs it asks for no local scratch and names no partition. ``--partition=nvme``
and ``--tmp`` are there for dask workers spilling to ``$LOCAL_SCRATCH``, and only 256 Kestrel
nodes carry those drives; the publication pipeline reads and writes Lustre or S3 and never
touches local disk. Leaving the partition unset also lets slurm route on the walltime and
memory requested, so a ``node_memory_mb`` larger than a standard node finds a bigmem node, and
a long publication is not capped by the nvme partition's limit.

.. code-block:: bash

    # once postprocessing has finished
    buildstock_kestrel --publishannualonly your_project_file.yml
