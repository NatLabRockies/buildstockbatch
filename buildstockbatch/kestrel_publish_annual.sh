#!/bin/bash

# Runs publish_annual_results on its own, against the parquet an earlier postprocessing job
# already wrote. Unlike kestrel_postprocessing.sh this starts no dask scheduler and no
# workers: the publication pipeline is polars with its own thread pool, so it is a single
# process on a single node.
#
# No --tmp and no --partition here either. The other scripts request local scratch on the
# nvme partition because dask workers spill to $LOCAL_SCRATCH; this pipeline reads and writes
# Lustre or S3 and never uses local disk, and only 256 Kestrel nodes have those drives.

echo "begin kestrel_publish_annual.sh"

echo "Job ID: $SLURM_JOB_ID"
echo "Hostname: $HOSTNAME"

df -i
df -h
free -h

module load python apptainer
source "$MY_PYTHON_ENV/bin/activate"
source /kfs2/shared-projects/buildstock/aws_credentials.sh

export PUBLISHANNUAL=1

echo "MEMORY: ${MEMORY}"

time python -u -m buildstockbatch.hpc kestrel "$PROJECTFILE"
