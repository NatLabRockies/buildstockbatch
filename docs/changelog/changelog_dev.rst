=====================
Development Changelog
=====================

.. changelog::
    :version: development
    :released: It has not been released

    .. change::
        :tags: general, feature
        :pullreq: 101
        :tickets: 101

        This is an example change. Please copy and paste it - for valid tags please refer to ``conf.py`` in the docs
        directory. ``pullreq`` should be set to the appropriate pull request number and ``tickets`` to any related
        github issues. These will be automatically linked in the documentation.


    .. change::
        :tags: kestrel, feature

        Kestrel jobs source the AWS credentials script named by the
        ``BUILDSTOCK_AWS_CREDENTIALS`` environment variable, set before
        running ``buildstock_kestrel``. Without it they source
        ``/kfs2/shared-projects/buildstock/aws_credentials.sh`` as before, so
        projects without access to that folder can upload to S3 with their own
        credentials.

    .. change::
        :tags: docker, bugfix
        :pullreq: 545

        The local image tag now includes the job identifier
        (nrel/buildstockbatch-crop:<job_identifier>), so two CROP runs on one
        machine no longer push each other's image. On AWS and GCP, CROP still
        pushes to the same remote repository as ComStock, but under the tag
        crop-<job_identifier> instead of <job_identifier>, so a CROP project
        and a ComStock project with the same job_identifier no longer replace
        each other's image. This changes the pushed tag; GCP clean deletes the
        new tag. k8s pushes to its configured image_repository with the
        unchanged <job_identifier> tag.

    .. change::
        :tags: docker, bugfix
        :pullreq: 543

        The aws, gcp and k8s backends tag their local image build
        nrel/buildstockbatch-crop instead of nrel/buildstockbatch, so CROP
        builds never overwrite the local image used by ComStock runs on the
        same machine. Pushed images are unchanged: the AWS ECR repository name
        stays nrel/buildstockbatch, and AWS no longer falls back to an
        unrelated ECR repository when that one does not exist yet.

    .. change::
        :tags: WorkflowGenerator, feature
        :pullreq: 480

        This PR adds a new version of the WorkflowGenerator for ResStock and ComStock that passes the buildstock_directory
        argument to BuildExistingModel and ApplyUpgrade measure. This is in support of the change in ResStock
        (and potentially in ComStock) to get rid of the lib folder.


    .. change::
        :tags: WorkflowGenerator, feature
        :pullreq: 483

        This PR adds the necessary copying of project_direcotry in HPC so that BSB can work in Kestrel.


    .. change::
        :tags: general, feature
        :pullreq: 490

        When running ``buildstock_local``, especially in CI, it is useful to be able to use minimal disk space.
        This PR adds a ``low-disk`` flag to use minimal disk space.


    .. change::
        :tags: postprocessing, feature
        :pullreq: 492


        Added support for publishing annual results in the postprocessing step. When enabled via the ``publish_annual_results``
        configuration option, the system will generate additional processed results in both CSV and Parquet formats.
        For resstock projects, this functionality leverages the ``resstockpostproc`` module's publishing functions.

    .. change::
        :tags: postprocessing, feature
        :pullreq: 499


        Added eplusout_err column in the results_csv to provide visibility into EnergyPlus warnings and errors. Especially useful
        for failed simulations.

    .. change::
        :tags: postprocessing, feature
        :pullreq: 500

        Added support for replacing existing results in s3 for buildstock_local. When --replace_existing is passed to buildstock_local,
        it will replace existing results in s3.

    .. change::
        :tags: postprocessing, feature
        :pullreq: 501

        Introduce a bunch of changes originating from issues in SDR run.
        1. Intermediate files are not cleaned up after postprocessing. This allows for re-running postprocessing.
        2. eplusout_err and step_failures are truncated to 100000 chars. eplusout_err is only collected if E+ terminated.
        3. Default for include_annual_emission_end_uses is changed to False.
        4. Default for timeseries_num_decimal_places is changed to 5.
        5. When SimulationOutputReport or ReportSimulationOutput is both missing in data_point_out.json (perhaps due to failure),
        add a key of for ReportSimulationOutput instead of SimulationOutputReport as the later is outdated.

    .. change::
        :tags: general, feature
        :pullreq: 517

        Adds ``include_annual_foo`` arguments to the Residential HPXML Workflow Generator.

    .. change::
        :tags: WorkflowGenerator, feature
        :pullreq: 528

        Adds Residential HPXML Workflow Generator version ``2026.10.05`` with
        support for constant electricity emissions factors using ``elec_value``.
        Each scenario must specify exactly one electricity factor source: an hourly
        schedule folder or a constant value. A project can include
        both scenarios that use hourly schedules and scenarios that use constant
        values. The previous
        ``2025.12.03`` generator remains available for existing projects.

    .. change::
        :tags: docker, feature
        :pullreq: 542

        The Dockerfile takes a required ``resstock`` build context
        (``--build-context resstock=<postprocessing dir>``); when given,
        resstockpostproc is installed into the image in the same uv resolve
        as buildstockbatch, followed by ``uv pip check`` (the build fails if
        the context has no pyproject.toml). When the project's
        postprocessing/ contains resstockpostproc (ResStock, not ComStock),
        the aws, gcp, and k8s backends stage a copy outside the repo
        (without .env, .venv or build leftovers) and pass it as that
        context (otherwise an empty one; a build without the context fails,
        so a cached layer can't leak resstockpostproc into ComStock
        images), so publish_annual_results works in cloud jobs and the
        Docker layer cache is kept. The image's Python
        venv moves from 3.11 to 3.12, which resstockpostproc requires.
        install.sh is now non-interactive (no read -p) and
        reads the ResStock location from the RESSTOCK_PATH environment
        variable (default ../resstock).

    .. change::
        :tags: k8s, bugfix
        :pullreq: 541

        The Kubernetes backend now atomically reserves the storage location
        with a namespaced Kubernetes Lease before building, pushing, and
        uploading job inputs, fixing a TOCTOU race where two concurrent runs
        could clobber shared inputs (config.json, jobs.tar.gz, assets.tar.gz).
        The Lease carries a TTL so it auto-expires if the holder crashes, is
        interrupted, or is removed via ``--clean``. Requires RBAC
        create/update/delete on ``leases`` (coordination.k8s.io/v1) in the
        namespace.

    .. change::
        :tags: aws, gcp, bugfix
        :pullreq: 536

        Cloud backends now build the image with ``docker buildx build`` instead of the Docker SDK's
        legacy builder, so builds work with Docker Desktop's containerd image store (for example on
        Apple Silicon). The build fails with a clear error if the docker CLI and the Docker SDK use
        different daemons. Containers started through the Docker SDK now use the ``json-file`` log
        driver, so their output can be read on hosts that default to the ``local`` driver. A new
        ``.dockerignore`` keeps ``.git``, virtual environments, ``.env`` and build leftovers out of
        the image.

    .. change::
        :tags: general, feature
        :pullreq: 537

        Adds a Kubernetes backend, ``buildstock_k8s``, that runs simulations as an Indexed Job and
        postprocessing as a second Job, with inputs and results on any S3-compatible object store
        (for example Ceph RGW on OpenStack). Configure it with the new ``k8s`` section of schema
        version 0.6. The Docker image now puts its Python virtual environment on ``PATH``.

    .. change::
        :tags: postprocessing, bugfix
        :pullreq: 535

        Postprocessing no longer fails with ``ArrowInvalid: Invalid null value`` when setting
        ``apply_upgrade.reference_scenario`` on pandas 3.

    .. change::
        :tags: local, bugfix
        :pullreq: 553

        ``buildstock_local --measures_only`` no longer fails when ``baseline.custom_gems`` is set.
        The option was inserted between ``--bundle`` and the Gemfile path.
