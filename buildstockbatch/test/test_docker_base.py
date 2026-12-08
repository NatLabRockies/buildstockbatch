"""Tests for the DockerBatchBase class."""

from fsspec.implementations.local import LocalFileSystem
import gzip
import json
import logging
import os
import pathlib
import re
from types import SimpleNamespace
import pytest
import shutil
import subprocess
import tarfile
import tempfile
from unittest.mock import MagicMock, PropertyMock

from buildstockbatch.cloud import docker_base
from buildstockbatch.cloud.docker_base import DockerBatchBase
from buildstockbatch.test.shared_testing_stuff import docker_available
from buildstockbatch.utils import get_project_configuration
from buildstockbatch import postprocessing

here = os.path.dirname(os.path.abspath(__file__))
resources_dir = os.path.join(here, "test_inputs", "test_openstudio_buildstock", "resources")


@docker_available
@pytest.mark.parametrize("skip_baseline_sims,expected", [(False, 10), (True, 5)])
def test_skip_baseline_sims(basic_residential_project_file, mocker, skip_baseline_sims, expected):
    """Test "skip_sims" baseline configuration's effect on ``n_sims``"""
    update_args = {"baseline": {"skip_sims": True}} if skip_baseline_sims else {}
    project_filename, results_dir = basic_residential_project_file(update_args)

    mocker.patch.object(DockerBatchBase, "results_dir", results_dir)
    sampler_property_mock = mocker.patch.object(DockerBatchBase, "sampler", new_callable=PropertyMock)
    sampler_mock = mocker.MagicMock()
    sampler_property_mock.return_value = sampler_mock
    # Hard-coded sampling output includes 5 buildings.
    sampler_mock.run_sampling = MagicMock(return_value=os.path.join(resources_dir, "buildstock_good.csv"))

    dbb = DockerBatchBase(project_filename)
    dbb.batch_array_size = 3
    DockerBatchBase.validate_project = MagicMock(return_value=True)

    with tempfile.TemporaryDirectory(prefix="bsb_") as tmpdir:
        _, batch_info = dbb._run_batch_prep(pathlib.Path(tmpdir))
        assert batch_info.n_sims == expected


@docker_available
def test_run_batch_prep(basic_residential_project_file, mocker):
    """Test that samples are created and bundled into batches correctly."""
    project_filename, results_dir = basic_residential_project_file()

    mocker.patch.object(DockerBatchBase, "results_dir", results_dir)
    sampler_property_mock = mocker.patch.object(DockerBatchBase, "sampler", new_callable=PropertyMock)
    sampler_mock = mocker.MagicMock()
    sampler_property_mock.return_value = sampler_mock
    # Hard-coded sampling output includes 5 buildings.
    sampler_mock.run_sampling = MagicMock(return_value=os.path.join(resources_dir, "buildstock_good.csv"))

    dbb = DockerBatchBase(project_filename)
    dbb.batch_array_size = 3
    DockerBatchBase.validate_project = MagicMock(return_value=True)

    with tempfile.TemporaryDirectory(prefix="bsb_") as tmpdir:
        tmppath = pathlib.Path(tmpdir)
        files_to_copy, batch_info = dbb._run_batch_prep(tmppath)
        sampler_mock.run_sampling.assert_called_once()

        # There are three sets of weather files...
        #   * "G2500210.epw" is unique; check for it (gz'd) in tmppath
        #   * "G2601210.epw" and "G2601390.epw" are dupes. One should be in
        #     tmppath; one should be copied to the other according to ``files_to_copy``
        #   Same for the .ddy and .stat files.
        assert os.path.isfile(tmppath / "weather" / "G2500210.epw.gz")
        assert os.path.isfile(tmppath / "weather" / "G2601210.epw.gz") or os.path.isfile(
            tmppath / "weather" / "G2601390.epw.gz"
        )
        assert ("G2601210.epw.gz", "G2601390.epw.gz") in files_to_copy or (
            "G2601390.epw.gz",
            "G2601210.epw.gz",
        ) in files_to_copy

        # Three job files should be created, with 10 total simulations, split
        # into batches of 4, 4, and 2 simulations.
        assert batch_info.n_sims == 10
        assert batch_info.n_sims_per_job == 4
        assert batch_info.job_count == 3
        jobs_file_path = tmppath / "jobs.tar.gz"
        with tarfile.open(jobs_file_path, "r") as tar_f:
            all_job_files = ["jobs", "jobs/job00000.json", "jobs/job00001.json", "jobs/job00002.json"]
            assert tar_f.getnames() == all_job_files
            simulations = []
            for filename in all_job_files[1:]:
                job = json.load(tar_f.extractfile(filename))
                assert filename == f"jobs/job{job['job_num']:05d}.json"
                assert job["n_datapoints"] == 5  # Total number of buildings
                assert len(job["batch"]) in (2, 4)  # Number of simulations in this batch
                simulations.extend(job["batch"])

            # Check that all 10 expected simulations are present
            assert len(simulations) == 10
            for building in range(1, 6):
                # Building baseline
                assert [building, None] in simulations
                # Building with upgrade 0
                assert [building, 0] in simulations

        # Measures find resources and housing characteristics both next to measures/ (current ResStock)
        # and under lib/ (older ResStock), which links to the single copy.
        extract_dir = tmppath / "extracted"
        with tarfile.open(tmppath / "assets.tar.gz", "r") as tar_f:
            tar_f.extractall(extract_dir)
        project_dir = dbb.cfg["project_directory"].strip("/")
        for path in (
            "measures",
            "resources/options_lookup.tsv",
            "lib/resources/options_lookup.tsv",
            f"{project_dir}/housing_characteristics",
            "lib/housing_characteristics",
        ):
            assert (extract_dir / path).exists(), path
        assert (extract_dir / "lib/resources").is_symlink()
        assert (extract_dir / "lib/housing_characteristics").is_symlink()


def test_prep_jobs_strips_slashes_from_project_directory(basic_residential_project_file, mocker, tmp_path):
    project_filename, _ = basic_residential_project_file()
    mocker.patch("buildstockbatch.cloud.docker_base.docker.DockerClient")
    sampler_property_mock = mocker.patch.object(DockerBatchBase, "sampler", new_callable=PropertyMock)
    sampler_mock = mocker.MagicMock()
    sampler_property_mock.return_value = sampler_mock
    sampler_mock.run_sampling = MagicMock(return_value=os.path.join(resources_dir, "buildstock_good.csv"))

    dbb = DockerBatchBase(project_filename)
    dbb.batch_array_size = 3
    dbb.cfg["project_directory"] = f"/{dbb.cfg['project_directory']}/"

    dbb._prep_jobs_for_batch(tmp_path)

    with tarfile.open(tmp_path / "assets.tar.gz", "r") as tar_f:
        names = tar_f.getnames()
        assert "project_resstock_national/housing_characteristics" in names
        assert not any("//" in name or name.startswith("/") for name in names)
        hc_link = tar_f.getmember("lib/housing_characteristics")
        assert hc_link.linkname == "../project_resstock_national/housing_characteristics"


def test_prep_jobs_lib_project_directory_skips_self_referencing_symlink(
    basic_residential_project_file, mocker, tmp_path
):
    """When project_directory is "lib", the archive already ships
    lib/housing_characteristics as a real directory, so no self-referencing
    symlink is created for it. The lib/resources compatibility symlink is kept."""
    project_filename, _ = basic_residential_project_file()
    mocker.patch("buildstockbatch.cloud.docker_base.docker.DockerClient")
    sampler_property_mock = mocker.patch.object(DockerBatchBase, "sampler", new_callable=PropertyMock)
    sampler_mock = mocker.MagicMock()
    sampler_property_mock.return_value = sampler_mock
    sampler_mock.run_sampling = MagicMock(return_value=os.path.join(resources_dir, "buildstock_good.csv"))

    dbb = DockerBatchBase(project_filename)
    dbb.batch_array_size = 3
    # Override to "lib": self.project_dir still points at project_resstock_national
    # (created by the fixture), but hc_arcname becomes "lib/housing_characteristics",
    # so the archive already places housing_characteristics under lib/.
    dbb.cfg["project_directory"] = "lib"

    dbb._prep_jobs_for_batch(tmp_path)

    with tarfile.open(tmp_path / "assets.tar.gz", "r") as tar_f:
        names = tar_f.getnames()
        assert "lib/housing_characteristics" in names
        assert "lib/resources" in names
        # lib/housing_characteristics is a real directory, not a symlink
        hc_member = tar_f.getmember("lib/housing_characteristics")
        assert hc_member.type == tarfile.DIRTYPE
        # No symlink entry at lib/housing_characteristics
        symlink_entries = [
            m.name for m in tar_f.getmembers() if m.type == tarfile.SYMTYPE and m.name == "lib/housing_characteristics"
        ]
        assert not symlink_entries
        # lib/resources compatibility symlink is still present
        resources_link = tar_f.getmember("lib/resources")
        assert resources_link.type == tarfile.SYMTYPE


def test_get_weather_files_to_download():
    resources_dir_path = pathlib.Path(resources_dir)
    options_file = resources_dir_path / "options_lookup.tsv"
    buildstock_file = resources_dir_path / "buildstock_good.csv"

    with tempfile.TemporaryDirectory(prefix="bsb_") as sim_dir_str:
        sim_dir = pathlib.Path(sim_dir_str)
        os.makedirs(sim_dir / "lib" / "resources")
        os.makedirs(sim_dir / "lib" / "housing_characteristics")
        shutil.copy(options_file, sim_dir / "lib" / "resources")
        shutil.copy(buildstock_file, sim_dir / "lib" / "housing_characteristics" / "buildstock.csv")

        jobs_d = {
            "job_num": 0,
            "n_datapoints": 10,
            "batch": [
                [1, None],
                [5, None],
            ],
        }

        files = docker_base.determine_weather_files_needed_for_job(sim_dir, jobs_d)
        assert files == {
            "empty.epw",
            "empty.stat",
            "empty.ddy",
            "weather/G2500210.epw",
            "weather/G2601390.epw",
            "weather/G2500210.ddy",
            "weather/G2601390.ddy",
            "weather/G2500210.stat",
            "weather/G2601390.stat",
        }


def test_run_simulations(basic_residential_project_file):
    """
    Test running a single batch of simulation.

    This doesn't provide all the necessary inputs for the simulations to succeed, but it confirms that they are
    attempted, that the output files are produced, and that intermediate files are cleaned up.
    """
    jobs_d = {
        "job_num": 0,
        "n_datapoints": 10,
        "batch": [
            [1, None],
            [5, None],
        ],
    }
    fs = LocalFileSystem()
    project_filename, results_dir = basic_residential_project_file()
    cfg = get_project_configuration(project_filename)

    with tempfile.TemporaryDirectory(prefix="bsb_") as temp_dir_str:
        temp_path = pathlib.Path(temp_dir_str)
        sim_dir = temp_path / "simdata" / "openstudio"
        os.makedirs(sim_dir)
        # Lay out the measures as the assets tarball does in the container, and make the configured
        # buildstock_directory unusable so the test fails if run_simulations reads from it.
        buildstock_path = pathlib.Path(cfg["buildstock_directory"])
        for measure_path in ("measures", "resources/hpxml-measures"):
            if (buildstock_path / measure_path).is_dir():
                shutil.copytree(buildstock_path / measure_path, sim_dir / measure_path)
        cfg["buildstock_directory"] = str(temp_path / "not_in_the_container")
        # sim_dir is also the working directory (defined in the nrel/openstudio
        # Dockerfile), which some file operations depend on.
        old_cwd = os.getcwd()
        os.chdir(sim_dir)
        bucket = temp_path / "bucket"
        os.makedirs(bucket / "test_prefix" / "results" / "simulation_output")

        DockerBatchBase.run_simulations(cfg, 0, jobs_d, sim_dir, fs, f"{bucket}/test_prefix")

        output_dir = bucket / "test_prefix" / "results" / "simulation_output"
        assert sorted(os.listdir(output_dir)) == ["results_job0.json.gz", "simulations_job0.tar.gz"]

        # Check that buildings 1 and 5 (specified in jobs_d) are in the results
        with gzip.open(output_dir / "results_job0.json.gz", "r") as f:
            results = json.load(f)
        assert len(results) == 2
        for building in results:
            assert building["building_id"] in (1, 5)

        # Check that files were cleaned up correctly
        assert not os.listdir(sim_dir)
        os.chdir(old_cwd)


def test_find_missing_tasks(basic_residential_project_file, mocker):
    project_filename, results_dir = basic_residential_project_file()
    results_dir = os.path.join(results_dir, "results")
    mocker.patch.object(DockerBatchBase, "results_dir", results_dir)
    dbb = DockerBatchBase(project_filename)

    existing_results = [1, 3, 5]
    missing_results = [0, 2, 4, 6]
    os.makedirs(os.path.join(results_dir, "simulation_output"))
    for res in existing_results:
        # Create empty results files
        with open(os.path.join(results_dir, f"simulation_output/results_job{res}.json.gz"), "w"):
            pass

    assert dbb.find_missing_tasks(7) == len(missing_results)

    with open(os.path.join(results_dir, "missing_tasks.txt"), "r") as f:
        assert [int(t) for t in f.readlines()] == missing_results


def test_log_summary(basic_residential_project_file, mocker, caplog):
    """
    Test logging a summary of simulation statuses.
    """
    project_filename, results_dir = basic_residential_project_file()
    fs = LocalFileSystem()
    mocker.patch.object(DockerBatchBase, "results_dir", results_dir)
    dbb = DockerBatchBase(project_filename)
    cfg = get_project_configuration(project_filename)

    postprocessing.combine_results(fs, results_dir, cfg, do_timeseries=False)

    with caplog.at_level(logging.INFO):
        dbb.log_summary()
        assert "Upgrade 01   Success: 3        Fail: 1" in caplog.text
        assert "Baseline     Success: 3        Fail: 1" in caplog.text
        assert "Total        Success: 6        Fail: 2" in caplog.text


@pytest.mark.parametrize("returncode", [0, 1])
def test_build_image_uses_buildx(tmp_path, mocker, returncode):
    """build_image builds linux/amd64 with the buildx CLI and raises on a failed build."""
    run = mocker.patch.object(
        docker_base.subprocess, "run", return_value=MagicMock(returncode=returncode, stdout="sha256:abc\n")
    )
    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"
    dbb.docker_client = MagicMock()
    dbb.docker_client.images.get.return_value.id = "sha256:abc"
    dbb.docker_client.containers.run.return_value = b"3.10.0"

    if returncode:
        with pytest.raises(RuntimeError, match="docker image build failed"):
            dbb.build_image("aws")
    else:
        dbb.build_image("aws")
    cmd = run.call_args_list[0].args[0]
    assert cmd[:3] == ["docker", "buildx", "build"]
    for flag, value in [("--platform", "linux/amd64"), ("--target", "buildstockbatch"), ("--tag", dbb.docker_image)]:
        assert cmd[cmd.index(flag) + 1] == value
    assert "CLOUD_PLATFORM=aws" in cmd and "OS_VER=3.10.0" in cmd and "--load" in cmd
    assert dbb.docker_client.containers.run.called == (returncode == 0)
    for call in dbb.docker_client.containers.run.call_args_list:
        assert call.kwargs["log_config"] == {"type": "json-file"}


@pytest.mark.parametrize("postproc_pkg", ["resstockpostproc", "comstockpostproc", None])
@pytest.mark.parametrize("returncode", [0, 1])
def test_build_image_bundles_resstock_postprocessing(tmp_path, mocker, postproc_pkg, returncode):
    """build_image bundles a ResStock postprocessing/, leaves ComStock alone, and cleans up even on failure."""
    has_postproc = postproc_pkg == "resstockpostproc"
    root_path = pathlib.Path(docker_base.__file__).parent.parent.parent
    staged_dirs = []
    leaked_during_build = []

    def fake_run(cmd, *args, **kwargs):
        if cmd[:3] == ["docker", "buildx", "build"]:
            ctx = next((a for a in cmd if a.startswith("resstock=")), None)
            if ctx:
                staged = pathlib.Path(ctx.split("=", 1)[1])
                staged_dirs.append(staged)
                assert (staged / "pyproject.toml").exists() == has_postproc
                if not has_postproc:
                    assert list(staged.iterdir()) == []
                leaked_during_build.extend(n for n in (".env", ".venv") if (staged / n).exists())
        return MagicMock(returncode=returncode, stdout="sha256:abc\n")

    mocker.patch.object(docker_base.subprocess, "run", side_effect=fake_run)
    if postproc_pkg:
        (tmp_path / "postprocessing" / postproc_pkg).mkdir(parents=True)
        (tmp_path / "postprocessing" / "pyproject.toml").write_text("")
        # Local secrets and venvs (ignored by ResStock's postprocessing/.gitignore) must not reach the image.
        (tmp_path / "postprocessing" / ".env").write_text("AWS_SECRET_ACCESS_KEY=x")
        (tmp_path / "postprocessing" / ".venv" / "bin").mkdir(parents=True)
    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"
    dbb.docker_client = MagicMock()
    dbb.docker_client.images.get.return_value.id = "sha256:abc"
    dbb.docker_client.containers.run.return_value = b"3.10.0"

    if returncode:
        with pytest.raises(RuntimeError, match="docker image build failed"):
            dbb.build_image("aws")
    else:
        dbb.build_image("aws")
    cmd = docker_base.subprocess.run.call_args_list[0].args[0]
    # The postprocessing copy goes in a named build context, never as a build arg that busts the layer cache.
    assert not any(a.startswith("RESSTOCK_PATH=") for a in cmd)
    # ComStock checkouts also have postprocessing/; bundling it would change (and break) ComStock image builds.
    # Always passed, empty when not bundling: a missing context lets BuildKit reuse a populated COPY layer.
    assert len(staged_dirs) == 1
    assert leaked_during_build == []
    for staged in staged_dirs:
        # Staged outside the repo, so `COPY .` never sees it, and removed afterwards.
        assert root_path not in staged.parents
        assert not staged.parent.exists()


def test_build_image_cleans_up_staged_postprocessing_on_copy_error(tmp_path, mocker):
    """build_image removes the staged resstock-src-* directory even if shutil.copytree fails."""
    (tmp_path / "postprocessing" / "resstockpostproc").mkdir(parents=True)
    mocker.patch.object(docker_base.shutil, "copytree", side_effect=OSError("disk full"))
    mkdtemp = mocker.spy(docker_base.tempfile, "mkdtemp")

    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"

    with pytest.raises(OSError, match="disk full"):
        dbb.build_image("aws")
    assert not pathlib.Path(mkdtemp.spy_return).exists()


def test_dockerfile_stage_args_declared_after_from():
    """ARGs used inside the buildstockbatch stage must be declared after its FROM, or they are empty."""
    root_path = pathlib.Path(docker_base.__file__).parent.parent.parent
    lines = (root_path / "Dockerfile").read_text().splitlines()
    from_idx = next(i for i, line in enumerate(lines) if line.startswith("FROM ") and "as buildstockbatch" in line)
    arg_idx = next(i for i, line in enumerate(lines) if line.startswith("ARG CLOUD_PLATFORM"))
    assert arg_idx > from_idx, "ARG CLOUD_PLATFORM is declared before FROM, so it is empty inside the stage"


def test_dockerfile_resolves_resstockpostproc_with_buildstockbatch():
    """resstockpostproc is installed in the same resolve as buildstockbatch, then checked, so it can't move its pins."""
    root_path = pathlib.Path(docker_base.__file__).parent.parent.parent
    line = next(
        ln
        for ln in (root_path / "Dockerfile").read_text().splitlines()
        if "uv pip install" in ln and "/resstock-postprocessing" in ln
    )
    assert '"/buildstock-batch[${CLOUD_PLATFORM}]"' in line
    # Bundling is requested but broken: fail the build rather than ship an image without resstockpostproc.
    # A build without the resstock context must fail, not silently reuse a cached ResStock layer.
    assert "COPY <<EOF /.no-resstock-context" in (root_path / "Dockerfile").read_text()
    assert "exit 1" in (root_path / "Dockerfile").read_text().split("COPY --from=resstock", 1)[1].split("fi\n", 1)[0]
    assert "uv pip check" in line


@pytest.mark.parametrize("py_image", ["sha256:stale", None])
def test_build_image_refuses_image_on_other_daemon(tmp_path, mocker, py_image):
    """build_image fails when docker-py does not see the image the CLI just built."""
    mocker.patch.object(docker_base.subprocess, "run", return_value=MagicMock(returncode=0, stdout="sha256:new\n"))
    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"
    dbb.docker_client = MagicMock()
    if py_image:
        dbb.docker_client.images.get.return_value.id = py_image
    else:
        dbb.docker_client.images.get.side_effect = docker_base.docker.errors.ImageNotFound("nope")
    with pytest.raises(RuntimeError, match="different daemon"):
        dbb.build_image("aws")
    dbb.docker_client.containers.run.assert_not_called()


def test_build_image_log_handles_non_utf8_on_failure(tmp_path, mocker):
    """build_image handles non-UTF-8 bytes in build_image.log when tailing a failed build."""

    def fake_run(cmd, stdout=None, **kwargs):
        stdout.buffer.write(b"step 1\n\xff\xfe invalid utf8\n")
        stdout.flush()
        return MagicMock(returncode=1)

    mocker.patch.object(docker_base.subprocess, "run", side_effect=fake_run)
    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"
    dbb.docker_client = MagicMock()

    with pytest.raises(RuntimeError, match="docker image build failed"):
        dbb.build_image("aws")


def test_build_image_inspect_error_surfaces_stderr(tmp_path, mocker):
    """build_image wraps docker image inspect CalledProcessError with stderr."""
    mocker.patch.object(
        docker_base.subprocess,
        "run",
        side_effect=[
            MagicMock(returncode=0),
            subprocess.CalledProcessError(1, ["docker", "image", "inspect"], stderr="No such image"),
        ],
    )
    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"
    dbb.docker_client = MagicMock()

    with pytest.raises(RuntimeError, match="Failed to inspect built image.*No such image"):
        dbb.build_image("aws")


def test_build_image_list_gems_container_error_without_stderr(tmp_path, mocker):
    """build_image re-raises ContainerError even when docker-py sets stderr=None."""
    mocker.patch.object(docker_base.subprocess, "run", return_value=MagicMock(returncode=0, stdout="sha256:abc\n"))
    dbb = DockerBatchBase.__new__(DockerBatchBase)
    dbb.cfg = {}
    dbb.buildstock_dir = str(tmp_path)
    dbb.os_version = "3.10.0"
    dbb.docker_client = MagicMock()
    dbb.docker_client.images.get.return_value.id = "sha256:abc"
    dbb.docker_client.containers.run.side_effect = [
        b"3.10.0",
        docker_base.docker.errors.ContainerError(
            container=MagicMock(), exit_status=1, command="gem_list", image="img", stderr=None
        ),
    ]

    with pytest.raises(docker_base.docker.errors.ContainerError):
        dbb.build_image("aws")


@pytest.mark.parametrize(
    "module,cls",
    [
        ("buildstockbatch.aws.aws", "AwsBatch"),
        ("buildstockbatch.gcp.gcp", "GcpBatch"),
        ("buildstockbatch.k8s.k8s", "K8sBatch"),
    ],
)
def test_cloud_backends_use_crop_local_image_tag(module, cls):
    """CROP builds use their own local tag, so they never overwrite the nrel/buildstockbatch image used for ComStock."""
    # importorskip: an `install.sh aws` env lacks the gcp/k8s extras.
    backend = getattr(pytest.importorskip(module), cls)
    fake = SimpleNamespace(job_identifier="job_a")
    # The job is in the local tag, so two CROP runs on one machine don't push each other's image.
    assert backend.docker_image.fget(fake) == "nrel/buildstockbatch-crop:job_a"
    assert backend.docker_image.fget(SimpleNamespace(job_identifier="job_b")) != backend.docker_image.fget(fake)


@pytest.mark.parametrize(
    "module,cls", [("buildstockbatch.aws.aws", "AwsBatch"), ("buildstockbatch.gcp.gcp", "GcpBatch")]
)
def test_cloud_backends_push_crop_prefixed_remote_tag(module, cls):
    """CROP shares the remote repo with ComStock under a crop- tag, so neither replaces the other's image."""
    backend = getattr(pytest.importorskip(module), cls)
    assert backend.image_tag.fget(SimpleNamespace(job_identifier="job_a")) == "crop-job_a"


def test_aws_push_image_and_image_url_use_same_tag(mocker):
    """The tag AwsBatch pushes is the tag its Batch jobs pull."""
    AwsBatch = pytest.importorskip("buildstockbatch.aws.aws").AwsBatch

    batch = AwsBatch.__new__(AwsBatch)
    batch.job_identifier = "job_a"
    batch.ecr = MagicMock()
    batch.ecr.get_authorization_token.return_value = {
        "authorizationData": [{"authorizationToken": "dXNlcjpwYXNz"}]  # base64 "user:pass"
    }
    batch.docker_client = MagicMock()
    batch.docker_client.images.push.return_value = []
    mocker.patch.object(
        AwsBatch,
        "container_repo",
        new_callable=PropertyMock,
        return_value={"repositoryUri": "1.dkr.ecr/nrel/buildstockbatch"},
    )
    batch.push_image()
    batch.docker_client.images.get.assert_called_once_with("nrel/buildstockbatch-crop:job_a")
    pushed_tag = batch.docker_client.images.push.call_args.kwargs["tag"]
    assert (
        batch.image_url == f"1.dkr.ecr/nrel/buildstockbatch:{pushed_tag}" == "1.dkr.ecr/nrel/buildstockbatch:crop-job_a"
    )


def test_gcp_push_clean_and_job_specs_use_crop_tag(mocker):
    """GcpBatch pushes, cleans, and runs Batch and Cloud Run jobs with the same crop-prefixed tag."""
    gcp_mod = pytest.importorskip("buildstockbatch.gcp.gcp")
    GcpBatch = gcp_mod.GcpBatch

    batch = GcpBatch.__new__(GcpBatch)
    batch.job_identifier = "job-b"
    batch.gcp_project = "proj"
    batch.region = "us-central1"
    batch.ar_repo = "repo"
    batch.gcs_bucket = "bucket"
    batch.gcs_prefix = "prefix"
    batch.missing_only = False
    batch.cfg = {"gcp": {}}

    expected_repo_uri = "us-central1-docker.pkg.dev/proj/repo/buildstockbatch"
    expected_tag = "crop-job-b"
    expected_image = f"{expected_repo_uri}:{expected_tag}"

    # push_image: gets local CROP image, tags and pushes remote crop-<job>
    mocker.patch.dict(os.environ, {}, clear=False)
    os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
    batch.docker_client = MagicMock()
    batch.docker_client.images.push.return_value = []
    batch.push_image()
    batch.docker_client.images.get.assert_called_once_with("nrel/buildstockbatch-crop:job-b")
    batch.docker_client.images.get.return_value.tag.assert_called_once_with(expected_repo_uri, tag=expected_tag)
    batch.docker_client.images.push.assert_called_once_with(expected_repo_uri, tag=expected_tag, stream=True)

    # clean: deletes the crop-<job> tag in Artifact Registry
    mocker.patch.object(gcp_mod, "delete_job")
    mocker.patch.object(batch, "clean_postprocessing_job")
    ar_client = MagicMock()
    ar_client.list_versions.return_value = []
    mocker.patch.object(gcp_mod.artifactregistry_v1, "ArtifactRegistryClient", return_value=ar_client)
    batch.clean()
    ar_client.delete_tag.assert_called_once_with(
        name="projects/proj/locations/us-central1/repositories/repo/packages/buildstockbatch/tags/crop-job-b"
    )

    # start_batch_job: Batch runnable pulls repository_uri:crop-<job>
    subnet_client = MagicMock()
    subnet_client.set_private_ip_google_access.return_value.error_code = 0
    mocker.patch.object(gcp_mod.compute_v1, "SubnetworksClient", return_value=subnet_client)
    mocker.patch.object(gcp_mod.time, "sleep")
    batch_client = MagicMock()
    batch_client.create_job.return_value.name = "projects/proj/locations/us-central1/jobs/job-b"
    batch_client.create_job.return_value.uid = "uid-1"
    finished_job = MagicMock()
    finished_job.status.state.name = "DELETION_IN_PROGRESS"
    finished_job.status.task_groups = {}
    batch_client.get_job.return_value = finished_job
    mocker.patch.object(gcp_mod.batch_v1, "BatchServiceClient", return_value=batch_client)
    with pytest.raises(RuntimeError, match="Batch job failed"):
        batch.start_batch_job(SimpleNamespace(n_sims_per_job=1, job_count=1))
    create_req = batch_client.create_job.call_args.args[0]
    assert create_req.job.task_groups[0].task_spec.runnables[0].container.image_uri == expected_image

    # start_combine_results_job_on_cloud: Cloud Run container pulls repository_uri:crop-<job>
    jobs_client = MagicMock()
    jobs_client.run_job.side_effect = RuntimeError("stop after create_job")
    mocker.patch.object(gcp_mod.run_v2, "JobsClient", return_value=jobs_client)
    batch.start_combine_results_job_on_cloud("bucket/prefix/results")
    run_req = jobs_client.create_job.call_args.kwargs["request"]
    assert run_req.job.template.template.containers[0].image == expected_image


def test_cloud_job_identifier_rejects_trailing_newline(mocker):
    """Trailing newlines must not pass $ anchors into Docker image tags."""
    gcp_mod = pytest.importorskip("buildstockbatch.gcp.gcp")
    mocker.patch.object(gcp_mod.DockerBatchBase, "__init__", return_value=None)
    with pytest.raises(AssertionError):
        gcp_mod.GcpBatch("unused.yml", job_identifier="job-a\n")

    k8s_mod = pytest.importorskip("buildstockbatch.k8s.k8s")
    assert not re.match(k8s_mod.JOB_IDENTIFIER_RE, "job-a\n")
