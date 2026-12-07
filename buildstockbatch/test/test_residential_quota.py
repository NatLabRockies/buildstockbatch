import os
from unittest.mock import MagicMock

from buildstockbatch.sampler import residential_quota
from buildstockbatch.sampler.residential_quota import ResidentialQuotaSampler
from buildstockbatch.utils import ContainerRuntime, DOCKER_LOG_CONFIG


def test_run_sampling_docker_uses_docker_log_config(tmp_path, mocker):
    """_run_sampling_docker passes DOCKER_LOG_CONFIG so container output can be read on any log driver."""
    buildstock_dir = tmp_path / "buildstock"
    project_dir = buildstock_dir / "project"
    (buildstock_dir / "resources").mkdir(parents=True)
    (project_dir / "housing_characteristics").mkdir(parents=True)

    generated_csv = buildstock_dir / "resources" / "buildstock.csv"
    generated_csv.write_text("Building\n1\n")

    parent = MagicMock()
    parent.CONTAINER_RUNTIME = ContainerRuntime.DOCKER
    parent.project_filename = str(tmp_path / "project.yml")
    parent.buildstock_dir = str(buildstock_dir)
    parent.project_dir = str(project_dir)
    parent.docker_image = "nrel/openstudio:3.10.0"
    parent.cfg = {"project_directory": "project"}

    docker_client = MagicMock()
    docker_client.containers.run.return_value = b"sampling ok\n"
    mocker.patch.object(residential_quota.docker.DockerClient, "from_env", return_value=docker_client)

    sampler = ResidentialQuotaSampler(parent, n_datapoints=5)
    out_csv = sampler._run_sampling_docker()

    docker_client.containers.run.assert_called_once()
    assert docker_client.containers.run.call_args.kwargs["log_config"] == DOCKER_LOG_CONFIG
    assert out_csv == os.path.join(str(project_dir), "housing_characteristics", "buildstock.csv")
    assert os.path.exists(out_csv)
