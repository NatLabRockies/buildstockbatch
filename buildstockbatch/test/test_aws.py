import logging
import os
from unittest.mock import MagicMock, PropertyMock
import boto3
from botocore.stub import Stubber
import pytest
import yaml

from buildstockbatch.aws import aws as aws_mod
from buildstockbatch.aws.aws import AwsBatch
from buildstockbatch.utils import DOCKER_LOG_CONFIG

here = os.path.dirname(os.path.abspath(__file__))
logging.basicConfig(level="DEBUG")  # Use DEBUG, INFO, or WARNING
logger = logging.getLogger(__name__)


def test_custom_gem_install(basic_residential_project_file):
    project_filename, results_dir = basic_residential_project_file(
        update_args={
            "os_version": "3.7.0",
            "baseline": {
                "custom_gems": True,
                "n_buildings_represented": 80000000,
            },
            "aws": {
                "job_identifier": "testaws",
                "s3": {"bucket": "resbldg-datasets", "prefix": "testing/external_demo_project"},
                "region": "us-west-2",
                "use_spot": True,
                "batch_array_size": 100,
                "notifications_email": "user@example.com",
            },
        }
    )

    with open(project_filename, "r") as f:
        cfg = yaml.safe_load(f)

    buildstock_directory = cfg["buildstock_directory"]

    batch = AwsBatch(project_filename)
    batch.build_image("aws")

    gem_list_log_log_path = os.path.join(
        buildstock_directory,
        "resources",
        ".cloud_docker_image",
        "openstudio_gem_list_output.log",
    )
    assert os.path.exists(gem_list_log_log_path)
    with open(gem_list_log_log_path, "r") as gem_list:
        contents = gem_list.read()
        custom_gem = "/var/oscli/gems/ruby/2.7.0/gems/openstudio-standards-0.2.0"
        assert custom_gem in contents


def test_no_custom_gem_install(basic_residential_project_file):
    project_filename, results_dir = basic_residential_project_file(
        update_args={
            "os_version": "3.7.0",
            "aws": {
                "job_identifier": "testaws",
                "s3": {"bucket": "resbldg-datasets", "prefix": "testing/external_demo_project"},
                "region": "us-west-2",
                "use_spot": True,
                "batch_array_size": 100,
                "notifications_email": "user@example.com",
            },
        }
    )

    # Add aws to the project file
    with open(project_filename, "r") as f:
        cfg = yaml.safe_load(f)

    buildstock_directory = cfg["buildstock_directory"]

    batch = AwsBatch(project_filename)
    batch.build_image("aws")

    gem_list_log_log_path = os.path.join(
        buildstock_directory,
        "resources",
        ".cloud_docker_image",
        "openstudio_gem_list_output.log",
    )
    assert os.path.exists(gem_list_log_log_path)
    with open(gem_list_log_log_path, "r") as gem_list:
        contents = gem_list.read()
        custom_gem = "/var/oscli/gems/ruby/2.7.0/gems/openstudio-standards-0.2.0"
        assert custom_gem not in contents


def test_process_results_uses_docker_log_config(tmp_path, mocker):
    """AwsBatch.process_results passes DOCKER_LOG_CONFIG so container.logs works on any log driver."""
    buildstock_dir = tmp_path / "buildstock"
    project_dir = buildstock_dir / "project"
    project_dir.mkdir(parents=True)

    creds = MagicMock(access_key="ak", secret_key="sk", token="tok")
    session = MagicMock()
    session.get_credentials.return_value.get_frozen_credentials.return_value = creds
    mocker.patch.object(aws_mod.boto3, "Session", return_value=session)
    mocker.patch.object(AwsBatch, "image_url", new_callable=PropertyMock, return_value="123.dkr.ecr/repo:job")

    batch = AwsBatch.__new__(AwsBatch)
    batch.cfg = {"buildstock_directory": str(buildstock_dir), "project_directory": "project"}
    batch.buildstock_dir = str(buildstock_dir)
    batch.project_dir = str(project_dir)
    batch.docker_client = MagicMock()
    container = batch.docker_client.containers.run.return_value
    container.logs.return_value = [b"done\n"]

    batch.process_results(skip_combine=True)

    batch.docker_client.containers.run.assert_called_once()
    assert batch.docker_client.containers.run.call_args.kwargs["log_config"] == DOCKER_LOG_CONFIG
    container.logs.assert_called_once_with(stream=True)


@pytest.mark.parametrize("case", ["exists", "missing", "created_concurrently"])
def test_container_repo_is_nrel_buildstockbatch(case):
    """The ECR repo is looked up by name (so accounts with >100 repos work) and created only if missing."""
    ecr = boto3.client("ecr", region_name="us-west-2", aws_access_key_id="x", aws_secret_access_key="x")
    by_name = {"repositoryNames": ["nrel/buildstockbatch"]}
    repo = {"repositoryName": "nrel/buildstockbatch", "repositoryUri": "123.dkr.ecr/nrel/buildstockbatch"}
    with Stubber(ecr) as stub:
        if case == "exists":
            stub.add_response("describe_repositories", {"repositories": [repo]}, by_name)
        else:
            stub.add_client_error("describe_repositories", "RepositoryNotFoundException", expected_params=by_name)
            create = {"repositoryName": "nrel/buildstockbatch"}
            if case == "missing":
                stub.add_response("create_repository", {"repository": repo}, create)
            else:
                stub.add_client_error("create_repository", "RepositoryAlreadyExistsException", expected_params=create)
                stub.add_response("describe_repositories", {"repositories": [repo]}, by_name)
        batch = AwsBatch.__new__(AwsBatch)
        batch.ecr = ecr
        assert batch.container_repo == repo
        stub.assert_no_pending_responses()
