import copy
import json

import pytest
from pydantic import ValidationError

from kuberay_client.models import RayJob
from kuberay_client.utils.kuberay_cluster_builder import ClusterBuilder
from kuberay_client.utils.kuberay_job_builder import RayJobBuilder


def test_existing_cluster_manifest():
    job = (
        RayJobBuilder("test-job", namespace="jobs")
        .with_entrypoint("python train.py")
        .with_cluster_selector("my-cluster")
        .with_labels({"team": "ml"})
        .with_runtime_env("working_dir: https://example.com/code.zip")
        .with_resources(num_cpus=2, num_gpus=1)
        .with_deadline(600)
        .build()
    )

    assert job == {
        "apiVersion": "ray.io/v1",
        "kind": "RayJob",
        "metadata": {
            "name": "test-job",
            "namespace": "jobs",
            "labels": {"team": "ml"},
        },
        "spec": {
            "entrypoint": "python train.py",
            "submissionMode": "K8sJobMode",
            "clusterSelector": {"ray.io/cluster": "my-cluster"},
            "runtimeEnvYAML": "working_dir: https://example.com/code.zip",
            "entrypointNumCpus": 2,
            "entrypointNumGpus": 1,
            "activeDeadlineSeconds": 600,
        },
    }


@pytest.mark.parametrize("worker_replicas", [1, 8])
def test_worker_max_defaults_to_requested_replicas(worker_replicas):
    job = (
        RayJobBuilder("training-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec(worker_replicas=worker_replicas)
        .with_shutdown_after_finish()
        .with_ttl_seconds(0)
        .build()
    )

    assert job["spec"]["shutdownAfterJobFinishes"] is True
    assert job["spec"]["ttlSecondsAfterFinished"] == 0
    cluster_spec = job["spec"]["rayClusterSpec"]
    worker = cluster_spec["workerGroupSpecs"][0]
    assert worker["replicas"] == worker_replicas
    assert worker["minReplicas"] == 0
    assert worker["maxReplicas"] == worker_replicas
    assert worker["template"]["spec"]["containers"][0]["image"] == (
        cluster_spec["headGroupSpec"]["template"]["spec"]["containers"][0]["image"]
    )


def test_explicit_worker_bounds_and_image():
    job = (
        RayJobBuilder("training-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec(
            worker_replicas=8,
            worker_min_replicas=2,
            worker_max_replicas=12,
            worker_image="example.com/custom-worker:latest",
        )
        .build()
    )

    worker = job["spec"]["rayClusterSpec"]["workerGroupSpecs"][0]
    assert (worker["minReplicas"], worker["replicas"], worker["maxReplicas"]) == (2, 8, 12)
    assert worker["template"]["spec"]["containers"][0]["image"] == (
        "example.com/custom-worker:latest"
    )


@pytest.mark.parametrize(
    "bounds",
    [
        {"worker_replicas": 8, "worker_max_replicas": 4},
        {"worker_replicas": 2, "worker_min_replicas": 3},
        {"worker_min_replicas": -1},
        {"worker_replicas": -1},
        {"worker_max_replicas": -1},
        {"worker_replicas": 0, "worker_min_replicas": 1},
    ],
)
def test_invalid_worker_bounds(bounds):
    with pytest.raises(ValueError, match="Worker replicas must satisfy"):
        RayJobBuilder("training-job").with_cluster_spec(**bounds)


def test_head_only_cluster():
    job = (
        RayJobBuilder("head-only-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec(worker_replicas=0)
        .build()
    )

    assert "workerGroupSpecs" not in job["spec"]["rayClusterSpec"]


def test_missing_entrypoint():
    with pytest.raises(ValueError, match="entrypoint is required"):
        RayJobBuilder("test-job").with_cluster_selector("my-cluster").build()


def test_missing_cluster():
    with pytest.raises(ValueError, match="Either cluster_selector or cluster_spec is required"):
        RayJobBuilder("test-job").with_entrypoint("python train.py").build()


def test_builder_validates_against_generated_model():
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_selector("my-cluster")
        .with_resources(num_cpus="invalid")
    )

    with pytest.raises(ValidationError, match="entrypointNumCpus"):
        builder.build()


def test_serialization():
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec()
    )

    assert json.loads(builder.to_json()) == builder.to_dict() == builder.build()


@pytest.mark.parametrize("quantity", [1, "1", "500m", "1Gi"])
def test_generated_model_accepts_resource_quantities(quantity):
    job = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec()
        .build()
    )
    container = job["spec"]["rayClusterSpec"]["headGroupSpec"]["template"]["spec"]["containers"][0]
    container["resources"] = {"limits": {"cpu": quantity}, "requests": {"cpu": quantity}}

    model = RayJob.model_validate(job)

    assert model.model_dump(mode="json", exclude_unset=True) == job


def test_generated_model_rejects_invalid_resource_quantity():
    job = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec()
        .build()
    )
    container = job["spec"]["rayClusterSpec"]["headGroupSpec"]["template"]["spec"]["containers"][0]
    container["resources"] = {"limits": {"memory": "invalid"}}

    with pytest.raises(ValidationError):
        RayJob.model_validate(job)


@pytest.mark.parametrize("cluster_mode", ["existing", "embedded"])
def test_builds_are_independent(cluster_mode):
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_labels({"team": "ml"})
    )
    if cluster_mode == "existing":
        builder.with_cluster_selector("my-cluster")
    else:
        builder.with_cluster_spec()

    first = builder.build()
    second = builder.build()
    expected = copy.deepcopy(second)

    first["metadata"]["labels"]["team"] = "changed"
    if cluster_mode == "existing":
        first["spec"]["clusterSelector"]["ray.io/cluster"] = "other-cluster"
    else:
        container = first["spec"]["rayClusterSpec"]["headGroupSpec"]["template"]["spec"]["containers"][0]
        container["image"] = "other-image"

    assert second == expected
    assert builder.build() == expected

    builder.with_labels({"team": "new-team"})
    assert second == expected


@pytest.mark.parametrize(
    "options,field",
    [
        ({"num_cpus": "2"}, "entrypointNumCpus"),
        ({"num_gpus": True}, "entrypointNumGpus"),
    ],
)
def test_builder_rejects_coercible_resource_types(options, field):
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_selector("my-cluster")
        .with_resources(**options)
    )

    with pytest.raises(ValidationError, match=field):
        builder.build()


def test_builder_rejects_coercible_ttl():
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_selector("my-cluster")
        .with_shutdown_after_finish()
        .with_ttl_seconds("300")
    )

    with pytest.raises(ValidationError, match="ttlSecondsAfterFinished"):
        builder.build()


@pytest.mark.parametrize("shutdown", [True, False])
@pytest.mark.parametrize("ttl", [None, 0, 300])
def test_ttl_requires_shutdown(shutdown, ttl):
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_cluster_spec()
        .with_ttl_seconds(ttl)
        .with_shutdown_after_finish(shutdown)
    )

    if ttl and not shutdown:
        with pytest.raises(ValueError, match="requires shutdownAfterJobFinishes=true"):
            builder.build()
    else:
        job = builder.build()
        assert job["spec"].get("ttlSecondsAfterFinished") == ttl


def test_caller_provided_cluster_spec():
    cluster = (
        ClusterBuilder()
        .build_meta("my-cluster")
        .build_head(cpu_requests="1", memory_requests="2Gi", cpu_limits="2", memory_limits="4Gi")
        .build_worker("workers", cpu_requests="2", memory_requests="4Gi", cpu_limits="4", memory_limits="8Gi")
        .get_cluster()
    )
    spec = cluster["spec"]
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_ray_cluster_spec(spec)
    )
    job = builder.build()

    assert job["spec"]["rayClusterSpec"] == spec
    head = job["spec"]["rayClusterSpec"]["headGroupSpec"]["template"]["spec"]["containers"][0]
    assert head["resources"] == {
        "requests": {"cpu": "1", "memory": "2Gi"},
        "limits": {"cpu": "2", "memory": "4Gi"},
    }
    worker = job["spec"]["rayClusterSpec"]["workerGroupSpecs"][0]["template"]["spec"]["containers"][0]
    assert worker["resources"] == {
        "requests": {"cpu": "2", "memory": "4Gi"},
        "limits": {"cpu": "4", "memory": "8Gi"},
    }

    expected = copy.deepcopy(job)
    spec["headGroupSpec"]["template"]["spec"]["containers"][0]["image"] = "other-image"
    assert builder.build() == job == expected


def test_caller_provided_cluster_spec_is_validated_strictly():
    spec = (
        ClusterBuilder()
        .build_meta("my-cluster")
        .build_head()
        .build_worker("workers")
        .get_cluster()["spec"]
    )
    spec["workerGroupSpecs"][0]["replicas"] = "2"
    builder = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_ray_cluster_spec(spec)
    )

    with pytest.raises(ValidationError, match="replicas"):
        builder.build()


def test_caller_provided_cluster_spec_preserves_omitted_defaults_and_json_enums():
    spec = {
        "authOptions": {"mode": "token"},
        "headGroupSpec": {
            "template": {"spec": {"containers": [{"name": "head"}]}},
        },
        "workerGroupSpecs": [{
            "groupName": "workers",
            "template": {"spec": {"containers": [{"name": "worker"}]}},
        }],
    }

    job = (
        RayJobBuilder("test-job")
        .with_entrypoint("python train.py")
        .with_ray_cluster_spec(spec)
        .build()
    )

    assert job["spec"]["rayClusterSpec"] == spec
    worker = job["spec"]["rayClusterSpec"]["workerGroupSpecs"][0]
    assert "minReplicas" not in worker
    assert "maxReplicas" not in worker
