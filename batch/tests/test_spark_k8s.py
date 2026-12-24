import re

import pytest
import yaml

from cg_batch import spark_k8s
from cryptoguard_common.paths import repo_root


class ApiError(Exception):
    def __init__(self, status: int):
        super().__init__(status)
        self.status = status


class FakeApi:
    """CustomObjectsApi + CoreV1Api subset used by submit_and_wait."""

    def __init__(self, states: list[str], existing: bool = False):
        self.states, self.existing, self.calls, self.created = list(states), existing, [], None

    def delete_namespaced_custom_object(self, group, version, ns, plural, name):
        self.calls.append("delete")
        if not self.existing:
            raise ApiError(404)
        self.existing = False

    def get_namespaced_custom_object(self, group, version, ns, plural, name):
        self.calls.append("get")
        if self.created is None:
            raise ApiError(404)
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {"status": {"applicationState": {"state": state}}}

    def create_namespaced_custom_object(self, group, version, ns, plural, body):
        self.calls.append("create")
        self.created = body

    def read_namespaced_pod_log(self, name, ns, tail_lines):
        if name != "cg-x-driver":
            raise ApiError(404)
        return '{"msg": "silver trades merged"}'


def manifest(name="cg-x"):
    return spark_k8s.spark_application(
        name=name, job="bronze_to_silver_trades", args=["--date", "2020-11-03"], env={}
    )


def test_app_name_is_dns_safe_short_and_stable():
    name = spark_k8s.app_name("bronze_to_silver_trades", "scheduled__2026-11-22T00:00:00+00:00")
    assert re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", name) and len(name) <= 40
    assert name == spark_k8s.app_name(
        "bronze_to_silver_trades", "scheduled__2026-11-22T00:00:00+00:00"
    )
    assert name != spark_k8s.app_name("bronze_to_silver_trades", "manual__2026-11-23")


def test_job_env_forwards_settings_but_not_secrets_or_image_paths():
    env = {
        "CG_PROFILE": "local",
        "CG_STORAGE__ENDPOINT": "http://cg-minio.cg-storage:9000",
        "CG_STORAGE__SECRET_KEY": "s3cr3t",
        "CG_POSTGRES__PASSWORD": "pw",
        "CG_ROOT": "/opt/cg",
        "CG_SPARK__JARS_PACKAGES": "true",
        "AIRFLOW_HOME": "/opt/airflow",
        "CG_APPLY_DDL_UI_SVC_PORT": "tcp://10.96.68.31:4040",  # injected by Kubernetes
        "CG_REDIS_SERVICE_HOST": "10.96.72.103",
        "CG_DETECTOR__WINDOW": "60",  # a section no batch job reads
        "CG_QUALITY_GATE__MAX_REJECT_RATIO": "0.02",
        "CG_MLLIB__WINDOW_DAYS": "7",
    }
    assert spark_k8s.job_env(env) == {
        "CG_MLLIB__WINDOW_DAYS": "7",
        "CG_PROFILE": "local",
        "CG_QUALITY_GATE__MAX_REJECT_RATIO": "0.02",
        "CG_STORAGE__ENDPOINT": "http://cg-minio.cg-storage:9000",
    }


def test_spark_application_matches_the_verified_manifest():
    path = repo_root() / "batch" / "k8s" / "apply-ddl.sparkapplication.yaml"
    verified = yaml.safe_load(path.read_text("utf-8"))["spec"]
    spec = manifest()["spec"]
    for key in ("type", "mode", "image", "sparkVersion", "restartPolicy"):
        assert spec[key] == verified[key]
    assert spec["driver"]["serviceAccount"] == verified["driver"]["serviceAccount"]
    assert spec["driver"]["envFrom"] == verified["driver"]["envFrom"]  # credentials from the secret
    main = spec["mainApplicationFile"].removeprefix("local:///app/")
    assert (repo_root() / main).is_file()


def test_submit_and_wait_completed():
    api, logs = FakeApi(["RUNNING", "COMPLETED"]), []
    state = spark_k8s.submit_and_wait(manifest(), poll_s=0, log=logs.append, api=api, core=api)
    assert state == "COMPLETED" and api.calls[:2] == ["delete", "create"]
    assert "silver trades merged" in logs[-1]


def test_submit_and_wait_replaces_previous_app_and_fails_on_error():
    api = FakeApi(["FAILED"], existing=True)
    with pytest.raises(RuntimeError, match="FAILED"):
        spark_k8s.submit_and_wait(manifest("cg-y"), poll_s=0, log=lambda _: None, api=api, core=api)
    assert api.calls[:3] == ["delete", "get", "create"]  # waited until the old app was gone

    class Forbidden(FakeApi):
        def delete_namespaced_custom_object(self, *args):
            raise ApiError(403)  # missing RBAC must not be mistaken for "nothing to delete"

    with pytest.raises(ApiError):
        spark_k8s.submit_and_wait(manifest(), poll_s=0, api=Forbidden(["COMPLETED"]))


def test_resources_come_from_config():
    cfg = {"spark": {"driver_memory": "1g", "executor_memory": "2g", "executor_instances": 1}}
    assert spark_k8s.resources(cfg) == {
        "driver_memory": "1g",
        "executor_memory": "2g",
        "executor_instances": 1,
    }
    assert spark_k8s.resources({}) == {}
    app = spark_k8s.spark_application(
        name="cg-x", job="labels", args=[], env={}, **spark_k8s.resources(cfg)
    )
    assert app["spec"]["executor"]["memory"] == "2g" and app["spec"]["driver"]["memory"] == "1g"


def test_executor_memory_overhead_is_opt_in():
    assert "memoryOverhead" not in manifest()["spec"]["executor"]
    app = spark_k8s.spark_application(
        name="cg-x", job="data_quality", args=[], env={}, executor_memory_overhead="2g"
    )
    assert app["spec"]["executor"]["memoryOverhead"] == "2g"


def test_driver_reserves_less_than_a_cpu_so_that_executors_fit():
    spec = manifest()["spec"]
    assert spec["driver"]["coreRequest"] == "250m" and "coreRequest" not in spec["executor"]
