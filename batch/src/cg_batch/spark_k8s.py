"""Submit cg-batch Spark jobs as SparkApplications from Airflow and wait for them (BAT-04/05/06).

Rendering is pure (unit-tested, same shape as batch/k8s/apply-ddl.sparkapplication.yaml); submission uses the
kubernetes client shipped with the Airflow cncf.kubernetes provider and needs the Role in
batch/k8s/airflow-spark-submit.rbac.yaml. Credentials reach the pods only through the cg-batch-env secret.
"""

import hashlib
import re
import time
from collections.abc import Mapping

GROUP, VERSION, PLURAL = "sparkoperator.k8s.io", "v1beta2", "sparkapplications"
SECRET = "cg-batch-env"
SECRET_KEYS = frozenset(
    {"CG_STORAGE__ACCESS_KEY", "CG_STORAGE__SECRET_KEY", "CG_POSTGRES__PASSWORD"}
)
# Allow-list: config/base.yaml sections the batch jobs read. Not `spark` (the cg-batch image sets its own
# CG_SPARK__*, jars baked in) and nothing outside CG_<SECTION>__<KEY> (CG_ROOT is a path of the Airflow image).
JOB_SECTIONS = frozenset(
    {
        "STORAGE",
        "POSTGRES",
        "ICEBERG",
        "KAFKA",
        "MONGO",
        "REDIS",
        "GRAPH",
        "LABELS",
        "MAINTENANCE",
        "QUALITY_GATE",
        "STREAM_LAKEHOUSE",
        "DATA_BUDGET",
        "ETHEREUM",
        "SYMBOLS",
        "MLLIB",  # ml_retrain_daily (cg_ml.jobs.train_mllib)
    }
)
# Executor memory outside the JVM heap for jobs that process a full day of trades in Python workers. The operator
# default (0.4 x heap) got a 2g executor OOM-killed on a day with binance.vision files + a full live archive.
PYTHON_OVERHEAD = "2g"
TERMINAL = {"COMPLETED", "FAILED", "SUBMISSION_FAILED", "UNKNOWN"}


def app_name(job: str, run_key: str) -> str:
    """DNS-safe unique name, ≤ 40 chars so the driver pod name (<name>-driver) stays short."""
    slug = re.sub(r"[^a-z0-9-]", "-", job.lower().replace("_", "-")).strip("-")[:24]
    return f"cg-{slug}-{hashlib.sha1(run_key.encode()).hexdigest()[:10]}"


def job_env(environ: Mapping[str, str]) -> dict[str, str]:
    """CG_PROFILE and CG_<SECTION>__<KEY> for a section in JOB_SECTIONS; secrets come from SECRET instead.

    An allow-list, because the Airflow pod also carries variables that are not job settings, e.g. the
    CG_APPLY_DDL_UI_SVC_PORT that Kubernetes injects for every Service named cg-*.
    """

    def allowed(k: str) -> bool:
        section, sep, _ = k.removeprefix("CG_").partition("__")
        return k == "CG_PROFILE" or (k.startswith("CG_") and sep and section in JOB_SECTIONS)

    return {k: v for k, v in sorted(environ.items()) if allowed(k) and k not in SECRET_KEYS}


def resources(cfg: Mapping) -> dict:
    """spark_application sizing from config `spark.*` (local.yaml: driver 1g, executor 2g, 1 executor)."""
    sp = cfg.get("spark") or {}
    out = {
        "driver_memory": sp.get("driver_memory"),
        "executor_memory": sp.get("executor_memory"),
        "executor_instances": sp.get("executor_instances"),
    }
    return {k: (int(v) if k == "executor_instances" else str(v)) for k, v in out.items() if v}


def spark_application(
    *,
    name: str,
    job: str,
    args: list[str],
    env: Mapping[str, str],
    image: str = "cg-batch:dev",
    namespace: str = "cg-batch",
    driver_memory: str = "1g",
    executor_memory: str = "1g",
    executor_instances: int = 1,
    executor_memory_overhead: str | None = None,
) -> dict:
    env_list = [{"name": k, "value": str(v)} for k, v in env.items()]
    env_from = [{"secretRef": {"name": SECRET}}]
    return {
        "apiVersion": f"{GROUP}/{VERSION}",
        "kind": "SparkApplication",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {"app.kubernetes.io/part-of": "cryptoguard", "cg/job": job.replace("_", "-")},
        },
        "spec": {
            "type": "Python",
            "pythonVersion": "3",
            "mode": "cluster",
            "image": image,
            "imagePullPolicy": "IfNotPresent",
            "mainApplicationFile": f"local:///app/batch/src/cg_batch/jobs/{job}.py",
            "arguments": list(args),
            "sparkVersion": "3.5.3",
            "restartPolicy": {"type": "Never"},
            "driver": {
                "cores": 1,
                # the driver mostly waits: a full CPU each left no room for executors when two jobs overlap
                "coreRequest": "250m",
                "memory": driver_memory,
                "serviceAccount": "spark-operator-spark",
                "env": env_list,
                "envFrom": env_from,
            },
            "executor": {
                "instances": executor_instances,
                "cores": 1,
                "memory": executor_memory,
                "env": env_list,
                "envFrom": env_from,
            }
            | ({"memoryOverhead": executor_memory_overhead} if executor_memory_overhead else {}),
        },
    }


def submit_and_wait(
    manifest: dict, *, timeout_s: int = 3600, poll_s: int = 10, log=print, api=None, core=None
) -> str:
    """Create (replacing a finished app of the same name), poll until terminal; raise unless COMPLETED.

    `api`/`core` default to in-cluster kubernetes clients (Airflow pod); tests pass fakes. API errors are
    recognised by their HTTP `status` attribute (kubernetes ApiException) so the module imports without it.
    """
    if api is None:
        from kubernetes import client, config

        config.load_incluster_config()
        api, core = client.CustomObjectsApi(), client.CoreV1Api()
    ns, name = manifest["metadata"]["namespace"], manifest["metadata"]["name"]
    try:
        api.delete_namespaced_custom_object(GROUP, VERSION, ns, PLURAL, name)
    except Exception as exc:
        if getattr(exc, "status", None) != 404:
            raise
    else:  # a retry of the same run: wait until the old app is gone, or create() returns 409
        for _ in range(30):
            try:
                api.get_namespaced_custom_object(GROUP, VERSION, ns, PLURAL, name)
            except Exception as exc:
                if getattr(exc, "status", None) != 404:
                    raise
                break
            time.sleep(poll_s)
    api.create_namespaced_custom_object(GROUP, VERSION, ns, PLURAL, manifest)
    log(f"submitted SparkApplication {ns}/{name}: {manifest['spec']['arguments']}")

    deadline, state = time.monotonic() + timeout_s, ""
    while time.monotonic() < deadline:
        obj = api.get_namespaced_custom_object(GROUP, VERSION, ns, PLURAL, name)
        state = obj.get("status", {}).get("applicationState", {}).get("state", "")
        if state in TERMINAL:
            break
        time.sleep(poll_s)
    driver_log = ""
    if core is not None:
        try:
            driver_log = core.read_namespaced_pod_log(f"{name}-driver", ns, tail_lines=60)
        except Exception as exc:
            if getattr(exc, "status", None) is None:
                raise
            driver_log = "(driver log unavailable)"
    log(driver_log)
    if state != "COMPLETED":
        raise RuntimeError(f"SparkApplication {ns}/{name} ended in state {state or 'TIMEOUT'}")
    return state
