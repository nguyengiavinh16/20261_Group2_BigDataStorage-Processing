"""Thin optional Airflow adapter; importing this module does not import ML libraries."""

from datetime import timedelta

from cg_ml.retraining.orchestration import pod_template
from cg_ml.retraining.settings import configuration


def pod_operator(task_id, module, arguments, *, outlets=None):
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
    from kubernetes.client import models as k8s

    cfg = configuration()
    options = cfg["retraining"]
    template = pod_template(cfg, arguments)
    container = template["spec"]["containers"][0]
    pod = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(labels=template["metadata"]["labels"]),
        spec=k8s.V1PodSpec(
            restart_policy="Never",
            active_deadline_seconds=options["job_deadline_seconds"],
            security_context=k8s.V1PodSecurityContext(
                run_as_non_root=True, run_as_user=10001, fs_group=10001
            ),
            containers=[
                k8s.V1Container(
                    name="base",
                    security_context=k8s.V1SecurityContext(
                        allow_privilege_escalation=False,
                        capabilities=k8s.V1Capabilities(drop=["ALL"]),
                    ),
                )
            ],
        ),
    )
    return KubernetesPodOperator(
        task_id=task_id,
        namespace=options["namespace"],
        name="cg-ml",
        image=options["image"],
        cmds=["python", "-m", module],
        arguments=arguments,
        image_pull_policy="IfNotPresent",
        in_cluster=True,
        get_logs=True,
        do_xcom_push=False,
        full_pod_spec=pod,
        reattach_on_restart=True,
        env_from=[
            k8s.V1EnvFromSource(
                config_map_ref=k8s.V1ConfigMapEnvSource(name=options["config_map"])
            ),
            k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=options["storage_secret"])),
        ],
        container_resources=k8s.V1ResourceRequirements(**container["resources"]),
        execution_timeout=timedelta(
            seconds=options["job_deadline_seconds"] + options["retry_delay_seconds"]
        ),
        outlets=outlets or [],
    )


def snapshot_operator(task_id, *, features_uri, events_uri, coverage_uri, source_revision):
    """R4 calls this after committing bounded, reviewed Gold exports. Success emits readiness."""
    from airflow.datasets import Dataset

    return pod_operator(
        task_id,
        "cg_ml.retraining.snapshot",
        [
            "--features",
            features_uri,
            "--events",
            events_uri,
            "--coverage",
            coverage_uri,
            "--source-revision",
            source_revision,
            "--publish",
            "--out-dir",
            "/tmp/cg-snapshots",
        ],
        outlets=[Dataset(configuration()["retraining"]["dataset_uri"])],
    )
