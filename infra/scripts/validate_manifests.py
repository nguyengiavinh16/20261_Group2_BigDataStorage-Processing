"""Static checks for every Kubernetes manifest in the repo (INF-09, run by CI and `make validate`).

    python infra/scripts/validate_manifests.py [--offline]

Rules (ERROR in R1-owned paths, WARN in other roles' k8s/ folders so CI does not block them):
  R01 YAML parses, every document has apiVersion/kind/metadata.name
  R02 namespaced objects live in a cg-* namespace
  R03 label app.kubernetes.io/part-of=cryptoguard
  R04 no Secret objects committed (secrets come from `make secrets`)                 [always ERROR]
  R05 container images have an explicit, non-latest tag
  R06 Deployment/StatefulSet/Job containers set requests.memory and limits.memory
  R07 images in R1 manifests match infra/versions.env (no silent version drift)
  R08 Custom Resources validate against the CRD schema of the PINNED operator version
      (Strimzi Kafka/KafkaNodePool/KafkaTopic, FlinkDeployment, SparkApplication, PodMonitor).
      CRDs are downloaded once into .cache/crds/ ; --offline skips R08 when they are not cached.
"""

import argparse
import io
import sys
import tarfile
import time
import urllib.request
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[2]
CACHE = ROOT / ".cache" / "crds"
R1_PATHS = ("infra/",)
SCAN = [
    "infra/k8s/**/*.yaml",
    "ingest/k8s/**/*.yaml",
    "streaming/k8s/**/*.yaml",
    "batch/k8s/**/*.yaml",
    "serving/k8s/**/*.yaml",
    "ml/k8s/**/*.yaml",
]
CLUSTER_SCOPED = {
    "Namespace",
    "ClusterRole",
    "ClusterRoleBinding",
    "CustomResourceDefinition",
    "StorageClass",
    "PriorityClass",
}
WORKLOADS = {"Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob"}


def load_versions() -> dict[str, str]:
    out = {}
    for line in (ROOT / "infra" / "versions.env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, _, v = line.partition("=")
            out[k] = v
    return out


# ---------------------------------------------------------------- CRD schemas (R08)
def _fetch(url: str, retries: int = 3) -> bytes:
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "cryptoguard-validate"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read()
        except Exception:  # noqa: BLE001 - network flakiness → retry
            if attempt == retries - 1:
                raise
            time.sleep(2 * (attempt + 1))
    raise RuntimeError("unreachable")


def _from_tgz(blob: bytes, suffix: str) -> bytes:
    with tarfile.open(fileobj=io.BytesIO(blob)) as t:
        name = next(n for n in t.getnames() if n.endswith(suffix))
        return t.extractfile(name).read()


def crd_sources(v: dict[str, str]) -> dict[tuple[str, str], tuple[str, callable]]:
    """(apiVersion group/version, kind) -> (cache file, loader returning CRD yaml bytes)."""
    strimzi = f"https://raw.githubusercontent.com/strimzi/strimzi-kafka-operator/{v['STRIMZI_VERSION']}/packaging/install/cluster-operator"
    flink_tgz = f"{v['FLINK_OPERATOR_REPO'].rstrip('/')}/flink-kubernetes-operator-{v['FLINK_OPERATOR_VERSION']}-helm.tgz"
    spark_tgz = (
        f"https://github.com/kubeflow/spark-operator/releases/download/v{v['SPARK_OPERATOR_VERSION']}/"
        f"spark-operator-{v['SPARK_OPERATOR_VERSION']}.tgz"
    )
    kps_tgz = (
        f"https://github.com/prometheus-community/helm-charts/releases/download/"
        f"kube-prometheus-stack-{v['KPS_CHART_VERSION']}/kube-prometheus-stack-{v['KPS_CHART_VERSION']}.tgz"
    )
    return {
        ("kafka.strimzi.io/v1", "Kafka"): (
            f"strimzi-{v['STRIMZI_VERSION']}-kafka.yaml",
            lambda: _fetch(f"{strimzi}/040-Crd-kafka.yaml"),
        ),
        ("kafka.strimzi.io/v1", "KafkaTopic"): (
            f"strimzi-{v['STRIMZI_VERSION']}-kafkatopic.yaml",
            lambda: _fetch(f"{strimzi}/043-Crd-kafkatopic.yaml"),
        ),
        ("kafka.strimzi.io/v1", "KafkaNodePool"): (
            f"strimzi-{v['STRIMZI_VERSION']}-kafkanodepool.yaml",
            lambda: _fetch(f"{strimzi}/045-Crd-kafkanodepool.yaml"),
        ),
        ("flink.apache.org/v1beta1", "FlinkDeployment"): (
            f"flink-{v['FLINK_OPERATOR_VERSION']}-flinkdeployment.yaml",
            lambda: _from_tgz(_fetch(flink_tgz), "crds/flinkdeployments.flink.apache.org-v1.yml"),
        ),
        ("sparkoperator.k8s.io/v1beta2", "SparkApplication"): (
            f"spark-{v['SPARK_OPERATOR_VERSION']}-sparkapplication.yaml",
            lambda: _from_tgz(
                _fetch(spark_tgz), "crds/sparkoperator.k8s.io_sparkapplications.yaml"
            ),
        ),
        ("monitoring.coreos.com/v1", "PodMonitor"): (
            f"kps-{v['KPS_CHART_VERSION']}-podmonitor.yaml",
            lambda: _from_tgz(_fetch(kps_tgz), "crds/crd-podmonitors.yaml"),
        ),
    }


def _openapi_to_jsonschema(node):
    """Translate the Kubernetes OpenAPI dialect into plain JSON Schema."""
    if isinstance(node, list):
        return [_openapi_to_jsonschema(n) for n in node]
    if not isinstance(node, dict):
        return node
    out = {k: _openapi_to_jsonschema(val) for k, val in node.items()}
    if out.pop("x-kubernetes-int-or-string", False):
        out.pop("type", None)
        out.setdefault("anyOf", [{"type": "integer"}, {"type": "string"}])
    if out.pop("nullable", False) and "type" in out:
        out["type"] = (
            [out["type"], "null"] if isinstance(out["type"], str) else [*out["type"], "null"]
        )
    return out


def schema_for(crd_yaml: bytes, api_version: str) -> dict:
    crd = next(
        d for d in yaml.safe_load_all(crd_yaml) if d and d.get("kind") == "CustomResourceDefinition"
    )
    version = api_version.split("/")[1]
    ver = next(x for x in crd["spec"]["versions"] if x["name"] == version)
    return _openapi_to_jsonschema(ver["schema"]["openAPIV3Schema"])


def load_validators(offline: bool) -> tuple[dict, list[str]]:
    validators, notes = {}, []
    CACHE.mkdir(parents=True, exist_ok=True)
    for key, (fname, loader) in crd_sources(load_versions()).items():
        path = CACHE / fname
        try:
            if not path.exists():
                if offline:
                    notes.append(f"skip R08 for {key[1]} (offline, not cached)")
                    continue
                path.write_bytes(loader())
            validators[key] = Draft202012Validator(schema_for(path.read_bytes(), key[0]))
        except StopIteration:
            notes.append(f"R08 {key[1]}: CRD does not serve {key[0]} (API version removed?)")
            validators[key] = None
        except Exception as exc:  # noqa: BLE001
            notes.append(f"skip R08 for {key[1]}: cannot download CRD ({exc.__class__.__name__})")
    return validators, notes


# ---------------------------------------------------------------- rules
def pod_spec(doc: dict) -> dict | None:
    kind, spec = doc.get("kind"), doc.get("spec") or {}
    if kind in {"Deployment", "StatefulSet", "DaemonSet", "Job"}:
        return (spec.get("template") or {}).get("spec")
    if kind == "CronJob":
        return ((spec.get("jobTemplate") or {}).get("spec") or {}).get("template", {}).get("spec")
    return None


def image_ok(image: str) -> bool:
    if "@sha256:" in image:
        return True
    last = image.rsplit("/", 1)[-1]
    return ":" in last and not last.endswith(":latest")


def check_doc(doc: dict, rel: str, versions: dict, validators: dict) -> list[str]:
    errs = []
    kind = doc.get("kind")
    meta = doc.get("metadata") or {}
    name = meta.get("name")
    if not doc.get("apiVersion") or not kind or not name:
        return ["R01 missing apiVersion/kind/metadata.name"]
    where = f"{kind}/{name}"
    if kind not in CLUSTER_SCOPED and not str(meta.get("namespace", "")).startswith("cg-"):
        errs.append(f"R02 {where}: namespace {meta.get('namespace')!r} is not a cg-* namespace")
    if (meta.get("labels") or {}).get("app.kubernetes.io/part-of") != "cryptoguard":
        errs.append(f"R03 {where}: missing label app.kubernetes.io/part-of=cryptoguard")
    if kind == "Secret":
        errs.append(f"R04 {where}: Secret objects must not be committed (use make secrets)")
    spec = pod_spec(doc)
    if spec:
        pinned = {v.rsplit(":", 1)[0]: v for k, v in versions.items() if k.endswith("_IMAGE")}
        for c in (spec.get("containers") or []) + (spec.get("initContainers") or []):
            img = c.get("image", "")
            if not image_ok(img):
                errs.append(f"R05 {where}: image {img!r} needs an explicit non-latest tag")
            res = c.get("resources") or {}
            if kind in WORKLOADS and not (
                (res.get("requests") or {}).get("memory")
                and (res.get("limits") or {}).get("memory")
            ):
                errs.append(
                    f"R06 {where}/{c.get('name')}: set resources.requests.memory and limits.memory"
                )
            repo = img.rsplit(":", 1)[0]
            if rel.startswith(R1_PATHS) and repo in pinned and img != pinned[repo]:
                errs.append(f"R07 {where}: image {img} != versions.env {pinned[repo]}")
    key = (doc.get("apiVersion"), kind)
    if key in validators:
        v = validators[key]
        if v is None:
            errs.append(f"R08 {where}: {key[0]} is not served by the pinned operator CRD")
        else:
            for e in sorted(v.iter_errors(doc), key=lambda e: list(e.path))[:5]:
                path = "/".join(map(str, e.path)) or "<root>"
                errs.append(f"R08 {where}: {path}: {e.message[:160]}")
    elif doc.get("apiVersion", "").startswith(
        ("kafka.strimzi.io/", "flink.apache.org/", "sparkoperator.k8s.io/")
    ):
        errs.append(
            f"R08 {where}: apiVersion {doc.get('apiVersion')} unknown for the pinned operators"
        )
    return errs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--offline", action="store_true")
    args = ap.parse_args()
    versions = load_versions()
    validators, notes = load_validators(args.offline)
    for n in notes:
        print(f"note: {n}")

    errors = warnings = files = 0
    for pattern in SCAN:
        for path in sorted(ROOT.glob(pattern)):
            rel = path.relative_to(ROOT).as_posix()
            files += 1
            strict = rel.startswith(R1_PATHS)
            try:
                docs = [d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d]
            except yaml.YAMLError as exc:
                print(f"ERROR {rel}: R01 YAML: {exc}")
                errors += 1
                continue
            for doc in docs:
                for msg in check_doc(doc, rel, versions, validators):
                    always = msg.startswith("R04")
                    level = "ERROR" if (strict or always) else "WARN "
                    print(f"{level} {rel}: {msg}")
                    errors += level == "ERROR"
                    warnings += level == "WARN "
    print(f"\n{files} files checked: {errors} error(s), {warnings} warning(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
