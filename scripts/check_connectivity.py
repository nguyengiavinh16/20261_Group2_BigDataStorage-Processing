"""Check TCP connectivity to Kafka, MinIO, Postgres, Redis, MongoDB, and MLflow."""

from __future__ import annotations

import socket
from urllib.parse import urlparse

from cryptoguard_common.config import load_config
from cryptoguard_common.log import get_logger

log = get_logger("scripts.check_connectivity")


def _tcp_check(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def check_all() -> dict[str, bool]:
    cfg = load_config()
    k_host, k_port = (cfg["kafka"]["bootstrap_servers"].split(",", 1)[0].split(":") + ["9092"])[:2]
    s3_p = urlparse(cfg["storage"]["endpoint"])
    ml_p = urlparse(cfg["mlflow"]["tracking_uri"])
    rd_p = urlparse(cfg["redis"]["url"])
    mg_p = urlparse(cfg["mongo"]["uri"])
    pg = cfg["postgres"]
    return {
        "kafka": _tcp_check(k_host, int(k_port)),
        "minio": _tcp_check(s3_p.hostname or "localhost", s3_p.port or 9000),
        "postgres": _tcp_check(pg["host"], int(pg["port"])),
        "redis": _tcp_check(rd_p.hostname or "localhost", rd_p.port or 6379),
        "mongo": _tcp_check(mg_p.hostname or "localhost", mg_p.port or 27017),
        "mlflow": _tcp_check(ml_p.hostname or "localhost", ml_p.port or 5000),
    }


def main() -> int:
    res = check_all()
    for name, ok in res.items():
        log.info("%-10s : %s", name, "OK" if ok else "UNREACHABLE")
    return 0 if all(res.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
