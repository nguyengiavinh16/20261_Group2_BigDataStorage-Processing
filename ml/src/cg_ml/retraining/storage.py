"""One snapshot adapter for local inputs and configured S3-compatible MinIO storage."""

import json
from pathlib import Path
from urllib.parse import urlsplit

from cg_ml.retraining.snapshot import FILES, encoded, verify_snapshot


class SnapshotStorage:
    def __init__(self, cfg: dict, client=None):
        self.cfg, self._client = cfg, client

    @property
    def client(self):
        if self._client is None:
            import boto3
            from botocore.config import Config

            options = self.cfg["storage"]
            self._client = boto3.client(
                "s3",
                endpoint_url=options["endpoint"],
                region_name=options.get("region"),
                aws_access_key_id=options.get("access_key"),
                aws_secret_access_key=options.get("secret_key"),
                config=Config(
                    s3={
                        "addressing_style": "path" if options.get("path_style", True) else "virtual"
                    }
                ),
            )
        return self._client

    @property
    def prefix(self):
        return self.cfg["retraining"]["snapshot_prefix"].strip("/")

    def _object(self, uri, prefix=None):
        parsed = urlsplit(uri)
        key = parsed.path.lstrip("/")
        if (
            parsed.netloc != self.cfg["storage"]["bucket"]
            or not key.startswith((prefix or self.prefix).strip("/") + "/")
            or ".." in key.split("/")
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("snapshot URI must use the configured MinIO bucket and prefix")
        return parsed.netloc, key

    def read_source(self, uri: str) -> bytes:
        limit = self.cfg["retraining"]["max_file_bytes"]
        if urlsplit(uri).scheme == "s3":
            bucket, key = self._object(uri, self.cfg["retraining"]["export_prefix"])
            return self._read(bucket, key, limit)
        if urlsplit(uri).scheme:
            raise ValueError("Gold exports must be local paths or configured MinIO objects")
        path = Path(uri)
        if path.stat().st_size > limit:
            raise ValueError("Gold export exceeds max_file_bytes")
        return path.read_bytes()

    def _read(self, bucket, key, limit):
        response = self.client.get_object(Bucket=bucket, Key=key)
        body = response["Body"]
        try:
            result = body.read(limit + 1)
        finally:
            body.close()
        if len(result) > limit:
            raise ValueError("snapshot object exceeds its configured byte limit")
        return result

    def load(self, uri: str):
        limit = self.cfg["retraining"]["max_file_bytes"]
        if urlsplit(uri).scheme == "s3":
            bucket, key = self._object(uri)
            if not key.endswith("/manifest.json"):
                raise ValueError("snapshot URI must point to manifest.json")
            manifest = json.loads(self._read(bucket, key, limit))
            payloads = {
                name: self._read(bucket, key.rsplit("/", 1)[0] + "/" + name, limit)
                for name in FILES
            }
        else:
            if urlsplit(uri).scheme:
                raise ValueError("only local paths or configured s3:// snapshot URIs are accepted")
            path = Path(uri)
            if path.stat().st_size > limit:
                raise ValueError("manifest exceeds max_file_bytes")
            manifest = json.loads(path.read_bytes())
            payloads = {}
            for name in FILES:
                file = path.parent / name
                if file.stat().st_size > limit:
                    raise ValueError("snapshot file exceeds max_file_bytes")
                payloads[name] = file.read_bytes()
        frame, events, coverage = verify_snapshot(manifest, payloads, self.cfg)
        return manifest, frame, events, coverage

    def publish(self, manifest: dict, payloads: dict[str, bytes]) -> str:
        verify_snapshot(manifest, payloads, self.cfg)
        bucket = self.cfg["storage"]["bucket"]
        key = f"{self.prefix}/{manifest['snapshot_id']}"
        for name, body in payloads.items():
            self.client.put_object(Bucket=bucket, Key=f"{key}/{name}", Body=body)
        self.client.put_object(Bucket=bucket, Key=f"{key}/manifest.json", Body=encoded(manifest))
        uri = f"s3://{bucket}/{key}/manifest.json"
        self.client.put_object(
            Bucket=bucket,
            Key=f"{self.prefix}/latest.json",
            Body=encoded({"snapshot_id": manifest["snapshot_id"], "uri": uri}),
        )
        return uri

    def latest(self) -> str:
        uri = json.loads(
            self._read(
                self.cfg["storage"]["bucket"],
                f"{self.prefix}/latest.json",
                self.cfg["retraining"]["max_file_bytes"],
            )
        )["uri"]
        self._object(uri)
        return uri
