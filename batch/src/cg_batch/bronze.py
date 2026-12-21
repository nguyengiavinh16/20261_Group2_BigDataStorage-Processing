"""data.binance.vision daily files → Bronze (BAT-03, BAT-05). Planning is pure; I/O takes injectable clients.

Bronze layout (batch/airflow/dags/README.md): bronze/binance_vision/spot/<dataset>/<SYMBOL>/<YYYY-MM-DD>.zip
(dataset = trades | klines_1m), with object metadata `sha256` (from .CHECKSUM, verified on the downloaded
bytes) and `source-url`. Pairs quoted in a non-USD asset (all pump pairs are SYM/BTC) also get the 1-minute
klines of <QUOTE>USDT for the same days: silver.minute_price converts their notional to USD (brief §4.1).
- incremental: the same sha256 already in Bronze → skipped, nothing downloaded;
- immutable: a different sha256 already in Bronze → "conflict", never overwritten (team rule, R4 §7);
- bounded: local `data_budget` (max_symbols, max_days_history per symbol) unless a run explicitly sets
  allow_over_budget (e.g. pump day + 7 baseline days = 8 days, docs/source-notes.md §6 risk 2).
"""

import csv
import hashlib
import ssl
import tempfile
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path

from cg_batch.sources.binance_files import (
    checksum_url,
    daily_klines_url,
    daily_trades_url,
    parse_checksum,
)
from cg_batch.sources.pump_dataset import announce_day, replay_days
from cryptoguard_common.paths import contracts_dir
from cryptoguard_common.reference import USD_QUOTES, symbol_map
from cryptoguard_common.replay_fx import rate_days, rate_symbol

USER_AGENT = "cryptoguard-batch"
CHUNK = 1 << 20


class BudgetExceededError(ValueError):
    pass


class ChecksumMismatchError(RuntimeError):
    pass


DATASETS = {
    "trades": daily_trades_url,
    "klines_1m": lambda native, day: daily_klines_url(native, day, "1m"),
}


@dataclass(frozen=True)
class BronzeItem:
    native_symbol: str
    day: str  # YYYY-MM-DD
    url: str
    key: str
    dataset: str = "trades"

    def as_dict(self) -> dict:
        return asdict(self)


def bronze_key(cfg: dict, native_symbol: str, day: str, dataset: str = "trades") -> str:
    if dataset not in DATASETS:
        raise ValueError(f"unknown dataset {dataset!r}")
    prefix = cfg["storage"]["bronze_prefix"]
    return f"{prefix}/binance_vision/spot/{dataset}/{native_symbol}/{day}.zip"


def make_item(cfg: dict, native_symbol: str, day: str, dataset: str = "trades") -> BronzeItem:
    url = DATASETS[dataset](native_symbol, day)
    return BronzeItem(
        native_symbol, day, url, bronze_key(cfg, native_symbol, day, dataset), dataset
    )


def quote_price_symbol(quote: str) -> str | None:
    """Native symbol whose 1m klines give the USD price of `quote` (BTC → BTCUSDT); None for USD quotes."""
    return None if quote in USD_QUOTES else to_native(f"{quote}-USDT")


def to_native(canonical: str) -> str:
    """BTC-USDT → BTCUSDT via symbol_map.csv (binance). Unknown symbols are an error, not a guess."""
    for (exchange, native), info in symbol_map().items():
        if exchange == "binance" and info.symbol == canonical:
            return native
    raise ValueError(f"{canonical} has no binance row in contracts/reference/symbol_map.csv")


def load_pump_candidates(path: Path | None = None) -> dict[str, dict]:
    path = path or contracts_dir() / "reference" / "pump_events_candidates.csv"
    with open(path, newline="", encoding="utf-8") as f:
        return {row["pump_id"]: row for row in csv.DictReader(f)}


def budget_violations(pairs: set[tuple[str, str]], budget: dict) -> list[str]:
    symbols = {s for s, _ in pairs}
    out = []
    if len(symbols) > budget["max_symbols"]:
        out.append(f"{len(symbols)} symbols > data_budget.max_symbols={budget['max_symbols']}")
    for s in sorted(symbols):
        days = sum(1 for sym, _ in pairs if sym == s)
        if days > budget["max_days_history"]:
            out.append(
                f"{s}: {days} days > data_budget.max_days_history={budget['max_days_history']}"
            )
    return out


def plan(
    cfg: dict,
    *,
    ds: str,
    symbols: list[str] | None = None,
    dates: list[str] | None = None,
    pump_ids: list[str] | None = None,
    pump_candidates: dict[str, dict] | None = None,
    allow_over_budget: bool = False,
    replay_btc_usd: bool = False,
) -> list[BronzeItem]:
    """Items to transfer. Default: the configured watchlist for the run date `ds`.

    symbols: canonical (BTC-USDT); dates: YYYY-MM-DD; pump_ids: rows of pump_events_candidates.csv →
    pump day + detector.baseline_days before it (+ next day when announced late).
    """
    pairs: set[tuple[str, str]] = set()
    quotes: dict[str, str] = {}  # native symbol → quote asset
    if pump_ids:
        rows = pump_candidates if pump_candidates is not None else load_pump_candidates()
        baseline = cfg["detector"]["baseline_days"]
        for pid in pump_ids:
            if pid not in rows:
                raise ValueError(f"unknown pump_id {pid!r} (see pump_events_candidates.csv)")
            row = rows[pid]
            quotes[row["native_symbol"]] = row["symbol"].split("-")[1]
            for d in replay_days(int(row["announce_ts_us"]), baseline, with_late_next_day=True):
                pairs.add((row["native_symbol"], d.isoformat()))
    if symbols or not pump_ids:
        canonical = symbols or cfg["symbols"]["watchlist"]
        natives = [to_native(s) for s in canonical]
        quotes.update({n: c.split("-")[1] for n, c in zip(natives, canonical, strict=True)})
        for day in dates or [ds]:
            date.fromisoformat(day)  # validate
            pairs.update((n, day) for n in natives)

    problems = budget_violations(pairs, cfg["data_budget"])
    if problems and not allow_over_budget:
        raise BudgetExceededError("; ".join(problems) + " (set allow_over_budget to run anyway)")
    # USD price of non-USD quotes, same days (tiny files; not counted in the budget)
    prices = {
        (price_sym, day)
        for sym, day in pairs
        if (price_sym := quote_price_symbol(quotes[sym])) is not None
    }
    if replay_btc_usd:
        # The 00:00 UTC window needs the closing price from 23:59 on D-1.
        btc_days = [day for sym, day in pairs if quotes[sym] == "BTC"]
        if not btc_days:
            raise ValueError("replay_btc_usd requires a BTC-quoted symbol")
        native_rate = rate_symbol(cfg)
        prices.update((native_rate, day) for day in rate_days(btc_days))
        problems = budget_violations(pairs | prices, cfg["data_budget"])
        if problems:
            raise BudgetExceededError("; ".join(problems))
    return [make_item(cfg, sym, day) for sym, day in sorted(pairs)] + [
        make_item(cfg, sym, day, "klines_1m") for sym, day in sorted(prices)
    ]


def _ssl_context() -> ssl.SSLContext:
    """Verified TLS with the certifi CA bundle when installed: the images' system store (Debian) lacks newer
    roots such as Sectigo Public Server Authentication Root R46 used by sanctionslistservice.ofac.treas.gov."""
    try:
        import certifi
    except ImportError:
        return ssl.create_default_context()
    return ssl.create_default_context(cafile=certifi.where())


def https_open(req, timeout: float = 60.0):
    """Default opener: urllib.request.urlopen with full certificate verification (never disabled)."""
    return urllib.request.urlopen(req, timeout=timeout, context=_ssl_context())


def _open(url: str, opener, timeout: float = 60.0):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    return opener(req, timeout=timeout)


def fetch_checksum(url: str, opener=https_open) -> str | None:
    """sha256 from `<file>.CHECKSUM`, None if binance.vision has no file for that day (404)."""
    try:
        with _open(checksum_url(url), opener) as resp:
            return parse_checksum(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def bronze_sha256(s3, bucket: str, key: str) -> str | None:
    """sha256 metadata of an existing Bronze object, None if the object does not exist."""
    from botocore.exceptions import ClientError

    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    return head.get("Metadata", {}).get("sha256", "")


def transfer(
    item: BronzeItem, s3, bucket: str, *, opener=https_open, tmp_dir: str | None = None
) -> dict:
    """Download one day file into Bronze if needed. Returns {status, ..., key} for summarize()."""
    base = {
        "key": item.key,
        "native_symbol": item.native_symbol,
        "day": item.day,
        "dataset": item.dataset,
    }
    expected = fetch_checksum(item.url, opener)
    if expected is None:
        return base | {"status": "missing", "bytes": 0}
    existing = bronze_sha256(s3, bucket, item.key)
    if existing == expected:
        return base | {"status": "skipped", "bytes": 0, "sha256": expected}
    if existing is not None:
        return base | {
            "status": "conflict",
            "bytes": 0,
            "sha256": expected,
            "bronze_sha256": existing,
        }

    path, digest, size = _download(item.url, opener, tmp_dir)
    try:
        if digest != expected:
            raise ChecksumMismatchError(f"{item.url}: sha256 {digest} != {expected}")
        _upload(s3, bucket, item.key, path, digest, item.url)
    finally:
        Path(path).unlink(missing_ok=True)
    return base | {"status": "uploaded", "bytes": size, "sha256": expected}


def transfer_url(
    url: str,
    key: str,
    s3,
    bucket: str,
    *,
    opener=https_open,
    tmp_dir: str | None = None,
) -> dict:
    """Snapshot a source that publishes no checksum (OFAC, darklist, pump CSV) into a dated Bronze key.

    One snapshot per key: an existing key is skipped, never overwritten (Bronze is immutable).
    """
    base = {"key": key, "url": url}
    existing = bronze_sha256(s3, bucket, key)
    if existing is not None:
        return base | {"status": "skipped", "bytes": 0, "sha256": existing}
    path, digest, size = _download(url, opener, tmp_dir)
    try:
        _upload(s3, bucket, key, path, digest, url)
    finally:
        Path(path).unlink(missing_ok=True)
    return base | {"status": "uploaded", "bytes": size, "sha256": digest}


def _download(url: str, opener, tmp_dir: str | None) -> tuple[str, str, int]:
    digest, size = hashlib.sha256(), 0
    with (
        tempfile.NamedTemporaryFile(dir=tmp_dir, suffix=".part", delete=False) as tmp,
        _open(url, opener) as resp,
    ):
        while chunk := resp.read(CHUNK):
            digest.update(chunk)
            tmp.write(chunk)
            size += len(chunk)
    return tmp.name, digest.hexdigest(), size


def _upload(s3, bucket: str, key: str, path: str, sha256: str, url: str) -> None:
    content_type = "application/zip" if key.endswith(".zip") else "application/octet-stream"
    s3.upload_file(
        path,
        bucket,
        key,
        ExtraArgs={"Metadata": {"sha256": sha256, "source-url": url}, "ContentType": content_type},
    )


def not_published_yet(result: dict, ds: str) -> bool:
    """A file of the run's own day (or later) is missing: binance.vision publishes a day some hours after it ends,
    so the scheduled run at 00:00 UTC is usually too early and should retry. Older missing files are final
    (e.g. a symbol not listed that day)."""
    return result["status"] == "missing" and result["day"] >= ds


def summarize(results: list[dict]) -> dict:
    counts = {s: 0 for s in ("uploaded", "skipped", "missing", "conflict")}
    for r in results:
        counts[r["status"]] += 1
    return counts | {
        "items": len(results),
        "bytes_uploaded": sum(r.get("bytes", 0) for r in results),
        "missing_keys": [r["key"] for r in results if r["status"] == "missing"],
        "conflict_keys": [r["key"] for r in results if r["status"] == "conflict"],
    }


def silver_args(results: list[dict]) -> list[str]:
    """Arguments of jobs/bronze_to_silver_trades for the trade files of this run now in Bronze.

    Days × symbols of the uploaded or already present trade files (price klines of those days are always
    loaded by the job); [] when nothing is in Bronze, e.g. every file was missing upstream.
    """
    present = [
        r
        for r in results
        if r.get("dataset", "trades") == "trades" and r["status"] in ("uploaded", "skipped")
    ]
    days = sorted({r["day"] for r in present})
    symbols = sorted({r["native_symbol"] for r in present})
    return [a for d in days for a in ("--date", d)] + [a for s in symbols for a in ("--symbol", s)]


def export_as_of(
    ds: str,
    *,
    pump_ids: list[str] | None = None,
    dates: list[str] | None = None,
    pump_candidates=None,
) -> str | None:
    """Baseline date the run exports to Redis (BAT-05), or None.

    Scheduled run of day ds → tomorrow's live baseline (built from ds and the days before). One pump event →
    its announce day, so a replay of that event sees the baseline the detector would have had. Explicit
    dates or several events → no export (one Redis key per symbol/exchange/hour cannot hold several).
    """
    if pump_ids:
        if len(pump_ids) != 1:
            return None
        rows = pump_candidates if pump_candidates is not None else load_pump_candidates()
        return announce_day(int(rows[pump_ids[0]]["announce_ts_us"])).isoformat()
    if dates:
        return None
    return (date.fromisoformat(ds) + timedelta(days=1)).isoformat()
