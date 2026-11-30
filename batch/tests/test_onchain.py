import pytest

from cg_batch import onchain
from cg_batch.jobs import onchain_transfers as job
from cg_batch.spark_session import spark_conf
from cryptoguard_common.contracts import is_valid, validate
from cryptoguard_common.reference import token_registry
from cryptoguard_common.timeutil import floor_to_window

TOKENS = onchain.tracked_tokens(token_registry())
USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
SPAM = "0x" + "5" * 40
A = "0x" + "a" * 40
B = "0x" + "b" * 40
TS = 1_763_596_800_000_000 + 125_000_000  # 2025-11-20T00:02:05Z
MINUTE = floor_to_window(TS, 60)


def pad(addr):  # AWS stores from/to as 32-byte words
    return "0x" + "0" * 24 + addr[2:]


def row(token=USDT, value=2_500_000.0, **kw):
    return {
        "token_address": token,
        "from_address": pad(A),
        "to_address": pad(B),
        "value": value,
        "transaction_hash": "0x" + "C" * 64,
        "log_index": 7,
        "block_number": 23_000_000,
        "block_ts_us": TS,
    } | kw


def rec(r, prices=None):
    return onchain.transfer_record(r, tokens=TOKENS, prices=prices or {}, ingest_ts_us=TS + 1)


def test_usd_pegged_token_with_decimals_and_padded_addresses():
    out = rec(row())
    assert out["reject_reason"] is None
    assert (out["from_address"], out["to_address"]) == (A, B)
    assert out["event_id"] == "eth:0x" + "c" * 64 + ":7"
    assert out["amount_raw"] == "2500000" and out["amount"] == 2.5 and out["amount_usd"] == 2.5
    assert out["token_symbol"] == "USDT" and out["status"] == "confirmed"
    validate(onchain.contract_record(out), "onchain_transfer.v1")


def test_weth_uses_eth_minute_price_as_of_with_lookback():
    one_eth = row(token=WETH, value=1.5e18)
    assert rec(one_eth, {("ETH", MINUTE): 3000.0})["amount_usd"] == pytest.approx(4500.0)
    # price of 3 minutes before still counts, 6 minutes before does not
    assert rec(one_eth, {("ETH", MINUTE - 180_000_000): 2000.0})["amount_usd"] == pytest.approx(
        3000.0
    )
    late = rec(one_eth, {("ETH", MINUTE - 360_000_000): 2000.0})
    assert late["amount_usd"] is None and late["amount"] == 1.5
    validate(onchain.contract_record(late), "onchain_transfer.v1")


def test_big_double_value_keeps_its_integer_string():
    out = rec(row(token=WETH, value=1.2345678901234567e24))
    assert out["amount_raw"].isdigit() and len(out["amount_raw"]) == 25
    assert is_valid(onchain.contract_record(out), "onchain_transfer.v1")


@pytest.mark.parametrize(
    ("kw", "reason"),
    [
        ({"token": SPAM, "value": 1e202}, "UNTRACKED_TOKEN"),
        ({"from_address": "0x" + "f" * 64}, "BAD_ADDRESS"),  # high bytes not zero: not an address
        ({"transaction_hash": "0x12"}, "BAD_TX"),
        ({"log_index": None}, "BAD_TX"),
        ({"value": float("nan")}, "BAD_VALUE"),
        ({"value": -1.0}, "BAD_VALUE"),
    ],
)
def test_rejects(kw, reason):
    token = kw.pop("token", USDT)
    out = rec(row(token=token, **kw))
    assert out["reject_reason"] == reason and out["event_id"] is None
    assert set(out) == set(onchain.OUT_FIELDS)


def test_registry_and_paths():
    assert {t.token_symbol for t in TOKENS.values()} == {"USDT", "USDC", "WETH", "ETH"}
    cfg = {"storage": {"bronze_prefix": "bronze"}}
    assert (
        onchain.bronze_prefix(cfg, "2026-11-20")
        == "bronze/aws_eth/token_transfers/date=2026-11-20/"
    )


def test_job_budget_and_price_days():
    cfg = {"data_budget": {"max_eth_days": 1}}
    job.check_budget(["2026-11-20"], cfg)
    with pytest.raises(ValueError):
        job.check_budget(["2026-11-20", "2026-11-21"], cfg)
    job.check_budget(["2026-11-20", "2026-11-21"], cfg, allow_over_budget=True)
    assert job.price_days(["2026-11-20"]) == ["2026-11-19", "2026-11-20"]


def test_spark_conf_reads_aws_public_bucket_anonymously():
    cfg = {
        "storage": {"bucket": "cg-lake", "warehouse_prefix": "w", "endpoint": "http://minio:9000"},
        "postgres": {"host": "pg", "port": 5432, "user": "u"},
        "iceberg": {"catalog_name": "cg", "jdbc_db": "iceberg"},
    }
    conf = spark_conf(cfg)
    key = "spark.hadoop.fs.s3a.bucket.aws-public-blockchain"
    assert conf[f"{key}.aws.credentials.provider"].endswith("AnonymousAWSCredentialsProvider")
    assert conf[f"{key}.endpoint"] == "s3.us-east-2.amazonaws.com"
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://minio:9000"  # MinIO stays the default
