import json
import os
import shutil

import pytest

from cg_batch.graph import risk
from cg_batch.graph.taint import hops_from_seeds, propagate_taint
from cg_batch.jobs import wallet_graph as job
from cg_batch.labels import day_ts_us, make_label
from cryptoguard_common.contracts import validate

GCFG = {
    "window_days": 1,
    "decay": 0.5,
    "max_hops": 3,
    "seed_labels": ["sanctioned", "scam", "phishing", "illicit", "mixer"],
    "exchange_risk_cap": 0.3,
    "pagerank_iterations": 10,
    "redis_min_risk": 0.1,
    "mongo_min_risk": 0.01,
}
AS_OF = "2026-11-20"
T0 = day_ts_us(AS_OF)


def addr(c: str) -> str:
    return "0x" + c * 40


S, D, A, B, C, X, E, F, G, H = (addr(c) for c in "5dabc9ef17")
EXCHANGES = {X: "binance"}


def transfer(src, dst, usd, token="USDT", ts=T0 + 1, status="confirmed"):
    return {
        "from_address": src,
        "to_address": dst,
        "token_symbol": token,
        "amount_usd": usd,
        "block_ts_us": ts,
        "status": status,
    }


TRANSFERS = [
    transfer(S, A, 100.0),
    transfer(S, A, 50.0, token="USDC", ts=T0 + 9),
    transfer(B, A, 50.0),
    transfer(A, C, 120.0),
    transfer(C, X, 100.0),
    transfer(X, E, 1000.0),  # exchange outflow: must not carry taint
    transfer(D, E, 10.0),
    transfer(E, F, 5.0),
    transfer(F, F, 1.0),  # self loop ignored by taint/PageRank
    transfer(G, H, None, token="WETH"),  # unpriced WETH: an edge, no USD
    transfer(A, B, 1.0, status="pending"),  # not confirmed: dropped
]


def labels():
    def wallet(a, label, source, conf, start=T0 - 10, end=None):
        lbl = make_label(
            source=source,
            entity_type="wallet",
            entity_id=a,
            label=label,
            confidence=conf,
            valid_from_ts_us=start,
        )
        return lbl | {"valid_to_ts_us": end}

    return [
        wallet(S, "sanctioned", "ofac", 1.0),
        wallet(D, "scam", "darklist", 0.6),
        wallet(B, "sanctioned", "ofac", 1.0, end=T0 - 1),  # delisted before as_of
        wallet(H, "sanctioned", "ofac", 1.0, start=T0 + 2 * 86_400_000_000),  # listed after as_of
        wallet(C, "exchange", "manual", 0.8),  # direct label, not a bad one
    ]


def reference():
    edges = risk.aggregate_edges(TRANSFERS)
    return edges, risk.wallet_risk_records(
        edges, labels(), as_of=AS_OF, graph_cfg=GCFG, exchanges=EXCHANGES, computed_at_ts_us=7
    )


def test_edges_group_by_token_and_drop_unconfirmed():
    edges = risk.aggregate_edges(TRANSFERS)
    by = {(e["src"], e["dst"], e["token_symbol"]): e for e in edges}
    assert (A, B, "USDT") not in by
    assert by[(S, A, "USDC")]["first_ts_us"] == T0 + 9
    assert by[(G, H, "WETH")]["total_usd"] == 0.0
    assert dict(((s, d), u) for s, d, u in risk.usd_edges(edges))[(S, A)] == 150.0


def test_seeds_respect_validity_and_confidence():
    lab = risk.wallet_labels(
        labels(), ts_us=risk.as_of_ts_us(AS_OF), seed_labels=GCFG["seed_labels"]
    )
    assert {a for a, v in lab.items() if v["label_score"] > 0} == {S, D}
    assert lab[D] == {"label_score": 0.6, "sources": ["darklist"], "seed_source": "darklist"}
    assert lab[C]["label_score"] == 0.0 and lab[C]["sources"] == ["manual"]
    assert B not in lab and H not in lab


def test_reference_risk_rows():
    _, rows = reference()
    by = {r["address"]: r for r in rows}
    assert by[S]["risk_score"] == 1.0 and by[S]["hops_to_nearest_bad"] == 0
    assert by[D]["risk_score"] == 0.6  # seed keeps its label confidence, not taint 1.0
    # A: 150 of its 200 USD inflow from S → 0.5 × 0.75
    assert by[A]["taint_score"] == pytest.approx(0.375)
    assert by[A]["nearest_bad_address"] == S and by[A]["nearest_bad_source"] == "ofac"
    assert by[X]["is_exchange_wallet"] and by[X]["risk_score"] <= 0.3
    # E is only reached from D: the exchange X does not pass S's taint on
    assert by[E]["nearest_bad_address"] == D and by[E]["hops_to_nearest_bad"] == 1
    assert by[E]["taint_score"] == pytest.approx(0.5 * 10 / 1010)  # D has taint 1.0, X sends 1000
    assert by[C]["label_sources"] == ["manual"]
    assert by[G]["risk_score"] == 0.0 and by[G]["hops_to_nearest_bad"] is None
    assert sum(r["pagerank"] for r in rows if r["pagerank"] is not None) == pytest.approx(1.0)
    for r in rows:
        validate(risk.contract_record(r), "wallet_risk.v1")


def test_nearest_seeds_matches_taint_hops():
    edges = risk.usd_edges(risk.aggregate_edges(TRANSFERS))
    seeds = {S, D}
    near = risk.nearest_seeds(edges, seeds, max_hops=3, exchange_wallets=frozenset(EXCHANGES))
    hops = hops_from_seeds(edges, seeds, max_hops=3, exchange_wallets=frozenset(EXCHANGES))
    assert {k: v[0] for k, v in near.items()} == hops
    # the haircut taint of the reference is unchanged by the risk wrapper
    t = propagate_taint(edges, seeds, exchange_wallets=frozenset(EXCHANGES))
    assert {r["address"]: r["taint_score"] for r in reference()[1] if r["taint_score"]} == t


def test_pagerank_small_cycle_is_uniform():
    pr = risk.pagerank([(A, B, 1), (B, C, 1), (C, A, 1)], iterations=20)
    assert all(v == pytest.approx(1 / 3) for v in pr.values())


def test_exports():
    _, rows = reference()
    risky = [r for r in rows if r["risk_score"] >= GCFG["redis_min_risk"]]

    class FakeRedis:
        def __init__(self):
            self.data, self.ttl = {}, {}

        def pipeline(self, transaction):
            return self

        def set(self, key, value, ex=None):
            self.data[key] = value
            if ex is not None:
                self.ttl[key] = ex

        def execute(self):
            pass

    fake = FakeRedis()
    assert job.export_redis(fake, risky, EXCHANGES) == {
        "wallet_risk": len(risky),
        "exchange_wallet": 1,
    }
    value = json.loads(fake.data[f"wallet_risk:{S}"])
    validate(value, "wallet_risk.v1")
    assert fake.ttl[f"wallet_risk:{S}"] == 3 * 24 * 3600
    assert fake.data[f"exchange_wallet:{X}"] == "binance" and f"exchange_wallet:{X}" not in fake.ttl

    class FakeCollection:
        def __init__(self):
            self.ops = []

        def bulk_write(self, ops, ordered):
            self.ops += ops

    pytest.importorskip("pymongo")
    coll = FakeCollection()
    assert job.export_mongo(coll, risky) == len(risky)
    assert coll.ops[0]._filter == {"_id": risky[0]["address"]}


def test_labelled_rows_and_window():
    rows = job.labelled_rows(labels(), as_of=AS_OF, seed_labels=GCFG["seed_labels"])
    assert [r["address"] for r in rows] == sorted([S, D, C])
    assert risk.window_days(AS_OF, 2) == ["2026-11-19", "2026-11-20"]
    assert risk.exchange_wallets() == risk.exchange_wallets()  # loads the reference CSV


def _java() -> bool:
    return bool(os.environ.get("JAVA_HOME") or shutil.which("java"))


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    if not _java():
        pytest.skip("no Java for a local Spark session")
    import sys

    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("cg-test-graph")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


TRANSFER_SCHEMA = (
    "from_address string, to_address string, token_symbol string, amount_usd double, "
    "block_ts_us bigint, status string"
)


def test_spark_graph_matches_reference(spark):
    from cg_batch.graph import spark_graph

    ref_edges, ref_rows = reference()
    transfers = spark.createDataFrame(TRANSFERS, TRANSFER_SCHEMA)
    edges = spark_graph.wallet_edges(transfers)
    got_edges = sorted((r.asDict() for r in edges.collect()), key=lambda e: tuple(e.values())[:3])
    assert got_edges == ref_edges

    labelled = spark.createDataFrame(
        job.labelled_rows(labels(), as_of=AS_OF, seed_labels=GCFG["seed_labels"]),
        job.LABELLED_SCHEMA,
    )
    ex = spark.createDataFrame(sorted(EXCHANGES.items()), "address string, exchange string")
    out = spark_graph.wallet_risk(
        edges, labelled, ex, as_of=AS_OF, graph_cfg=GCFG, computed_at_ts_us=7
    )
    got = {r["address"]: r.asDict() for r in out.collect()}
    assert sorted(got) == [r["address"] for r in ref_rows]
    for ref in ref_rows:
        row = got[ref["address"]]
        row["as_of_date"] = row["as_of_date"].isoformat()
        for k, v in ref.items():
            if isinstance(v, float):
                assert row[k] == pytest.approx(v, abs=1e-12), (ref["address"], k)
            else:
                assert row[k] == v, (ref["address"], k)
