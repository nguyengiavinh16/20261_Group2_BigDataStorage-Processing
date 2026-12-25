"""R4's model on R4's data -> compact export for the terminal page (data.json.gz).

Inputs (/g): the MinIO snapshot tmp/ml/pump-history/<day>/ (features.parquet, ground_truth.csv) and the
registered cg-pump-model-gold artifacts (model.json, decision.json, comparison.json). Every metric comes from
R4's own cg_batch.pump_compare.Benchmark (same rows, labels, test period, 60-min cooldown), so the page shows
the numbers ml_retrain_daily logged. Run in Docker with the repo mounted read-only at /repo, the inputs at /g and the output folder at /out:

    docker run --rm -v $PWD:/repo:ro -v <inputs>:/g:ro -v $PWD/serving/terminal/src:/out <python 3.11 + pandas, xgboost>
        python /repo/serving/terminal/pipeline/gold_export.py
"""

import csv
import datetime as dt
import gzip
import json
import sys
from collections import Counter
from pathlib import Path

sys.path[:0] = ["/repo/batch/src", "/repo/ml/src", "/repo/libs/common/src"]
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import xgboost as xgb  # noqa: E402

from cg_batch import pump_compare as pc  # noqa: E402
from cg_batch.pump_model import cooldown_mask  # noqa: E402
from cg_ml.evaluation.events import select_events  # noqa: E402
from cg_ml.training.dataset import prepare, usd_symbols  # noqa: E402

G, OUT = "/g", "/out"
MIN, DAY = 60_000_000, 86_400_000_000
R = lambda x, n=2: None if x is None or not np.isfinite(x) else round(float(x), n)  # noqa: E731
dayof = lambda us: dt.datetime.fromtimestamp(us / 1e6, dt.timezone.utc).date().isoformat()  # noqa: E731

# ---------- R4's benchmark and model ----------
gold = pd.read_parquet(f"{G}/features.parquet")
coins = usd_symbols(prepare(gold, "binance"))
events = select_events(
    list(
        csv.DictReader(Path(f"{G}/ground_truth.csv").read_text(encoding="utf-8-sig").splitlines())
    ),
    coins,
).events
B = pc.Benchmark.build(gold, events)
dec, cmp = (
    json.loads(Path(f"{G}/decision.json").read_text()),
    json.loads(Path(f"{G}/comparison.json").read_text()),
)
FEATS, THR, COOL = dec["features"], float(dec["threshold"]), int(dec["cooldown_minutes"])
bst = xgb.Booster(model_file=f"{G}/model.json")
bst.set_param({"nthread": 6})
rows = prepare(gold, "binance")  # the rows B.x and B.y belong to, same order
assert (rows["window_start_ts_us"].to_numpy() == B.rows["window_start_ts_us"].to_numpy()).all()
X = B.x[FEATS]
score = bst.predict(xgb.DMatrix(X))
test = B.splits()[-1][1]
TS = rows["window_start_ts_us"].to_numpy()
z, p, k, n = (
    rows[c].to_numpy(float)
    for c in ("volume_z", "price_change_pct", "taker_buy_ratio", "trade_count")
)
rule = np.nan_to_num(z) >= 5
rule &= np.nan_to_num(p) >= 15
rule &= np.nan_to_num(k) >= 0.75
rule &= np.nan_to_num(n) >= 20
res_m = B.evaluate(test, score[test], THR)
res_r = B.evaluate(test, rule[test].astype(float), 0.5)
assert res_m == {k: v for k, v in cmp["results"][dec["config"]]["test"].items() if k != "pr_auc"}, (
    res_m
)

# alert minutes as the detector raises them: above the threshold, then the pair stays silent for COOL minutes
order = np.argsort(TS, kind="stable")


def alerts(flag):
    idx = order[flag[order]]
    keep = cooldown_mask(rows.iloc[idx], COOL)
    out = np.zeros(len(rows), bool)
    out[idx[keep]] = True
    return out


MA, RA = alerts(score >= THR), alerts(rule)


def delay(alert):
    """median minutes from announcement to the end of the first matching alert minute, test events"""
    d = []
    for i, e in enumerate(B.events):
        if e.start_ts_us < B.test_start:
            continue
        hit = np.flatnonzero(alert & (B.match == i))
        if len(hit):
            d.append((TS[hit].min() - e.start_ts_us) / MIN + 1)
    return R(float(np.median(d)), 1) if d else None


res_m["delay"], res_r["delay"] = delay(MA), delay(RA)
test_days = sorted({t // DAY for t in TS[test]})
coin_days = len(set(zip(rows["symbol"][test], TS[test] // DAY, strict=True)))
print("model", res_m, "\nrule", res_r, flush=True)

# ---------- per symbol, time-ordered frames ----------
by_sym = {
    s: g.sort_values("window_start_ts_us")
    for s, g in rows.assign(_i=np.arange(len(rows))).groupby("symbol")
}


def frame(sym, a, b):
    g = by_sym[sym]
    t = g["window_start_ts_us"].to_numpy()
    return g.iloc[np.searchsorted(t, a) : np.searchsorted(t, b, "right")]


def bars(g, usdq, context=False):
    q = 1e2 if usdq else 1e8
    ii = g["_i"].to_numpy()
    i = lambda s: np.rint(s.to_numpy(float) * q).astype("int64")  # noqa: E731
    o, h, lo, c = i(g.open), i(g.high), i(g.low), i(g.close)
    pc_ = np.r_[0, c[:-1]]

    def nul(s, m):
        return [None if not np.isfinite(v) else int(round(v * m)) for v in np.asarray(s, float)]

    t = g["window_start_ts_us"].to_numpy()
    d = np.diff(t) // MIN
    base = g["baseline_volume_usd"].to_numpy(float)
    out = dict(
        t0=int(t[0] // MIN),
        dt=[int(v) for v in d] if (d != 1).any() else 0,
        q=int(q),
        c=(c - pc_).tolist(),
        o=(o - pc_).tolist(),
        h=(h - np.maximum(o, c)).tolist(),
        l=(np.minimum(o, c) - lo).tolist(),
        u=[int(round(v)) if np.isfinite(v) else 0 for v in g.volume_usd.to_numpy(float)],
        b=[int(round(v)) for v in np.diff(np.r_[0, np.rint(np.nan_to_num(base))])],
        n=g.trade_count.astype(int).tolist(),
        k=nul(g.taker_buy_ratio, 1000),
        z=nul(g.volume_z, 10),
        w=nul(g.vwap.to_numpy(float) / g.close.to_numpy(float) - 1, 1e6),
        s=nul(score[ii], 1e5),
        R=np.flatnonzero(RA[ii]).tolist(),
        M=np.flatnonzero(MA[ii]).tolist(),
    )
    if context:  # the 11 look-back inputs per minute, x1000 (the page cannot rebuild 6 h of history from a window)
        out["x"] = [nul(X.iloc[ii, j].to_numpy(float), 1000) for j in range(7, len(FEATS))]
    return out


contrib = lambda ii: bst.predict(xgb.DMatrix(X.iloc[ii]), pred_contribs=True)  # noqa: E731


def trigger(g, a, b):
    """first model alert, else first rule alert, else the highest-score minute in [a, b]"""
    w = g[(g.window_start_ts_us >= a) & (g.window_start_ts_us <= b)]
    if w.empty:
        return None
    ii = w["_i"].to_numpy()
    j = (
        ii[MA[ii]][0]
        if MA[ii].any()
        else ii[RA[ii]][0]
        if RA[ii].any()
        else ii[np.argmax(score[ii])]
    )
    con = contrib([j])[0]
    r = rows.iloc[j]
    return dict(
        t=int(TS[j] // MIN),
        s=R(score[j], 5),
        z=R(r.volume_z, 1),
        p=R(r.price_change_pct, 2),
        k=R(r.taker_buy_ratio, 3),
        n=int(r.trade_count),
        u=round(float(np.nan_to_num(r.volume_usd))),
        x=[R(v, 4) for v in X.iloc[j]],
        con=[R(v, 3) for v in con[:-1]],
    )


def outcome(g, t0):
    t = g["window_start_ts_us"].to_numpy()
    c = pd.Series(g.close.to_numpy(float), t)
    at = lambda m: c.asof(t0 + m * MIN) if t[0] <= t0 + m * MIN <= t[-1] else np.nan  # noqa: E731
    p0 = at(-5)
    w = g[(t >= t0) & (t <= t0 + 60 * MIN)]
    if not np.isfinite(p0) or w.empty:
        return {}
    pk = w.high.max()
    tp = int((w.window_start_ts_us.iloc[int(np.argmax(w.high.to_numpy()))] - t0) // MIN)
    end = at(60)
    first10 = w[w.window_start_ts_us < t0 + 10 * MIN]
    base = pd.Series(g.baseline_volume_usd.to_numpy(float), t).asof(t0)
    return dict(
        gain=R((pk / p0 - 1) * 100, 1),
        tpk=tp,
        r60=R((end / p0 - 1) * 100, 1),
        back=R((pk - end) / (pk - p0) * 100, 0) if pk > p0 and np.isfinite(end) else None,
        v10=round(float(np.nan_to_num(first10.volume_usd).sum())),
        b10=round(float(np.nan_to_num(base) * 10)),
    )


# ---------- cases ----------
groups = {}
for r in csv.DictReader(
    Path("/repo/contracts/reference/pump_events_candidates.csv")
    .read_text(encoding="utf-8")
    .splitlines()
):
    groups[(r["symbol"], int(r["announce_ts_us"]))] = r["groups"]
recs, paths, ztrace, entry = [], [], [], []
for e in B.events:
    t0 = e.start_ts_us // MIN * MIN
    a, b = t0 - 10 * MIN, t0 + 30 * MIN
    g = by_sym[e.symbol]
    w = g[(g.window_start_ts_us >= a) & (g.window_start_ts_us <= b)]
    ii = w["_i"].to_numpy()
    o = outcome(frame(e.symbol, t0 - 6 * MIN, t0 + 61 * MIN), t0)
    near = frame(e.symbol, t0 - 45 * MIN, t0 + 75 * MIN)
    recs.append(
        dict(
            id=len(recs),
            sym=e.symbol,
            day=dayof(t0),
            ann=int(t0 // MIN),
            gr=groups.get((e.symbol, e.start_ts_us), ""),
            sp="test" if e.start_ts_us >= B.test_start else "train",
            ok=1,
            tm=int(TS[ii[MA[ii]]].min() // MIN) if MA[ii].any() else None,
            tr=int(TS[ii[RA[ii]]].min() // MIN) if RA[ii].any() else None,
            mx=R(score[ii].max(), 5) if len(ii) else None,
            trig=trigger(g, a, b),
            **o,
            bars=bars(near, e.symbol.endswith("USDT")) if len(near) else None,
        )
    )
    if o:
        f = frame(e.symbol, t0 - 70 * MIN, t0 + 61 * MIN)
        t = f["window_start_ts_us"].to_numpy()
        c = pd.Series(f.close.to_numpy(float), t)
        p0 = c.asof(t0 - 5 * MIN)

        def inside(m, t=t, t0=t0):
            return t[0] <= t0 + m * MIN <= t[-1]

        paths.append(
            [(c.asof(t0 + m * MIN) / p0 - 1) * 100 if inside(m) else np.nan for m in range(-30, 61)]
        )
        zz = pd.Series(f.volume_z.to_numpy(float), t)
        ztrace.append(
            [float(np.nan_to_num(zz.get(t0 + m * MIN, 0.0))) >= 5 for m in range(-60, 31)]
        )
        x30 = c.asof(t0 + 30 * MIN) if inside(30) else np.nan
        entry.append([(x30 / c.asof(t0 + m * MIN) - 1) * 100 for m in range(0, 11)])
recs = [r for r in recs if r["bars"]]
for j, r in enumerate(recs):
    r["id"] = j
# test-period alerts that match no listed pump (false alerts, maybe unlisted pumps)
eventdays = {(e.symbol, dayof(e.start_ts_us)) for e in B.events}
for src, al in (("model", MA), ("rule", RA)):
    for j in np.flatnonzero(al & test & (B.match < 0)):
        sym, t0 = rows["symbol"].iat[j], int(TS[j])
        g = by_sym[sym]
        near = frame(sym, t0 - 45 * MIN, t0 + 75 * MIN)
        recs.append(
            dict(
                id=len(recs),
                sym=sym,
                day=dayof(t0),
                ann=None,
                gr="",
                sp="test",
                ok=0,
                sameday=int((sym, dayof(t0)) in eventdays),
                tm=t0 // MIN if src == "model" else None,
                tr=t0 // MIN if src == "rule" else None,
                mx=R(score[j], 5),
                trig=trigger(g, t0, t0),
                **outcome(frame(sym, t0 - 6 * MIN, t0 + 61 * MIN), t0),
                bars=bars(near, sym.endswith("USDT")),
            )
        )

# ---------- replay sessions: test days with the most pairs in R4's data ----------
per_day = Counter(dayof(e.start_ts_us) for e in B.events if e.start_ts_us >= B.test_start)
pairs = rows[test].assign(d=[dayof(t) for t in TS[test]]).groupby("d").symbol.nunique()
pick = sorted(per_day, key=lambda d: (-pairs.get(d, 0), -per_day[d], d))[:4]
sess = []
for d in sorted(pick):
    pumps = sorted((e for e in B.events if dayof(e.start_ts_us) == d), key=lambda e: e.start_ts_us)
    d0 = pd.Timestamp(d, tz="UTC").value // 1000
    a = max(pumps[0].start_ts_us // MIN * MIN - 180 * MIN, d0)
    b = min(pumps[-1].start_ts_us // MIN * MIN + 120 * MIN, d0 + DAY - MIN)
    sy = {
        s: bars(frame(s, a, b), s.endswith("USDT"), context=True)
        for s in sorted(by_sym)
        if len(frame(s, a, b)) >= 30
    }
    sess.append(
        dict(
            day=d,
            t0=int(a // MIN),
            t1=int(b // MIN),
            ann=[
                [e.symbol, int(e.start_ts_us // MIN), groups.get((e.symbol, e.start_ts_us), "")]
                for e in pumps
            ],
            sy=sy,
        )
    )
    print(d, len(pumps), "pumps,", len(sy), "pairs", flush=True)

# ---------- threshold grid on the test period (R4's evaluate) ----------
grid = []
for L in [*np.linspace(0, 9, 73).tolist(), float(np.log(THR / (1 - THR)))]:
    t = 1 / (1 + np.exp(-L))
    m = B.evaluate(test, score[test], t)
    grid.append([R(t, 5), m["detected"], m["alerts"], m["false_alerts"]])
grid = sorted({g[0]: g for g in grid}.values())

# ---------- score histogram: best score per test pump vs per test pair-day without one ----------
edges = [0, 0.5, 0.8, 0.9, 0.94, 0.97, 0.99, 0.995, 1.0001]
best_ev = [r["mx"] for r in recs if r["ok"] and r["sp"] == "test" and r["mx"] is not None]
tt = rows[test].assign(s=score[test], d=TS[test] // DAY)
evd = {(e.symbol, e.start_ts_us // DAY) for e in B.events}
ctl = tt.groupby(["symbol", "d"]).s.max()
ctl = ctl[[i not in evd for i in ctl.index]]
pos = np.flatnonzero(test & (B.y == 1))
imp = dict(zip(FEATS, np.abs(contrib(pos)[:, :-1]).mean(0).round(4).tolist(), strict=True))

# ---------- trees for the in-page scorer and explainer ----------
raw = json.loads(bst.save_raw("json").decode())
T = raw["learner"]["gradient_booster"]["model"]["trees"]
tree = [
    [
        t["left_children"],
        t["right_children"],
        t["split_indices"],
        [float(np.float32(v)) for v in t["split_conditions"]],
        t["default_left"],
        [R(v, 3) for v in t["sum_hessian"]],
    ]
    for t in T
]
b0 = float(raw["learner"]["learner_model_param"]["base_score"].strip("[]"))
base = float(np.log(b0 / (1 - b0)))
smp = np.r_[
    np.random.default_rng(1).choice(np.flatnonzero(test), 300, replace=False),
    np.random.default_rng(1).choice(pos, 200, replace=False),
]
parity = [
    [
        [None if not np.isfinite(v) else float(v) for v in X.iloc[j]],
        float(score[j]),
        [float(v) for v in contrib([j])[0][:-1]],
    ]
    for j in smp[:60]
]
parity += [
    [[None if not np.isfinite(v) else float(v) for v in X.iloc[j]], float(score[j]), None]
    for j in smp[60:]
]
Path(f"{OUT}/parity.json").write_text(json.dumps(parity))
# raw minutes of a few symbol-days for the in-page look-back (live mode), with R4's numbers to compare
seq = []
for e in [B.events[-1], B.events[-7], B.events[-20]]:
    f = frame(e.symbol, e.start_ts_us // DAY * DAY, e.start_ts_us // DAY * DAY + DAY - MIN)
    seq.append(
        dict(
            rows=[
                [
                    int(r.window_start_ts_us),
                    *(
                        None if not np.isfinite(v) else float(v)
                        for v in (
                            r.open,
                            r.high,
                            r.low,
                            r.close,
                            r.vwap,
                            r.volume_usd,
                            r.baseline_volume_usd,
                            r.trade_count,
                            r.taker_buy_ratio,
                            r.volume_z,
                            r.price_change_pct,
                        )
                    ),
                ]
                for r in f.itertuples()
            ],
            ctx=[
                [None if not np.isfinite(v) else float(v) for v in X.iloc[j, 7:]] for j in f["_i"]
            ],
        )
    )
Path(f"{OUT}/ctx_parity.json").write_text(json.dumps(seq))

q = lambda a, v: [R(x, 2) for x in np.nanpercentile(np.array(a, float), v, axis=0)]  # noqa: E731
hours = Counter(
    dt.datetime.fromtimestamp(e.start_ts_us / 1e6, dt.timezone.utc).hour for e in B.events
)
ent = np.array(entry, float)
out = dict(
    model=dict(
        name="cg-pump-model-gold",
        version="1",
        aliases=["champion", "challenger"],
        config=dec["config"],
        as_of=cmp["as_of"],
        data=cmp["data"],
        sha256=cmp["sha256"],
        gate=cmp["gate"],
        live_days=cmp.get("live_days"),
        source="snapshot",
    ),
    cmp=cmp["results"],
    best=cmp["best"],
    thr=THR,
    cool=COOL,
    feat=FEATS,
    imp=imp,
    res=dict(model=res_m, rule=res_r),
    split=dict(
        events=len(B.events),
        test_events=res_m["events"],
        train_events=len(B.events) - res_m["events"],
        test_start=int(B.test_start // MIN),
        test_days=len(test_days),
        coin_days=coin_days,
        ctl=int(len(ctl)),
    ),
    grid=grid,
    edges=edges,
    hp=np.histogram(best_ev, edges)[0].tolist(),
    hc=np.histogram(ctl, edges)[0].tolist(),
    path=[q(paths, 25), q(paths, 50), q(paths, 75)],
    ztr=[R(v * 100, 1) for v in np.nanmean(np.array(ztrace, float), axis=0)],
    entry=[q(entry, 25), q(entry, 50), q(entry, 75)],
    entrywin=[
        R(v * 100, 0) for v in np.nanmean(np.where(np.isfinite(ent), ent > 0, np.nan), axis=0)
    ],
    hours=[hours[i] for i in range(24)],
    recs=recs,
    sess=sess,
    tree=tree,
    base=base,
)
blob = json.dumps(out, separators=(",", ":"), allow_nan=False).encode()
gz = gzip.compress(blob, 9)
Path(f"{OUT}/data.json.gz").write_bytes(gz)
print(
    "raw",
    len(blob) // 1024,
    "KB gz",
    len(gz) // 1024,
    "KB",
    {k: len(json.dumps(v)) // 1024 for k, v in out.items() if len(json.dumps(v)) > 9000},
)
te = [r for r in recs if r["ok"] and r["sp"] == "test"]
print(
    "recs",
    len(recs),
    "test pumps",
    len(te),
    "fp",
    sum(not r["ok"] for r in recs),
    "quad",
    Counter((r["tm"] is not None, r["tr"] is not None) for r in te),
)
print("hist", out["hp"], out["hc"], "imp", sorted(imp.items(), key=lambda x: -x[1])[:6])
