"""upstream_graph (MLS-07): path to the nearest bad wallet, exchange stop, caps. Pure logic."""

from cg_serving.graph import upstream_graph


def a(n: int) -> str:
    return "0x" + str(n) * 40


def run(edges, address, *, hops=3, target=None, exchanges=frozenset(), max_nodes=200):
    def edges_into(nodes):
        return [e for e in edges if e["dst"] in nodes]

    return upstream_graph(
        address,
        hops=hops,
        edges_into=edges_into,
        exchanges_among=lambda nodes: {n for n in nodes if n in exchanges},
        target=target,
        max_nodes=max_nodes,
    )


def edge(src, dst, usd=100.0):
    return {"src": src, "dst": dst, "total_usd": usd}


def test_path_runs_from_bad_wallet_to_address():
    g = run([edge(a(1), a(2)), edge(a(2), a(3))], a(3), target=a(1))
    assert g["path"] == [a(1), a(2), a(3)]
    assert {n["address"]: n["depth"] for n in g["nodes"]} == {a(3): 0, a(2): 1, a(1): 2}


def test_hops_limit_hides_a_farther_bad_wallet():
    g = run([edge(a(1), a(2)), edge(a(2), a(3))], a(3), hops=1, target=a(1))
    assert g["path"] is None and {n["address"] for n in g["nodes"]} == {a(3), a(2)}


def test_exchange_wallet_is_shown_but_never_expanded():
    edges = [edge(a(1), a(2)), edge(a(2), a(3))]
    g = run(edges, a(3), target=a(1), exchanges={a(2)})
    assert g["path"] is None
    assert [n for n in g["nodes"] if n["address"] == a(2)][0]["is_exchange_wallet"] is True


def test_self_loops_and_zero_flows_are_ignored_and_tokens_summed():
    edges = [edge(a(2), a(2)), edge(a(1), a(2), 0), edge(a(4), a(2), 30), edge(a(4), a(2), 70)]
    g = run(edges, a(2))
    assert g["edges"] == [{"src": a(4), "dst": a(2), "total_usd": 100.0}]


def test_node_cap_truncates_but_keeps_the_target():
    edges = [edge(a(i), a(0), 10.0 * i) for i in range(1, 9)]
    g = run(edges, a(0), target=a(1), max_nodes=3)
    assert g["truncated"] is True and a(1) in {n["address"] for n in g["nodes"]}
    assert g["path"] == [a(1), a(0)]
