import time
from dv_routing.router import Router, RouteEntry, INF


def test_direct_link_fallback_when_indirect_path_fails():
    r = Router("A")
    r.set_neighbor("B", 10)  # Direct link cost 10
    r.set_neighbor("C", 1)   # Direct link cost 1

    # Learn cheaper path to B via C: cost 1 + 1 = 2
    r.update_from_advertisement("C", {"B": 1})
    assert r.table["B"].next_hop == "C"
    assert r.table["B"].cost == 2

    # C advertises B is down (INF)
    changed = r.update_from_advertisement("C", {"B": INF})
    assert changed is True
    # Router A must fall back to its direct link to B (cost 10) instead of being unreachable
    assert r.table["B"].cost == 10
    assert r.table["B"].next_hop == "B"


def test_route_entry_stores_timestamp():
    r = Router("A")
    before = time.time()
    r.set_neighbor("B", 2)
    after = time.time()
    assert hasattr(r.table["B"], "last_updated")
    assert before <= r.table["B"].last_updated <= after


def test_split_horizon_with_unreachable_routes():
    r = Router("B")
    r.set_neighbor("C", 1)
    r.set_neighbor("A", 1)
    r.table["C"] = RouteEntry(next_hop="C", cost=INF)
    # When split horizon is True and poison reverse is False,
    # routes learned via C should be omitted from advertisements to C
    adv_to_c = r.build_advertisement("C", split_horizon=True, poison_reverse=False)
    assert "C" not in adv_to_c

    # Also test via invalidate_via
    r2 = Router("B")
    r2.set_neighbor("C", 1)
    r2.set_neighbor("A", 1)
    r2.invalidate_via("C")
    assert r2.table["C"].next_hop == "C"
    assert r2.table["C"].cost == INF
    adv_to_c2 = r2.build_advertisement("C", split_horizon=True, poison_reverse=False)
    assert "C" not in adv_to_c2
    adv_to_c_pr = r2.build_advertisement("C", split_horizon=True, poison_reverse=True)
    assert adv_to_c_pr["C"] == INF


def test_route_entry_is_reachable():
    entry_ok = RouteEntry(next_hop="B", cost=5)
    assert entry_ok.is_reachable() is True

    entry_no_hop = RouteEntry(next_hop=None, cost=5)
    assert entry_no_hop.is_reachable() is False

    entry_inf = RouteEntry(next_hop="B", cost=INF)
    assert entry_inf.is_reachable() is False


def test_direct_link_fallback_on_finite_cost_increase():
    """When an indirect path degrades to a finite cost worse than direct link, fall back to direct."""
    r = Router("X")
    r.set_neighbor("Y", 1)
    r.set_neighbor("Z", 4)
    r.update_from_advertisement("Y", {"Z": 2})
    assert r.table["Z"].next_hop == "Y"
    assert r.table["Z"].cost == 3

    changed = r.update_from_advertisement("Y", {"Z": 10})
    assert changed is True
    assert r.table["Z"].next_hop == "Z"
    assert r.table["Z"].cost == 4


def test_set_neighbor_cost_increase_updates_dependent_routes():
    """Updating a neighbor link cost must propagate to multi-hop routes forwarding via that neighbor."""
    r = Router("A")
    r.set_neighbor("B", 1)
    r.update_from_advertisement("B", {"C": 1})
    assert r.table["C"].next_hop == "B"
    assert r.table["C"].cost == 2

    r.set_neighbor("B", 5)
    assert r.table["B"].cost == 5
    assert r.table["C"].next_hop == "B"
    assert r.table["C"].cost == 6


def test_network_set_link_cost_persists_across_restore():
    """Network.set_link_cost must persist across fail_link and restore_link."""
    from dv_routing.network import Network
    from dv_routing.topology import Topology

    topo = Topology(routers=["A", "B"], links={frozenset(("A", "B")): 1})
    net = Network(topo, advertise_interval=0.05, log=lambda _m: None)
    net.start()
    try:
        net.wait_until_converged(stable_for=0.15, timeout=3.0)
        net.set_link_cost("A", "B", 5)
        net.fail_link("A", "B")
        net.restore_link("A", "B")
        net.wait_until_converged(stable_for=0.15, timeout=3.0)
        assert net.route_cost("A", "B") == 5
        assert net.snapshot()["links"][0]["cost"] == 5
    finally:
        net.stop()


