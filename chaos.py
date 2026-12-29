"""Inject random faults, then check that no confirmed write was lost."""
import argparse
from .cluster import Cluster, Violation


def inject(c, log):
    fault = c.rng.choice(["crash", "crash_leader", "restart", "partition",
                          "isolate_leader", "delay", "drop", "heal"])
    leaders = c.leader_ids()
    target = c.rng.choice(c.ids)
    if fault.endswith("leader") and leaders:
        target = c.rng.choice(leaders)
    if fault.startswith("crash"):
        c.crash(target)
    elif fault == "restart":
        for i in c.ids:
            c.restart(i)
    elif fault == "partition":
        c.partition(set(c.rng.sample(c.ids, len(c.ids) // 2)))
    elif fault == "isolate_leader":
        c.partition({target})
    elif fault == "delay":
        c.max_delay = c.rng.randint(5, 40)
    elif fault == "drop":
        c.drop = c.rng.uniform(0.1, 0.4)
    else:
        c.heal()
    log.append(f"t={c.now} {fault} node={target}")


def check(c, writes):
    states = [n.kv for n in c.nodes.values()]
    if any(s != states[0] for s in states):
        raise Violation("replicas disagree after healing")
    for op_id in sorted(c.acked):
        key, value = writes[op_id]
        found = states[0].get(key, ()).count(value)
        if found != 1:
            raise Violation(f"confirmed write {value} on {key} found {found} times")


def run(seed, steps=3000, size=5, bugs=()):
    c, writes, log = Cluster(size, seed, bugs), {}, []
    try:
        for t in range(steps):
            if t % 60 == 0:
                inject(c, log)
            if t % 7 == 0:
                op = len(writes)
                writes[op] = (f"k{op % 5}", f"v{op}")
            # clients retry recent unconfirmed writes on a random node
            pending = [o for o in list(writes)[-10:] if o not in c.acked]
            if pending and c.nodes:
                op = c.rng.choice(pending)
                c.nodes[c.rng.choice(list(c.nodes))].propose(op, *writes[op])
            c.step()
        c.heal()
        for _ in range(1000):
            c.step()
        check(c, writes)
        error = None
    except Violation as e:
        error = str(e)
    return {"seed": seed, "writes": len(writes), "confirmed": len(c.acked),
            "error": error, "faults": log}


def main():
    p = argparse.ArgumentParser(description="Raft fault-injection tester")
    p.add_argument("--runs", type=int, default=100)
    p.add_argument("--seed", type=int, help="replay one seed with its fault log")
    p.add_argument("--steps", type=int, default=3000)
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--bug", action="append", default=[],
                   choices=["early-ack", "stale-vote"])
    a = p.parse_args()
    seeds = [a.seed] if a.seed is not None else range(a.runs)
    failed, confirmed = [], 0
    for s in seeds:
        r = run(s, a.steps, a.nodes, a.bug)
        confirmed += r["confirmed"]
        if r["error"]:
            failed.append(r)
        if a.seed is not None:
            print("\n".join(r["faults"]))
    for r in failed[:5]:
        print(f"FAIL seed={r['seed']}: {r['error']}")
    print(f"{len(seeds)} runs, {confirmed} confirmed writes, {len(failed)} failed")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
