"""Random workflows and what docs/guide/flow_control.rst says must become of them (#149, #150).

`spec` draws a workflow from a seed. `expected` derives the final status and the number of runs of each
stage from the guide's rules, given the choices that the delivery order decides (the winner of a deferred
choice, a gate on a milestone's RUNNING status, a cancellation of some stages). It uses no engine code.
"""

from __future__ import annotations

import copy
import random
from dataclasses import dataclass, field, replace

DONE = {"SUCCEEDED", "FAILED_CONTINUE", "SKIPPED"}
HALTS = {"STOPPED", "CANCELED", "NOT_STARTED"}
ABSENT = "ABSENT"
BODIES = ["ok", "ok", "ok", "poll", "flaky", "two", "continue", "signal"]


@dataclass
class Node:
    ref: str
    needs: list[str]
    body: str = "ok"
    join: str = "AND"
    threshold: int = 0
    split: dict[str, bool] = field(default_factory=dict)
    disabled: bool = False
    mutex: str | None = None
    slot: tuple[str, int] | None = None
    group: str | None = None
    claim: str = "on_start"
    milestone: tuple[str, str] | None = None
    before: int = 0
    after: int = 0
    jump: tuple[str, int] | None = None
    region: str | None = None
    grows: tuple[int, int, int] | None = None
    role: str = ""
    writes: bool = False
    reduces: bool = False


@dataclass
class Fate:
    status: set[str]
    low: int
    high: int
    pruned: bool = False
    sees: frozenset[str] = frozenset()
    alone: frozenset[str] = frozenset()
    stopped: frozenset[str] = frozenset()


def _ancestors(nodes: dict[str, Node], ref: str) -> set[str]:
    found: set[str] = set()
    pending = list(nodes[ref].needs)
    while pending:
        one = pending.pop()
        if one not in found:
            found.add(one)
            pending += nodes[one].needs
    return found


def spec(seed: int, loops: bool = False, stops: bool = False, grows: bool = False) -> dict[str, Node]:
    nodes = _drawn(seed, loops, stops, grows)
    more = random.Random(f"more {seed}")
    for node in nodes.values():
        node.writes = more.random() < 0.5 and not node.role
        node.reduces = len(node.needs) > 1 and more.random() < 0.7 and not node.role
    merges = [n for n in nodes.values() if n.join == "MULTI_MERGE"]
    if merges and not loops and not any(n.milestone for n in nodes.values()) and more.random() < 0.4:
        gated = more.choice(merges)
        others = [r for r in nodes if r != gated.ref and gated.ref not in _ancestors(nodes, r) and not nodes[r].role]
        if others:
            gated.milestone = (more.choice(others), "SUCCEEDED")
    if loops and stops:
        more.choice([n for n in nodes.values() if not n.group]).region = "r"
    if not loops and more.random() < 0.5:
        _add_a_second_gate(more, nodes)
    return nodes


def _add_a_second_gate(rng: random.Random, nodes: dict[str, Node]) -> None:
    """Let another stage of a workflow with a milestone wait for one, unless the two gates wait for each other."""
    if not any(n.milestone for n in nodes.values()):
        return
    able = [n for n in nodes.values() if not (n.milestone or n.group or n.role or n.join == "MULTI_MERGE")]
    if not able:
        return
    gated = rng.choice(able)
    others = [r for r in nodes if r != gated.ref and gated.ref not in _ancestors(nodes, r) and not nodes[r].role]
    if not others:
        return
    gated.milestone = (rng.choice(others), rng.choice(["SUCCEEDED", "RUNNING"]))
    fates: dict[str, Fate] = {}
    while found := [n.ref for n in nodes.values() if n.ref not in fates and _known(nodes, n, fates)]:
        fates.update((ref, Fate(set(), 0, 0)) for ref in found)
    if len(fates) < len(nodes):
        gated.milestone = None


def _drawn(seed: int, loops: bool, stops: bool, grows: bool) -> dict[str, Node]:
    rng = random.Random(seed)
    nodes: dict[str, Node] = {}
    refs = [f"s{i}" for i in range(rng.randint(3, 9))]
    for i, ref in enumerate(refs):
        count = 0 if i == 0 or rng.random() < 0.15 else rng.randint(1, min(3, i))
        node = Node(ref, sorted(rng.sample(refs[:i], count)), body=rng.choice(BODIES))
        if len(node.needs) > 1:
            node.join = rng.choice(["AND", "AND", "OR", "MULTI_MERGE", "DISCRIMINATOR", "N_OF_M"])
            if node.join == "MULTI_MERGE" and node.body == "signal":
                node.body = "poll"
            if node.join == "N_OF_M":
                node.threshold = rng.randint(1, len(node.needs))
        node.disabled = rng.random() < 0.1
        if rng.random() < 0.15:
            node.mutex = "m"
        elif rng.random() < 0.15:
            node.slot = ("k", 1 + seed % 2)
        if rng.random() < 0.2:
            node.before, node.after = rng.randint(0, 2), rng.randint(0, 2)
        nodes[ref] = node
    for ref in refs:
        after = [n.ref for n in nodes.values() if ref in n.needs]
        if after and not nodes[ref].disabled and rng.random() < 0.35:
            nodes[ref].split = {s: rng.random() < 0.6 for s in after if rng.random() < 0.8}
    if loops:
        if stops:
            _stop_a_branch(random.Random(f"stop {seed}"), nodes)
        _add_loop(rng, nodes)
        return _with_a_looped_choice(rng, nodes)
    _add_choice(rng, nodes)
    open_to_a_gate = [n.ref for n in nodes.values() if not n.group and n.join != "MULTI_MERGE"]
    if rng.random() < 0.3 and open_to_a_gate:
        gated = rng.choice(open_to_a_gate)
        others = [r for r in refs if r != gated and gated not in _ancestors(nodes, r)]
        if others:
            nodes[gated].milestone = (rng.choice(others), rng.choice(["SUCCEEDED", "RUNNING"]))
    if rng.random() < 0.15:
        nodes[rng.choice(refs)].body = "fail"
    if stops:
        _add_stops(rng, nodes)
    if grows:
        _add_instances(rng, nodes)
    members = [n for n in nodes.values() if n.group]
    if members and not stops and rng.random() < 0.15:
        for member in members:
            member.body = "fail"
    elif members and not stops:
        _fail_some_of_the_choice(random.Random(f"mixed {seed}"), members)
    return nodes


def _fail_some_of_the_choice(rng: random.Random, members: list[Node]) -> None:
    """Let some members of a deferred choice fail and keep one that can win it."""
    able = [n for n in members if not n.disabled]
    if len(able) > 1 and rng.random() < 0.5:
        for member in rng.sample(able, rng.randint(1, len(able) - 1)):
            member.body = "fail"


def _stop_a_branch(rng: random.Random, nodes: dict[str, Node]) -> None:
    """Let one stage of a workflow with a loop stop its branch, in two of three workflows."""
    if rng.random() < 0.67:
        rng.choice([n for n in nodes.values() if not n.disabled] or list(nodes.values())).body = "stop"


def _add_instances(rng: random.Random, nodes: dict[str, Node]) -> None:
    """Let one or two stages add instances while they run, and let stages behind them wait for the join."""
    able = [n for n in nodes.values() if not n.group and n.join != "MULTI_MERGE" and n.body != "fail"]
    for parent in rng.sample(able, min(len(able), rng.randint(1, 2))):
        initial, added, limit = rng.randint(0, 2), rng.randint(0, 3), rng.randint(0, 2)
        parent.grows = (initial, added, limit)
        first = [f"{parent.ref}_instance_{i}" for i in range(initial)]
        later = [f"{parent.ref}_instance_{i}" for i in range(initial or 1, (initial or 1) + added)]
        join = f"{parent.ref}_mi_join"
        for node in list(nodes.values()):
            if parent.ref in node.needs and not node.role and not node.group and rng.random() < 0.7:
                node.needs = sorted({join, *node.needs} - {parent.ref})
                parent.split.pop(node.ref, None)
        for ref in first + later:
            nodes[ref] = Node(ref, [parent.ref], role="initial" if ref in first else "added")
        nodes[join] = Node(join, [parent.ref, *first, *later], role="join")


def _add_stops(rng: random.Random, nodes: dict[str, Node]) -> None:
    """Let one or two stages stop their own branch, or put them into the region the operator cancels."""
    for node in nodes.values():
        if node.body == "fail":
            node.body = "ok" if node.group else "stop"
    for node in rng.sample(list(nodes.values()), rng.randint(1, 2)):
        if node.group or node.disabled or rng.random() < 0.4:
            node.region = "r"
        else:
            node.body = "stop"


def _add_choice(rng: random.Random, nodes: dict[str, Node]) -> None:
    if rng.random() > 0.3:
        return
    first = rng.choice(list(nodes.values()))
    led_from = {n.ref for n in nodes.values() if n.disabled and any(n.ref in m.needs for m in nodes.values())}
    members = [n for n in nodes.values() if n.needs == first.needs and n.ref not in led_from][:3]
    if len(members) < 2:
        return
    claim = rng.choice(["on_start", "on_complete"])
    for member in members:
        member.group, member.claim = "g", claim
        member.join, member.threshold, member.before, member.after = "AND", 0, 0, 0


def _add_loop(rng: random.Random, nodes: dict[str, Node]) -> None:
    pairs = [(n.ref, a) for n in nodes.values() for a in sorted(_ancestors(nodes, n.ref) | {n.ref})]
    rng.shuffle(pairs)
    for source, target in pairs:
        fates = expected(nodes, {})
        ends = nodes[source], nodes[target]
        dead = [n for n in ends if not fates[n.ref].high or fates[n.ref].status & {"TERMINAL", "STOPPED"}]
        if dead or any(n.disabled or n.join == "MULTI_MERGE" for n in ends):
            continue
        nodes[source].jump, nodes[source].body = (target, rng.randint(1, 3)), "ok"
        for node in nodes.values():
            if node.body == "signal":
                node.body = "poll"
        return


def _with_a_looped_choice(rng: random.Random, nodes: dict[str, Node]) -> dict[str, Node]:
    """The workflow with a deferred choice, if the loop jumps as often whoever wins the choice."""
    trial = copy.deepcopy(nodes)
    _add_choice(rng, trial)
    ends = {ref for n in trial.values() if n.jump for ref in (n.ref, n.jump[0])}
    if not ends or any(trial[ref].group for ref in ends) or any(n.group and n.body == "stop" for n in trial.values()):
        return nodes
    for won in _outcomes(trial, {}):
        fates = _one_pass(trial, won)
        if any("TERMINAL" in fate.status for fate in fates.values()) or any(fates[ref].pruned for ref in ends):
            return nodes
    return trial


def _outcomes(nodes: dict[str, Node], seen: dict[str, str]) -> list[dict[str, str]]:
    """*seen* once for each member that can win the deferred choice, or as it is without a choice."""
    members = [n.ref for n in nodes.values() if n.group]
    able = [ref for ref in members if not nodes[ref].disabled]
    return [seen | dict.fromkeys(members, "SKIPPED") | {ref: "SUCCEEDED"} for ref in able] or [seen]


def _region(nodes: dict[str, Node]) -> tuple[set[str], set[str], int]:
    """The stages between the target and the source of the loop, those behind the target, and the jumps."""
    for node in nodes.values():
        if node.jump:
            target, times = node.jump
            behind = {r for r in nodes if target in _ancestors(nodes, r)} | {target}
            return behind & (_ancestors(nodes, node.ref) | {node.ref}), behind, times
    return set(), set(), 0


def expected(nodes: dict[str, Node], seen: dict[str, str]) -> dict[str, Fate]:
    """What each stage must come to, also with the passes of a loop.

    *seen* holds the observed statuses that decide an open choice.
    """
    fates = _one_pass(nodes, seen)
    region, behind, times = _region(nodes)
    if not times:
        return fates
    if ref := _started_by_the_jump(nodes, fates, seen):
        nodes = nodes | {ref: replace(nodes[ref], needs=[])}
        fates = _one_pass(nodes, seen)
    loose = any(nodes[r].join not in ("AND", "OR") for r in region)
    before = {a for r in behind for a in _ancestors(nodes, r)} - behind if loose else set()
    passes = [_one_pass(nodes, won) for won in _outcomes(nodes, seen)]
    for ref in behind:
        fate = fates[ref]
        fate.low = min(one[ref].low for one in passes)
        fate.high = max(one[ref].high for one in passes)
        run = [one[ref].sees for one in passes if one[ref].high]
        fate.sees = frozenset.intersection(*run) if run else fate.sees
        if fate.high and ref in region and not loose:
            fate.low, fate.high = fate.low * (times + 1), fate.high * (times + 1)
        elif fate.high:
            fate.high *= times + 1
            if loose:
                fate.high += times
                fate.sees -= before
    for ref in _on_every_pass(nodes, fates):
        fates[ref].low = max(fates[ref].low, times + 1)
    if any(node.region for node in nodes.values()):
        _loosen(nodes, {ref: status for ref, status in seen.items() if status != "CANCELED"}, fates, behind, seen)
    return fates


def _on_every_pass(nodes: dict[str, Node], fates: dict[str, Fate]) -> set[str]:
    """The stages without which the source of the loop does not run, so that each jump needs one run of them."""
    region = _region(nodes)[0]
    found: set[str] = set()
    pending = [n.ref for n in nodes.values() if n.jump and fates[n.ref].high]
    while pending:
        node = nodes[pending.pop()]
        if node.ref in found or node.ref not in region:
            continue
        if not node.disabled and node.join != "MULTI_MERGE":
            found.add(node.ref)
        live = [u for u in node.needs if carries(nodes, fates, u, node.ref)]
        if node.join in ("AND", "OR") or (node.join == "N_OF_M" and node.threshold == len(live)) or len(live) == 1:
            pending += live
    return {ref for ref in found if not nodes[ref].group}


def _started_by_the_jump(nodes: dict[str, Node], fates: dict[str, Fate], seen: dict[str, str]) -> str | None:
    """The target of the loop if it ran behind a stage that halted: a jump starts it without its upstreams."""
    for node in nodes.values():
        if node.jump and node.jump[0] != node.ref and fates[node.ref].high:
            target = node.jump[0]
            return target if fates[target].status == {"NOT_STARTED"} and seen.get(target) in DONE else None
    return None


def _reset_by_the_jump(nodes: dict[str, Node]) -> set[str]:
    """The stages on the path of the loop, and those behind them whose upstreams all run again."""
    again = _region(nodes)[0]
    while more := {n.ref for n in nodes.values() if n.needs and n.ref not in again and set(n.needs) <= again}:
        again |= more
    return again


def _loosen(
    nodes: dict[str, Node], without: dict[str, str], fates: dict[str, Fate], behind: set[str], seen: dict[str, str]
) -> None:
    """Allow for a region that was canceled in any pass: a stage can have run in the passes before it, or in none."""
    whole = expected(nodes, without) if without != seen else fates
    again = _reset_by_the_jump(nodes)
    source = next(n.ref for n in nodes.values() if n.jump)
    canceled = {n.ref for n in nodes.values() if n.region}
    jumps_less = bool(canceled & (_ancestors(nodes, source) | {source}))
    first = _one_pass(nodes, without)
    canceled_in_a_pass = any(seen.get(ref) == "CANCELED" for ref in again)
    for ref in behind:
        if ref not in again and canceled_in_a_pass:
            fates[ref].status |= whole[ref].status & DONE
        if canceled & (_ancestors(nodes, ref) | {ref}):
            fates[ref].low = 0
        elif jumps_less:
            fates[ref].low = min(fates[ref].low, first[ref].low)
        fates[ref].high = max(fates[ref].high, whole[ref].high)
        fates[ref].sees &= whole[ref].sees


def _one_pass(nodes: dict[str, Node], seen: dict[str, str]) -> dict[str, Fate]:
    """What each stage comes to when no stage jumps."""
    fates: dict[str, Fate] = {}
    pending = list(nodes)
    while pending:
        ref = next(r for r in pending if _known(nodes, nodes[r], fates))
        pending.remove(ref)
        fates[ref] = _fate(nodes, nodes[ref], fates, seen)
    return fates


def collected(nodes: dict[str, Node], fates: dict[str, Fate], ref: str) -> list[str] | None:
    """The stages whose value a reducer of *ref* takes, in the order of their names.

    None if the way back leads through a stage that may have started before all its branches ended.
    """
    early = []

    def has(one: str) -> bool:
        return nodes[one].writes and fates[one].high > 0 and bool(fates[one].status & {"SUCCEEDED", "FAILED_CONTINUE"})

    def nearest(one: str) -> set[str]:
        early.append(nodes[one].join not in ("AND", "OR"))
        before = [u for u in nodes[one].needs if carries(nodes, fates, u, one)]
        return {u for u in before if has(u)}.union(*(nearest(u) for u in before if not has(u)))

    direct = {u for u in nodes[ref].needs if has(u)}
    led = [u for u in nodes[ref].needs if u not in direct and carries(nodes, fates, u, ref)]
    behind = set().union(*(nearest(u) for u in led)) - direct
    if any(early):
        return None
    given = direct | behind
    return sorted(direct | {u for u in behind if not any(u in _ancestors(nodes, other) for other in given)})


def _known(nodes: dict[str, Node], node: Node, fates: dict[str, Fate]) -> bool:
    needed = set(node.needs) | ({node.milestone[0]} if node.milestone else set())
    return needed <= set(fates)


def carries(nodes: dict[str, Node], fates: dict[str, Fate], upstream: str, ref: str) -> bool:
    """Whether *ref* waits for *upstream*. The split of a stage that is skipped, halts or fails is not evaluated."""
    undecided = fates[upstream].status == {"SKIPPED"} or fates[upstream].status & (HALTS | {"TERMINAL"})
    return not fates[upstream].pruned and bool(undecided or nodes[upstream].split.get(ref, True))


def _waits_for_good(node: Node, live: int, blocked: int) -> bool:
    """Whether a join cannot be met because *blocked* of its *live* upstreams halted or wait behind one that did."""
    if node.join in ("AND", "OR"):
        return blocked > 0
    return live - blocked < (node.threshold if node.join == "N_OF_M" else 1)


def _fate(nodes: dict[str, Node], node: Node, fates: dict[str, Fate], seen: dict[str, str]) -> Fate:
    if node.role == "added":
        return _added(fates[node.needs[0]])
    live = [u for u in node.needs if carries(nodes, fates, u, node.ref)]
    blocked = sum(bool(fates[u].status & HALTS) for u in live)
    if node.region and seen.get(node.ref) == "CANCELED":
        return Fate({"CANCELED"}, 0, max(1, len(live)), alone=frozenset({node.ref}))
    if node.needs and not live:
        return Fate({"SKIPPED"}, 0, 0, pruned=True)
    full = node.join in ("AND", "OR")
    sees: frozenset[str] = frozenset()
    if full:
        for u in live:
            sees |= fates[u].sees | ({u} if fates[u].low else set())
    if blocked and _waits_for_good(node, len(live), blocked):
        missed = node.join in ("N_OF_M", "DISCRIMINATOR") and (blocked < len(live) or _fell_out_apart(fates, live))
        alone, stopped = _blockers(node, fates, live)
        return Fate({"TERMINAL" if missed else "NOT_STARTED"}, 0, 0, sees=sees, alone=alone, stopped=stopped)
    if node.join == "N_OF_M" and node.threshold > len(live):
        return Fate({"TERMINAL"}, 0, 0, sees=sees)
    if node.disabled:
        return Fate({"SKIPPED"}, 0, 0, sees=sees)
    if node.milestone:
        ref, status = node.milestone
        if behind_a_failure(nodes, seen, fates, node):
            return Fate({"SKIPPED" if seen.get(node.ref) == "SKIPPED" else "NOT_STARTED"}, 0, 0, sees=sees)
        reachable = "SUCCEEDED" in fates[ref].status if status == "SUCCEEDED" else fates[ref].high > 0
        if not reachable or (status == "RUNNING" and seen.get(node.ref) == "SKIPPED"):
            return Fate({"SKIPPED"}, 0, 0, sees=sees)
    if node.group and node.claim == "on_complete" and node.body == "fail" and _another_can_win(nodes, node):
        return Fate({"SKIPPED"}, 0, 1, pruned=True)
    if node.group and seen.get(node.ref) == "SKIPPED":
        return Fate({"SKIPPED"}, 0, 1 if node.claim == "on_complete" else 0, pruned=True)
    if node.role == "join":
        return Fate({"SUCCEEDED"}, 0, 0, sees=sees)
    runs = len(live) - blocked if node.join == "MULTI_MERGE" and node.body != "stop" else 1
    status = {"continue": "FAILED_CONTINUE", "fail": "TERMINAL", "stop": "STOPPED"}.get(node.body, "SUCCEEDED")
    own = frozenset({node.ref} if status == "STOPPED" else ())
    return Fate({status}, runs, runs, sees=sees, alone=own, stopped=own)


def _blockers(node: Node, fates: dict[str, Fate], live: list[str]) -> tuple[frozenset[str], frozenset[str]]:
    """The halted stages that each keep *node* from its start alone, and the stopped stages that take part."""
    halts = frozenset().union(*(fates[u].alone for u in live))
    alone = {one for one in halts if _waits_for_good(node, len(live), sum(one in fates[u].alone for u in live))}
    return frozenset(alone), frozenset().union(*(fates[u].stopped for u in live))


def _fell_out_apart(fates: dict[str, Fate], live: list[str]) -> bool:
    """Whether a stopped stage took a branch away, and no single stage took all of them, unless it is a branch."""
    if any("STOPPED" in fates[u].status for u in live):
        return True
    common = frozenset.intersection(*(fates[u].alone for u in live))
    return not common and any(fates[u].stopped for u in live)


def _another_can_win(nodes: dict[str, Node], node: Node) -> bool:
    others = [n for n in nodes.values() if n.group and n.ref != node.ref]
    return any(not n.disabled and n.body not in ("fail", "stop") for n in others)


def behind_a_failure(nodes: dict[str, Node], seen: dict[str, str], fates: dict[str, Fate], node: Node) -> bool:
    """Whether only a stage that ends TERMINAL keeps *node* from its milestone, which has not been canceled itself."""
    if not node.milestone:
        return False
    ref, status = node.milestone
    if nodes[ref].region and seen.get(ref) == "CANCELED":
        return False
    failed = fates[ref].status == {"TERMINAL"} and (status == "SUCCEEDED" or not fates[ref].high)
    return failed or (bool(fates[ref].high) and ref in halted(nodes, fates))


def _added(parent: Fate) -> Fate:
    """An added instance runs beside its parent. It may miss its start when the parent halts first."""
    if not parent.high:
        return Fate({ABSENT}, 0, 0, pruned=True)
    if parent.status & HALTS:
        return Fate({"SUCCEEDED", "NOT_STARTED"} | ({ABSENT} if "CANCELED" in parent.status else set()), 0, 1)
    return Fate({"SUCCEEDED"}, 1, 1, sees=parent.sees)


def halted(nodes: dict[str, Node], fates: dict[str, Fate], won_before: bool = False) -> set[str]:
    """The stages that must not run because a stage they wait for ends TERMINAL.

    A member of a choice claimed on completion is pruned when it fails and another member can still win.
    Only a stage that waits for each of the members is behind the failure of the choice, and it can have run
    when the choice was won before an operator restarted the winner.
    """
    ends = {r for r, f in fates.items() if "TERMINAL" in f.status}
    choice = {n.ref for n in nodes.values() if n.group and n.claim == "on_complete" and not n.disabled}
    stuck: set[str] = set()
    grew = True
    while grew:
        grew = False
        for node in nodes.values():
            if node.ref not in fates:
                continue
            live = [u for u in node.needs if carries(nodes, fates, u, node.ref)]
            passed = set() if choice <= set(node.needs) and not won_before else choice
            blocked = [u for u in live if (u in ends or u in stuck) and u not in passed]
            if node.ref not in stuck and blocked and (node.join in ("AND", "OR") or len(blocked) == len(live)):
                stuck.add(node.ref)
                grew = True
    return stuck
