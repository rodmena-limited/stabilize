"""Random workflows end as the flow control guide says, whatever the delivery order (#149, #150).

_random_flows.py draws workflows of 3 to 9 stages with AND, OR, multi-merge, discriminator and N-of-M joins,
OR splits, disabled stages, deferred choices, milestones, mutexes, slots, before- and after-stages, tasks that
poll, retry, suspend or fail, and backward jumps. It also says what must become of each stage. The probe runs
them on the engine and compares.

  order    messages are handled in a random order: statuses, runs per stage and visible outputs match
  loop     the same for workflows with a backward jump
  pause    as order, with pauses of the workflow in between and signals that come late
  cancel   the workflow is canceled at a random moment and leaves no stage open
  stop     stages stop their own branch, a region is canceled at a random moment and signals come late: the
           other branches run as in order, and the workflow ends when nothing else can run. In every fourth
           workflow the region is in a workflow with a backward jump. A region canceled after the end changes
           nothing in how the workflow ended
  grow     stages add instances while they run: each instance runs once, and the join waits for all of them.
           In every third workflow stages stop or are canceled, as in stop
  restart  stages that have completed are restarted, on the way and after the end: as order otherwise
  crash    the process dies at random transaction boundaries and is started again with recovery: statuses
           match, and each stage runs at least as often as it must
  stale    message locks run out while messages are held, and messages are delivered twice: as crash
  lost     messages vanish from the queue, and recovery sweeps at random moments and when the queue is empty. The
           workflows of loop, stop, pause, cancel, grow, restart and order take turns. Statuses, runs and
           outputs match as they do without a loss, and no sweep pushes a message when none was lost
  swept    no message is lost, and recovery sweeps and further CompleteWorkflow messages come at random moments.
           The same workflows take turns. Everything matches as it does without them, and no sweep pushes
  threads  PostgreSQL (STABILIZE_PROBE_DSN), 3 threaded processors, 25 workflows at a time: as order
A stage with a reducer that waits for all its branches receives the value of the nearest stage on each branch,
once. In order this is checked for each such stage, elsewhere where no stage is run again or added.

  CONTROL  a model that expects one more run of the first stage is refuted by one of the first 20

In pause and cancel every third workflow has a backward jump.

Two in five of the workflows, and all of the threads mode, record events in the database of the workflow. A
replay of these events must show the status that the store holds of the workflow and of each stage. In each mode
but threads, a start or completion that the engine sends again more than 100 times counts as a difference: such
a workflow ends only because its retries run out, after an hour with the default settings.

FLOWS is the number of workflows of each mode (default 150), JOBS the number of processes, FIRST the first
seed and MODES the modes to run. WITH names features, as the counts in the output do, and passes over the
workflows without them. A mode stops once 10 of its workflows differ. A failure prints its mode and seed, and
the messages of two failures. `probe_random_flows.py MODE SEED TIMES` runs that workflow alone until
it differs, at most TIMES times, and prints what each message changed.

    PYTHON=.venv/bin/python python audit/evaluations/probe_random_flows.py
"""

from __future__ import annotations

import collections
import logging
import multiprocessing
import os
import random
import sys
import tempfile
import time
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))
logging.disable(logging.CRITICAL)

from _random_engine import (  # noqa: E402
    FLOWS,
    HAPPENED,
    NOTES,
    RUNS,
    Died,
    ShuffledQueue,
    begin,
    mortal,
    processor,
    put_away,
    recorded,
    register,
    replayed,
    status_at_the_end,
    traced,
    waited,
)
from _random_flows import (  # noqa: E402
    ABSENT,
    DONE,
    HALTS,
    Fate,
    Node,
    behind_a_failure,
    carries,
    collected,
    expected,
    halted,
    spec,
)
from _random_operator import LATE_SIGNALS, Operator  # noqa: E402

from stabilize import QueueProcessor, SqliteWorkflowStore, Workflow  # noqa: E402
from stabilize.queue.messages import CompleteWorkflow  # noqa: E402
from stabilize.recovery import recover_on_startup  # noqa: E402

LIMIT_S = float(os.environ.get("LIMIT_S", "60"))
ENOUGH = 10
MUST_HAPPEN = {
    "order": ["with events", "reduced values"],
    "crash": ["restarts"],
    "stale": ["repeated deliveries"],
    "pause": ["pauses", "late signals"],
    "cancel": ["cancellations"],
    "stop": ["canceled regions", "late signals"],
    "grow": ["added instances"],
    "restart": ["restarts on the way", "restarts after the end"],
    "lost": ["lost messages", "sweeps that pushed", "pauses", "cancellations", "canceled regions", "added instances"],
    "swept": ["sweeps", "further completions", "pauses", "cancellations", "canceled regions", "added instances"],
}
KINDS = ("loop", "stop", "pause", "cancel", "grow", "restart", "order")
PUSHED = {"recovered", "partial", "dead_letter_stale"}
FEATURES = ("split", "disabled", "mutex", "slot", "group", "milestone", "before", "after", "jump", "region", "grows")
ERRORS: list[str] = []
Result = tuple[str, int, list[str], "collections.Counter[str]", list[str]]


def kind_of(mode: str, seed: int) -> str:
    """The mode that gives the workflow of a seed its shape and its operator."""
    return KINDS[seed % len(KINDS)] if mode in ("lost", "swept") else mode


def drawn(mode: str, seed: int) -> dict[str, Node]:
    """The workflow of a seed in a mode."""
    if mode in ("lost", "swept"):
        return drawn(kind_of(mode, seed), seed // len(KINDS))
    if mode == "threads":
        return spec(seed, loops=seed % 4 == 0, stops=seed % 4 == 1, grows=seed % 4 == 2)
    recovers = mode in ("crash", "stale")
    nodes = spec(
        seed,
        loops=mode == "loop"
        or (mode in ("pause", "cancel") and seed % 3 == 0)
        or (recovers and seed % 3 == 0)
        or (mode == "stop" and seed % 4 == 3),
        stops=mode == "stop" or (recovers and seed % 3 == 1) or (mode == "grow" and seed % 3 == 0),
        grows=mode == "grow" or (recovers and seed % 6 == 2),
    )
    if mode == "restart":
        for node in nodes.values():
            node.body = "poll" if node.body == "signal" else node.body
    return nodes


def judge_canceled(workflow: Workflow) -> list[str]:
    left = [f"{s.ref_id} is {s.status.name}" for s in workflow.stages if not s.status.is_complete]
    return [f"canceled, and {', '.join(left)}"] if left else []


def judge(
    workflow: Workflow,
    nodes: dict[str, Node],
    exact: bool,
    extra: int = 0,
    restarted: collections.Counter[str] | None = None,
    won_before: bool = False,
) -> list[str]:
    """The differences between what the workflow came to and what the model expects of it."""
    if workflow.status.name == "CANCELED" and workflow.is_canceled:
        return judge_canceled(workflow)
    top = {s.ref_id: s for s in workflow.stages if s.parent_stage_id is None}
    seen = dict.fromkeys(nodes, ABSENT) | {ref: status_at_the_end(workflow, s) for ref, s in top.items()}
    fates = expected(nodes, seen)
    ran = collections.Counter(ref for ref, _keys in RUNS[workflow.id])
    fates["s0"].low += extra
    for ref, times in (restarted or {}).items():
        fates[ref].high += times * fates[ref].high
        for other in nodes.values():
            if ref not in other.needs or not carries(nodes, fates, ref, other.ref):
                fates[other.ref].sees -= {ref}
    wrong = [f"{ref} is not a stage of this workflow" for ref in sorted(set(top) - set(nodes))]
    failed = any("TERMINAL" in f.status for f in fates.values())
    want = _ends(nodes, seen, fates)
    if failed:
        want = ["TERMINAL", "CANCELED"] if restarted else ["TERMINAL"]
    if workflow.status.name not in want:
        wrong.append(f"workflow is {workflow.status.name}, not {'/'.join(want)}")
    open_stages = [s.ref_id for s in workflow.stages if s.status.name in ("RUNNING", "SUSPENDED", "PAUSED", "BUFFERED")]
    if open_stages:
        wrong.append(f"left open: {open_stages}")
    stuck = halted(nodes, fates, won_before) if failed else set()
    if not any("TERMINAL" in fates[ref].status for ref in restarted or ()):
        gated = [n.ref for n in nodes.values() if seen[n.ref] == "SKIPPED" and behind_a_failure(nodes, seen, fates, n)]
        early = [ref for ref in gated if not nodes[ref].disabled and not fates[ref].pruned]
        wrong += [f"{ref} was skipped, and its milestone waits for a stage that failed" for ref in early]
    ran_in_an_earlier_pass = any(n.jump for n in nodes.values()) and any(n.region for n in nodes.values())
    for ref, fate in fates.items():
        if failed:
            if ref in stuck and ran[ref] and not ran_in_an_earlier_pass:
                wrong.append(f"{ref} ran {ran[ref]} times behind a stage that failed")
            if exact and ran[ref] > fate.high:
                wrong.append(f"{ref} ran {ran[ref]} times, at most {fate.high}")
            continue
        if seen[ref] not in fate.status:
            wrong.append(f"{ref} is {seen[ref]}, not {'/'.join(sorted(fate.status))}")
        if ran[ref] < fate.low or (exact and ran[ref] > fate.high) or (not fate.high and ran[ref]):
            wrong.append(f"{ref} ran {ran[ref]} times, not {fate.low} to {fate.high}")
        wrong += _inputs(workflow.id, nodes[ref], fate) + _children(ran, nodes[ref], fate, exact)
        if nodes[ref].reduces and nodes[ref].join in ("AND", "OR") and not restarted:
            wrong += _notes(workflow.id, nodes, fates, ref)
    wrong += _winners(nodes, seen, fates) if not failed else []
    return wrong


def _ends(nodes: dict[str, Node], seen: dict[str, str], fates: dict[str, Fate]) -> list[str]:
    """How a workflow without a TERMINAL stage ends. A stage that never starts can be canceled after the end."""
    canceled = [ref for ref, fate in fates.items() if "CANCELED" in fate.status]
    if not canceled:
        return ["SUCCEEDED"]
    ran = {ref: replace(node, body="ok") if ref in canceled else node for ref, node in nodes.items()}
    without = expected(ran, {ref: status for ref, status in seen.items() if status != "CANCELED"})
    if all(without[ref].status == {"NOT_STARTED"} for ref in canceled):
        return ["CANCELED", "SUCCEEDED"]
    waited = [ref for ref in nodes if seen[ref] == "NOT_STARTED" and without[ref].status != {"NOT_STARTED"}]
    followed = {need for node in nodes.values() for need in node.needs}
    came_through = any(seen[ref] in ("SUCCEEDED", "FAILED_CONTINUE") for ref in nodes if ref not in followed)
    HAPPENED["regions beside the rest"] += not waited and came_through
    return ["SUCCEEDED"] if not waited and came_through else ["CANCELED"]


def _inputs(flow: str, node: Node, fate: Fate) -> list[str]:
    missing = [sorted(fate.sees - keys) for ref, keys in RUNS[flow] if ref == node.ref and fate.sees - keys]
    return [f"{node.ref} did not receive the outputs of {missing[0]}"] if missing else []


def _notes(flow: str, nodes: dict[str, Node], fates: dict[str, Fate], ref: str) -> list[str]:
    """Whether the reducer of a stage that waits for all its branches gave each value it has to give, once."""
    if any(node.jump or node.role for node in nodes.values()):
        return []
    want = collected(nodes, fates, ref)
    if want is None:
        return []
    got = [sorted(notes) for one, notes in NOTES[flow] if one == ref]
    HAPPENED["reduced values"] += len(got) * len(want)
    wrong = [notes for notes in got if notes != want]
    return [f"the reducer of {ref} gave {wrong[0]}, not {want}"] if wrong else []


def _children(ran: collections.Counter[str], node: Node, fate: Fate, exact: bool) -> list[str]:
    wrong = []
    once = 1 if ran[node.ref] and not fate.status & HALTS else 0
    for place, count, least in (("before", node.before, ran[node.ref] if exact else once), ("after", node.after, once)):
        for i in range(count):
            runs = ran[f"{node.ref}.{place}{i}"]
            if runs < least or (exact and runs > fate.high):
                wrong.append(f"{node.ref}.{place}{i} ran {runs} times, {node.ref} {ran[node.ref]} times")
    return wrong


def _winners(nodes: dict[str, Node], seen: dict[str, str], fates: dict[str, Fate]) -> list[str]:
    members = [n for n in nodes.values() if n.group]
    if not members:
        return []
    alive = [
        n
        for n in members
        if not n.disabled and any(carries(nodes, fates, u, n.ref) for u in n.needs)
    ] or [n for n in members if not n.disabled and not n.needs]
    won = [n.ref for n in members if seen[n.ref] in DONE - {"SKIPPED"}]
    gated = any(n.milestone or fates[n.ref].status & HALTS for n in members)
    if len(won) > 1 or (alive and not won and not gated):
        return [f"the choice between {[n.ref for n in alive]} was won by {won}"]
    return []


def alone(mode: str, seed: int, extra: int = 0, deep: bool = False) -> tuple[list[str], list[str]]:
    """The differences of one workflow, and the messages it handled."""
    trace: list[str] = []
    nodes = drawn(mode, seed)
    kind = kind_of(mode, seed)
    rng = random.Random(seed * 7919 + 1)
    lock = {"crash": 0.15, "stale": 0.01}.get(mode, 60.0)
    patience = int(50 + 500 * min(lock, 0.5))
    with tempfile.TemporaryDirectory(dir="/dev/shm" if os.path.isdir("/dev/shm") else None) as folder:
        url = f"sqlite:///{folder}/flow.db"

        def opened(create: bool) -> tuple[Any, Any, QueueProcessor, Any]:
            store = SqliteWorkflowStore(url, create_tables=create)
            events = recorded(url, seed % 5 < 2, create)
            queue = ShuffledQueue(
                url, table_name="queue_messages", lock_duration=timedelta(seconds=lock), max_attempts=200
            )
            queue.rng, queue.width, queue.slow = rng, rng.randint(1, 4), 0.2 if mode == "stale" else 0.0
            queue.loses, queue.lost = 0.08 if mode == "lost" else 0.0, []
            return store, queue, processor(store, queue), events

        store, queue, engine, events = opened(True)
        flow = begin(store, queue, nodes, f"{mode}-{seed}", signals=kind not in LATE_SIGNALS)
        chance = 0.03 if mode == "crash" else 0.0
        mortal(store, rng, chance)
        traced(engine, store, flow, trace.append, deep)
        operator = Operator(kind, rng, flow)
        ends = time.monotonic() + LIMIT_S
        idle = pushes = 0

        def swept() -> bool:
            pushed = any(result.status in PUSHED for result in recover_on_startup(store, queue))
            HAPPENED["sweeps that pushed"] += pushed
            if pushed:
                trace.append(f"-- a sweep pushed messages; lost so far: {queue.lost}")
            return pushed

        while time.monotonic() < ends:
            operator.before_a_message(store, queue)
            if mode == "lost" and rng.random() < 0.05:
                pushes += swept()
            if mode == "swept" and rng.random() < 0.3:
                HAPPENED["sweeps"] += 1
                pushes += swept()
            if mode == "swept" and rng.random() < 0.15 and queue.size() > 0:
                HAPPENED["further completions"] += 1
                queue.push(CompleteWorkflow(execution_type="PIPELINE", execution_id=flow))
            try:
                worked = engine.process_one()
            except Died:
                HAPPENED["restarts"] += 1
                put_away(engine, queue, store)
                store, queue, engine, events = opened(False)
                recover_on_startup(store, queue)
                mortal(store, rng, chance)
                trace.append("-- the process started again")
                traced(engine, store, flow, trace.append, deep)
                continue
            except Exception as error:
                ERRORS.append(f"{type(error).__name__}: {error}")
                idle = 0
                continue
            idle = 0 if worked or (queue.next_ready_in() or 0.0) > 0.0 else idle + 1
            if worked:
                continue
            if mode == "lost" and queue.size() == 0 and swept():
                pushes += 1
                continue
            if store.retrieve(flow).status.is_complete:
                if (queue.size() == 0 or idle > patience) and not operator.at_the_end(store, queue):
                    break
            elif queue.size() == 0 and operator.is_done(store, queue):
                break
            time.sleep(0.004)
        HAPPENED.update(operator.done)
        exact = mode not in ("crash", "stale")
        ended = store.retrieve(flow)
        wrong = judge(ended, nodes, exact, extra, operator.restarted, operator.won_before)
        if pushes > len(queue.lost):
            wrong.append(f"{pushes} sweeps pushed messages, and {len(queue.lost)} were lost")
        wrong += waited(flow)
        wrong += replayed(events, ended) if events else []
        wrong += [f"{d.message_type}: {' / '.join(d.reasons)}" for d in engine.delivery_defects]
        left = queue.size()
        if left:
            wrong.insert(0, f"{left} messages left in the queue after {time.monotonic() - ends + LIMIT_S:.0f} s")
        put_away(engine, queue, store)
        return wrong, trace


class Tally(logging.Handler):
    """Counts the warnings and errors the engine logs, by their text without the values."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.count: collections.Counter[str] = collections.Counter()

    def emit(self, record: logging.LogRecord) -> None:
        kind = record.exc_info[0].__name__ if record.exc_info and record.exc_info[0] else ""
        self.count[f"{record.levelname} {record.name}: {str(record.msg)[:120]} {kind}"] += 1


def settle(store: Any, flows: list[str]) -> None:
    """Wait until every workflow has completed, or until none of them has moved for LIMIT_S seconds."""
    waiting, seen, moved = set(flows), {}, time.monotonic()
    while waiting and time.monotonic() - moved < LIMIT_S:
        time.sleep(0.5)
        for flow in list(waiting):
            workflow = store.retrieve(flow)
            state = ([(s.id, s.status, s.version) for s in workflow.stages], len(RUNS[flow]))
            if seen.get(flow) != state:
                seen[flow], moved = state, time.monotonic()
            if workflow.status.is_complete:
                waiting.discard(flow)


def together(seeds: list[int]) -> list[Result]:
    from _backends import dedicated_dsn

    from stabilize import PostgresQueue, PostgresWorkflowStore
    from stabilize.cli.commands import mg_up
    from stabilize.events import PostgresEventStore, configure_event_recorder, reset_event_recorder

    dsn = dedicated_dsn(os.environ["STABILIZE_PROBE_DSN"], "random_flows")
    mg_up(dsn)
    store = PostgresWorkflowStore(dsn)
    events = PostgresEventStore(dsn)
    configure_event_recorder(events, publish_to_bus=False)
    queues = [PostgresQueue(dsn, table_name="queue_messages") for _ in range(3)]
    engines = [processor(store, queue) for queue in queues]
    found = []
    tally = Tally()
    logging.disable(logging.INFO)
    logging.getLogger().handlers[:] = [tally]
    begun = time.monotonic()
    try:
        for engine in engines:
            engine.start()
        for start in range(0, len(seeds), 25):
            batch = seeds[start : start + 25]
            flows = {s: begin(store, queues[0], drawn("threads", s), f"threads-{s}") for s in batch}
            settle(store, list(flows.values()))
            for s in batch:
                ended = store.retrieve(flows[s])
                wrong = judge(ended, FLOWS[flows[s]], exact=True) + replayed(events, ended)
                if wrong:
                    found.append(("threads", s, wrong, collections.Counter(), []))
            if len(found) >= ENOUGH:
                break
        print(f"  threads: {start + len(batch)} workflows in {time.monotonic() - begun:.0f} s")
        if found:
            print(f"  threads: {queues[0].size()} messages queued; the engine logged {tally.count.most_common(8)}")
    finally:
        logging.disable(logging.CRITICAL)
        for engine in engines:
            engine.stop()
        for queue in queues:
            queue.close()
        store.close()
        events.close()
        reset_event_recorder()
    return found


def _one(job: tuple[str, int]) -> Result:
    mode, seed = job
    HAPPENED.clear()
    try:
        wrong, trace = alone(mode, seed)
    except Exception as error:
        wrong, trace = [f"probe error {type(error).__name__}: {error}"], []
    return mode, seed, wrong, HAPPENED.copy(), trace if wrong else []


def again(mode: str, seed: int, times: int) -> None:
    """Run one workflow until it differs, and print what each message of that run changed."""
    for node in drawn(mode, seed).values():
        print(node)
    for attempt in range(1, times + 1):
        wrong, trace = alone(mode, seed, deep=True)
        if wrong or attempt == times:
            print("\n".join(trace))
            print(f"run {attempt} of {times}: {wrong or 'as expected'}")
            return


def features(mode: str, seed: int) -> set[str]:
    nodes = drawn(mode, seed).values()
    names = {n.join for n in nodes} | {n.body for n in nodes} | {n.claim for n in nodes if n.group}
    if sum(bool(n.milestone) for n in nodes) > 1:
        names.add("gates")
    if any(n.jump for n in nodes) and any(n.region for n in nodes):
        names.add("jump+region")
    return names | {name for name in FEATURES if any(getattr(n, name) for n in nodes)}


def chosen(mode: str, first: int, amount: int, wanted: set[str]) -> list[int]:
    """The first *amount* seeds from *first* on whose workflow has every wanted feature, and how often each occurs."""
    count: collections.Counter[str] = collections.Counter()
    seeds: list[int] = []
    for seed in range(first, first + amount * (1000 if wanted else 1)):
        names = features(mode, seed)
        if wanted <= names:
            seeds.append(seed)
            count.update(names)
        if len(seeds) == amount:
            break
    print(f"  {mode}: seeds {seeds[:1]} to {seeds[-1:]}, " + " ".join(f"{n}={count[n]}" for n in sorted(count)))
    return seeds


def main() -> int:
    register()
    if len(sys.argv) > 2:
        again(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) > 3 else 1)
        print(dict(HAPPENED))
        print(f"{len(ERRORS)} handler errors: {collections.Counter(ERRORS).most_common(3)}")
        return 0
    amount, first = int(os.environ.get("FLOWS", "150")), int(os.environ.get("FIRST", "1"))
    modes = os.environ.get("MODES", "order loop pause cancel stop grow restart crash stale lost threads").split()
    refuted = (alone("order", seed, extra=1)[0] for seed in range(first, first + 20))
    control = next((differences for differences in refuted if differences), [])
    print(f"[PASS] CONTROL refuted: {control[0]}" if control else "[FAIL] CONTROL the comparison sees nothing")
    seeds = {mode: chosen(mode, first, amount, set(os.environ.get("WITH", "").split())) for mode in modes}
    bad = 0 if control else 1
    results = []
    for mode in modes:
        if mode == "threads":
            continue
        with multiprocessing.Pool(int(os.environ.get("JOBS", "4")), register) as pool:
            differ = 0
            for result in pool.imap_unordered(_one, [(mode, seed) for seed in seeds[mode]]):
                results.append(result)
                differ += bool(result[2])
                if differ >= ENOUGH:
                    pool.terminate()
                    break
    if "threads" in modes and os.environ.get("STABILIZE_PROBE_DSN"):
        recorded_all = collections.Counter({"with events": len(seeds["threads"])})
        results += [("threads", 0, [], recorded_all, []), *together(seeds["threads"])]
    for mode in modes:
        ran = [r for r in results if r[0] == mode]
        wrong = [r for r in ran if r[2]]
        bad += len(wrong)
        if not ran:
            print(f"[SKIP] {mode}: needs STABILIZE_PROBE_DSN")
            continue
        happened: collections.Counter[str] = sum((r[3] for r in ran), collections.Counter())
        idle = [w for w in MUST_HAPPEN.get(mode, []) if not happened[w]] + ([] if seeds[mode] else ["workflows"])
        bad += len(idle)
        verdict = "[FAIL]" if wrong or idle else "[PASS]"
        checked = len(seeds[mode]) if mode == "threads" else len(ran)
        print(f"{verdict} {mode} {len(wrong)} of {checked} workflows differ; {dict(happened)}")
        wrong.sort(key=lambda r: r[1])
        for _mode, seed, differences, _happened, _trace in wrong[:25]:
            print(f"    seed {seed}: {'; '.join(differences[:4])}")
        for _mode, seed, _differences, _happened, trace in wrong[: 0 if mode == "threads" else 2]:
            print("\n        ".join([f"    seed {seed} handled:", *trace[-150:]]))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
