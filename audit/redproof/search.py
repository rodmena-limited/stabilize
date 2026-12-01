"""Which mutant the red-proof search tries next, and against which tests."""

from __future__ import annotations

import json
import random
import threading
from collections import defaultdict
from pathlib import Path

from mutants import Mutant, all_mutants

PER_LINE_CAP = 12
PER_TEST_TRIES = 30
BATCH_CAP = 60
SPECIFIC_BATCH = 50
WEAK_OPERATORS = frozenset({"str-const", "int-const"})


class State:
    def __init__(self, out: Path) -> None:
        self.out = out
        self.lock = threading.RLock()
        self.baseline = json.loads((out / "baseline.json").read_text())
        self.passing = {k for k, v in self.baseline.items() if v["outcome"] == "passed"}
        cmap = json.loads((out / "coverage_map.json").read_text())
        self.line_tests = {k: set(v) & self.passing for k, v in cmap.items()}
        call_file = out / "coverage_call.json"
        in_call = json.loads(call_file.read_text()) if call_file.exists() else {}
        call_tests = {k: set(v) & self.passing for k, v in in_call.items()}
        src_root = out / "ws-0" / "src" / "stabilize"
        by_line: dict[str, list[Mutant]] = defaultdict(list)
        for m in all_mutants(src_root):
            by_line[f"{m.path}:{m.line}"].append(m)
        rng = random.Random(1978)
        self.mutants: dict[str, Mutant] = {}
        self.cover: dict[str, set[str]] = {}
        self.call_cover: dict[str, set[str]] = {}
        for line_key, ms in by_line.items():
            rng.shuffle(ms)
            for m in ms[:PER_LINE_CAP]:
                self.mutants[m.key] = m
                self.cover[m.key] = self.line_tests.get(line_key, set())
                self.call_cover[m.key] = call_tests.get(line_key, set())
        self.proven: dict[str, str] = {}
        self.tries: dict[str, int] = defaultdict(int)
        self.tried: set[str] = set()
        self.in_flight: set[str] = set()
        self.no_candidates: set[str] = set()
        self.file_tries: dict[str, int] = defaultdict(int)
        self.file_proofs: dict[str, int] = defaultdict(int)
        self.broad_results: list[int] = []
        self.file_recent: dict[str, list[int]] = {}
        self._resume()

    def _resume(self) -> None:
        proof = self.out / "proof.tsv"
        if proof.exists():
            for line in proof.read_text().splitlines()[1:]:
                nodeid, mkey = line.split("\t")[:2]
                self.proven[nodeid] = mkey
                self.file_proofs[mkey.split(":", 1)[0]] += 1
        tried = self.out / "tried.tsv"
        if tried.exists():
            for line in tried.read_text().splitlines():
                mkey, *ids = line.split("\t")
                self.tried.add(mkey)
                self.file_tries[mkey.split(":", 1)[0]] += 1
                if len(ids) <= SPECIFIC_BATCH:
                    for t in ids:
                        self.tries[t] += 1

    def active(self) -> set[str]:
        return {t for t in self.passing if t not in self.proven and self.tries[t] < PER_TEST_TRIES}

    def _most_specific(self, target: str) -> tuple[str | None, dict[str, set[str]]]:
        for cover in (self.call_cover, self.cover):
            best_key, best_rank = None, None
            for k, cov in cover.items():
                if k in self.tried or k in self.in_flight or target not in cov:
                    continue
                rank = (self.mutants[k].operator in WEAK_OPERATORS, len(cov), k)
                if best_rank is None or rank < best_rank:
                    best_key, best_rank = k, rank
            if best_key is not None:
                return best_key, cover
        return None, self.cover

    def _broadest(self, act: set[str]) -> str | None:
        best_key, best_score = None, 0.0
        for k, cov in self.cover.items():
            if k in self.tried or k in self.in_flight:
                continue
            recent = self.file_recent.get(self.mutants[k].path)
            weight = 1 + (sum(recent) / len(recent) if recent else 5)
            score = len(cov & act) * weight
            if score > best_score:
                best_key, best_score = k, score
        return best_key

    def _batch(self, key: str, act: set[str], target: str | None, cover: dict[str, set[str]]) -> list[str]:
        ids = sorted(cover[key] & act)
        if len(ids) <= BATCH_CAP:
            return ids
        if target is None:
            return sorted(random.Random(key).sample(ids, BATCH_CAP))
        function = target.split("[", 1)[0]
        file = target.split("::", 1)[0]
        others = [t for t in ids if t != target]
        random.Random(key).shuffle(others)
        others.sort(key=lambda t: (t.split("[", 1)[0] != function, t.split("::", 1)[0] != file))
        return sorted([target, *others[: BATCH_CAP - 1]])

    def pick(self, broad: bool) -> tuple[Mutant, list[str], str | None] | None:
        """A mutant, the tests to run against it and, for a narrow pick, the test it was chosen for."""
        with self.lock:
            target: str | None = None
            key: str | None = None
            cover = self.cover
            while key is None and not broad:
                act = self.active()
                if not act:
                    return None
                target = min(act, key=lambda t: (self.tries[t], t))
                key, cover = self._most_specific(target)
                if key is None:
                    self.no_candidates.add(target)
                    self.tries[target] = PER_TEST_TRIES
            act = self.active()
            if key is None:
                target = None
                cover = self.cover
                key = self._broadest(act) if act else None
            if key is None:
                return None
            if target is not None:
                self.tries[target] += 1
            self.in_flight.add(key)
            return self.mutants[key], self._batch(key, act, target, cover), target

    def record(
        self, m: Mutant, ran: list[str], confirmed: dict[str, str], discarded: bool, target: str | None = None
    ) -> None:
        with self.lock:
            self.in_flight.discard(m.key)
            self.tried.add(m.key)
            self.file_tries[m.path] += 1
            with open(self.out / "tried.tsv", "a") as fh:
                fh.write("\t".join([m.key, *([] if discarded else ran)]) + "\n")
            if discarded:
                return
            if len(ran) <= SPECIFIC_BATCH:
                for t in ran:
                    if t != target:
                        self.tries[t] += 1
            proof = self.out / "proof.tsv"
            new = not proof.exists()
            with open(proof, "a") as fh:
                if new:
                    fh.write("test\tmutant\toperator\treplacement\tfailure\n")
                for t, kind in confirmed.items():
                    if t not in self.proven:
                        self.proven[t] = m.key
                        self.file_proofs[m.path] += 1
                        fh.write(f"{t}\t{m.stable_key}\t{m.operator}\t{m.replacement[:80]}\t{kind}\n")
