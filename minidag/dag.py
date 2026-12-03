import random
from dataclasses import dataclass


@dataclass(frozen=True)
class Dag:
    name: str
    weights: dict[str, int]
    edges: list[tuple[str, str]]  # (parent, child)

    def parents(self, task: str) -> list[str]:
        return [p for p, c in self.edges if c == task]

    def expected_values(self) -> dict[str, int]:
        parents: dict[str, list[str]] = {t: [] for t in self.weights}
        children: dict[str, list[str]] = {t: [] for t in self.weights}
        for p, c in self.edges:
            parents[c].append(p)
            children[p].append(c)
        waiting = {t: len(ps) for t, ps in parents.items()}
        order = [t for t, n in waiting.items() if n == 0]
        values: dict[str, int] = {}
        while order:
            t = order.pop()
            values[t] = self.weights[t] + sum(values[p] for p in parents[t])
            for c in children[t]:
                waiting[c] -= 1
                if waiting[c] == 0:
                    order.append(c)
        if len(values) != len(self.weights):
            raise ValueError("the graph has a cycle")
        return values


def _weights(ids: list[str], seed: int) -> dict[str, int]:
    rng = random.Random(seed)
    return {t: rng.randint(1, 100) for t in ids}


def wide(n: int, seed: int) -> Dag:
    mids = [f"t{i:04d}" for i in range(1, n + 1)]
    weights = _weights(["r", *mids, "s"], seed)
    edges = [("r", t) for t in mids] + [(t, "s") for t in mids]
    return Dag(f"wide-{n}", weights, edges)


def layered(layers: int, width: int, fan_in: int, seed: int) -> Dag:
    ids = [f"L{layer}-{i:02d}" for layer in range(layers) for i in range(width)]
    weights = _weights(ids, seed)
    rng = random.Random(seed + 1)
    edges: list[tuple[str, str]] = []
    for layer in range(1, layers):
        above = [f"L{layer - 1}-{i:02d}" for i in range(width)]
        for i in range(width):
            for p in sorted(rng.sample(above, fan_in)):
                edges.append((p, f"L{layer}-{i:02d}"))
    return Dag(f"layered-{layers}x{width}", weights, edges)


def fan_in(groups: int, width: int, seed: int) -> Dag:
    ids: list[str] = []
    edges: list[tuple[str, str]] = []
    for g in range(groups):
        join = f"g{g:02d}-join"
        for p in range(width):
            parent = f"g{g:02d}-p{p:02d}"
            ids.append(parent)
            edges.append((parent, join))
        ids.append(join)
    return Dag(f"fan-in-{groups}x{width}", _weights(ids, seed), edges)


def chain(n: int, seed: int) -> Dag:
    ids = [f"c{i:04d}" for i in range(n)]
    edges = [(ids[i], ids[i + 1]) for i in range(n - 1)]
    return Dag(f"chain-{n}", _weights(ids, seed), edges)
