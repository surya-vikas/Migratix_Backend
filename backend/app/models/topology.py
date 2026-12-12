from collections import deque
from collections.abc import Iterable


def _cycle(children: dict[str, list[str]]) -> list[str]:
    visited: set[str] = set()
    for start in children:
        if start in visited:
            continue
        trail = [start]
        active = {start: 0}
        stack = [iter(children[start])]
        while stack:
            next_id = next(stack[-1], None)
            if next_id is None:
                last = trail.pop()
                visited.add(last)
                del active[last]
                stack.pop()
            elif next_id in active:
                return trail[active[next_id]:] + [next_id]
            elif next_id not in visited:
                active[next_id] = len(trail)
                trail.append(next_id)
                stack.append(iter(children[next_id]))
    return []


def topological_layers(
    ids: Iterable[str], edges: Iterable[tuple[str, str]],
) -> tuple[list[list[str]], list[str]]:
    children = {node_id: [] for node_id in ids}
    incoming = dict.fromkeys(children, 0)
    for source, target in edges:
        if source not in children or target not in children:
            raise ValueError(f"dependency {source} → {target} references an unknown node")
        children[source].append(target)
        incoming[target] += 1

    ready = deque(node_id for node_id, degree in incoming.items() if degree == 0)
    stages = []
    visited = 0
    while ready:
        stage = list(ready)
        ready.clear()
        stages.append(stage)
        visited += len(stage)
        for node_id in stage:
            for target in children[node_id]:
                incoming[target] -= 1
                if incoming[target] == 0:
                    ready.append(target)
    return ([], _cycle(children)) if visited < len(children) else (stages, [])
