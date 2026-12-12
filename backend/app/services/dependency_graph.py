from collections.abc import Iterable

from backend.app.models.topology import topological_layers
from backend.app.schemas.pipeline import Dependency, DependencyGraph, GraphNode, PipelineTask

def build_graph(tasks: Iterable[PipelineTask], edges: Iterable[tuple[str, str]]) -> DependencyGraph:
    nodes = [GraphNode(id=task.id, operator=task.operator, group=task.group) for task in tasks]
    positions = {node.id: index for index, node in enumerate(nodes)}
    pairs = sorted(set(edges), key=lambda pair: (positions[pair[0]], positions[pair[1]]))
    stages, cycle = topological_layers(positions, pairs)
    order = [node_id for stage in stages for node_id in stage]

    mermaid = ["flowchart LR"]
    mermaid.extend(f'    n{positions[node.id]}["{node.id}"]' for node in nodes)
    mermaid.extend(f"    n{positions[source]} --> n{positions[target]}" for source, target in pairs)
    return DependencyGraph(
        nodes=nodes,
        edges=[Dependency(upstream=source, downstream=target) for source, target in pairs],
        execution_order=[] if cycle else order,
        stages=[] if cycle else stages,
        cycle=cycle,
        mermaid="\n".join(mermaid) + "\n",
    )
