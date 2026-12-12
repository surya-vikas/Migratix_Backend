# System architecture

```mermaid
flowchart LR
    UI["React dashboard"] <-->|"JSON API and downloads"| API["FastAPI"]
    API --> Static["Airflow and PySpark AST analysis"]
    Static --> IR["Validated workflow IR v1"]
    IR --> Generator["Deterministic Jobs 2.2 generator"]
    Generator --> Files["Local source bundles, job ZIPs and reports"]
    API <--> DB[("SQLite job and run metadata")]
    API --> Orchestrator["Bounded orchestration and approval"]
    Orchestrator --> Static
    Orchestrator --> Generator
    Orchestrator --> Worker["Registered local Spark executor"]
    Files -->|"Recognized package and pinned source"| Worker
    Worker --> Compare["Schema and row-multiset comparison"]
    Compare --> Evidence["Verification evidence and recommendations"]
    Evidence --> DB
    Evidence --> Files
    Files --> API
```

## Contracts and storage

| Component | Contract |
| --- | --- |
| Source analysis | Inspects bounded UTF-8 Python through ASTs. Emits DAG metadata, task relationships, transformation observations, and diagnostics with source locations. |
| Intermediate representation | Versioned Pydantic graph of task execution modes, dataset lineage, operation expressions, input and output types, references, and unsupported features. |
| Target generation | Writes Jobs API 2.2 configuration, PySpark scripts, a mapping summary, and a dedicated ZIP. Blocking tasks have explicit review placeholders and keep graph links. |
| Semantic verification | Runs a pinned regional sales source and recognized candidate locally. Compares output sets, schemas and record multiplicities on controlled inputs, with explicit ordering evidence when required. |
| Orchestration and reporting | Stores timed stages, attempts, mismatch findings, confidence factors, and approval state. The consolidated report links the latest comparison with the generated package and source metadata. |
| Storage | SQLite holds job, source, and orchestration metadata. Source bundles, generated artifacts, and comparison reports live under the configured local data directory. |

The local worker has a bounded invocation and receives a limited runtime environment. The benchmark is a separate CLI using checked-in fixtures and hashes. The application continues to restrict uploaded code to static analysis and exposes no arbitrary benchmark execution endpoint. An approved replacement updates a local pointer. Deployment to a Databricks workspace is outside this project.
