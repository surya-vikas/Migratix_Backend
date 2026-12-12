# Security, reliability, and robustness audit

Audit date **8 December 2026**. Scope includes the FastAPI routes, SQLite repositories, static analyzer and generator, local Spark worker, frontend and Vite proxy, and the benchmark and release tools.

## Findings and fixes

| Area | Finding and resolution |
| --- | --- |
| Uploaded Python | API uploads are bounded UTF-8 text. The parser uses the AST and the generator uses supported expressions and mappings. The execution path checks the source against the pinned regional sales fixture and checks executable job and ZIP members against the registered candidate. The worker runs freshly generated trusted scripts. The submitted source and downloaded ZIP are treated as data. The benchmark CLI checks fixture bytes against their registered digest immediately before use. |
| Path containment | Workspace reads could follow linked upload, artifact, or report paths. The app now validates path components, rejects symlinks and junctions beneath managed roots, checks artifact filenames against the job manifest and allowed layout, and serves bounded validated bytes. Benchmark and release tools enforce containment on evidence filenames. |
| Shell execution | Uploaded BashOperator snippets remain restricted to the static echo, true, and pwd subset and map to Python. The verifier starts a fixed Python process with an argument vector. The Spark launcher runs with fixed local settings. |
| Credential exposure | The app rejects recognizable credential patterns at intake and screens generated contents. Migration generation no longer reads configured credential values from the environment. The worker builds a private runtime environment with the configured Java location. API responses use cache prevention and content-type sniffing protection. |
| Request and upload validation | The API checks body sizes before parsing, including bodies without Content-Length. Non-upload POST bodies are limited to 32 KiB. Multipart uploads have a 1 MiB plus 32 KiB transport limit, with separate one-DAG, four-sidecar, 256 KiB per-file, and 1 MiB bundle limits. A 15-second body deadline bounds partial requests. Malformed multipart requests return controlled client errors. |
| Local authorization | CORS previously controlled browser response visibility by itself. The API now rejects non-loopback peers, non-local Host headers, and untrusted browser origins before routing. Vite's development and preview proxies require loopback peers. Explicit API destinations must be loopback HTTP origins. The startup command disables forwarded headers. |
| Failure handling | Linked, oversized, missing, or invalid artifacts and reports return controlled errors. Corrupt verification records are skipped in history and counted in a structured warning. The worker report must match the requested identity before it can be used. Error responses omit uploaded code and worker output. |
| Resource bounds | The app admits at most 16 concurrent requests per process. Retry counts and Spark admission are bounded. The verifier limits its parent-side wait to 240 seconds, uses a 512 MiB local Spark driver configuration, and bounds generated artifacts and verification reports. The parser retains its byte, AST complexity, dependency expansion, and analysis limits. |
| Temporary cleanup | Worker scratch, home, Spark working files, and Java temporary storage are under one parent-managed scratch directory. The parent kills the worker process group after a timeout or worker exit and removes scratch files. A failed report publish removes its reserved directory on a best-effort basis. |
| Migration status | Interrupted generation is marked failed after 30 minutes. Late completion cannot publish to a job already marked failed. Orchestration claims queued runs atomically and only a running run may write final state or activate a verified candidate. Approval requires matching comparison evidence, intact package data, and the expected incumbent. |

## Validation

The security regression suite covers loopback and origin handling, body limits, malformed uploads, credential-like input, linked files, corrupt history, killed workers and scratch cleanup, report publication failures, terminal state, and benchmark evidence containment. The existing suites cover non-execution of uploaded files, pinned-candidate checks, dependency and expression mapping, real local Spark comparisons, and stale or tampered replacement approvals.

- The full backend and environment suite passed **147 tests** and the Python dependency consistency check passed. The frontend passed **6 tests**, lint, TypeScript and Vite build, and the formatting check.
- A live request through Vite returned HTTP 403 for an unapproved origin. The same running app accepted the registered candidate, produced three matching rows per side in local Spark, and returned the downloadable report with cache and content-type protections.
- The credential scan found zero pattern matches in 164 shareable text files and 51 local generated scripts and report or configuration files. The audit also revalidated the 42 historical Phase 8 archives and 200 archive members. Ignored credential configuration and raw database contents were outside the scan.

The npm registry reported zero advisories for the checked lockfile. OSV returned no advisories for the nine installed direct Python requirements queried by name and version. Transitive Python packages were outside the advisory query. These checks reflect advisory responses on the audit date.

## Remaining limitations

- This is a trusted single-user application. Loopback checks and browser-origin validation limit access from other hosts and websites. Other software running under the same account can access the workspace, call the local API, and change trusted runtime files. The app has no per-user authentication or public deployment support.
- The Spark worker runs under the application user's OS permissions. The process group, private runtime directories, pinned source, and allowlisted execution are application controls. A separate OS account or container with filesystem, network, and OS resource limits would provide a stronger isolation boundary.
- Request and execution limits are per process. Run the documented single server worker. The app does not impose a total workspace disk quota or retention schedule, and historical reporting still reads stored report summaries. Abrupt host or server termination can leave scratch directories or subprocesses for operator cleanup.
- Credential detection is pattern-based. Keep real secrets outside uploads and generated artifacts. Existing workspace permissions, the installed Python and Java runtimes, and the repository remain operator trust boundaries.
- The Phase 8 benchmark is historical evidence with its own source fingerprints. The audit changed the current source. Generate separate benchmark evidence before checking that it matches this version.
