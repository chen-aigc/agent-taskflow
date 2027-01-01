# taskflow

A single-machine, file-persisted durable task runtime for Python. Define steps in Python; run them through a replaceable execution layer (Python functions, built-in Go jobs, or native C++/CUDA/GPU workers). The core uses only the Python standard library and needs no database, message queue, or web server.

- Version: `0.16.x` (this checkout)
- Python: `>= 3.9`
- License: MIT
- Verification record: [docs/verification.md](docs/verification.md)
- 中文主文档：[README.md](README.md)

## Why it exists

Ordinary scripts lose progress when they crash, rerun expensive calls after a restart, and have no cheap way to pause for human approval or stop when an LLM budget is exhausted. taskflow adds durable execution semantics on top of plain Python steps:

- **DAG steps**: `Step(name, fn, needs=[...])`, conditional `Step(when=...)`, runtime fan-out `Step(fanout=...)`, nested workflows `Step(subflow=...)`
- **Idempotency**: each step has an input/version key; completed steps are skipped after a crash or rerun
- **Persistence**: atomic `state.json` + append-only `steps.jsonl` journal, with backup recovery and journal replay
- **Retries / fallback**: per-step retries with backoff/jitter and fallback functions
- **Human-in-the-loop**: a step returns `WAITING`; approve/reject from Python or CLI, optionally replacing the approved step's result (`approve(..., data=...)`) with an audit trail
- **Budgets**: task-level and per-step `token_budget` / `cost_budget_si`
- **Replaceable executors**: Go scheduler with native built-in jobs; daemon worker pool with idle reaping, process-tree cleanup, streaming `progress` / `heartbeat` / `partial` events; automatic runtime fallback to the pure-Python scheduler if the Go process dies
- **Runtime scaling**: `GoScheduler.resize(n)` / `PyScheduler.resize(n)` (1..1024) adjust worker count without restarting the scheduler
- **Optional process isolation**: `Step(..., process=True)` runs a plain Python step in a child process so timeout / task deadline / `.cancel` kill the process tree; the callable must be picklable (module-level function)
- **CLI approval webhook**: `approve`/`reject` accept `--notify-url` / `--notify-timeout` to POST approval events (failures only warn on stderr)
- **Observability & notification**: events, trace, `metrics()`, Prometheus text export, CLI metrics, and webhook notifications for wait/approve/reject events
- **Local-first cache**: JSONL action cache with TTL/LRU/FIFO/size limits and `cache-prune`

Optional GPU/native computation (C++ worker, CuPy, PyTorch CUDA, CUDA C++ reference worker) is not required by the core.

## Install (from checkout)

```bash
pip install -e .
```

Optional Go scheduler and C++ reference worker:

```bash
sh hybrid/build.sh            # Linux / macOS / MSYS
powershell -ExecutionPolicy Bypass -File hybrid\build.ps1   # Windows
```

Go `>= 1.21` is only needed to build the Go scheduler. Job steps still work without Go through the automatic `PyScheduler` fallback.

## Quick start

```python
from taskflow import Runner, Step, StepResult, WAITING

def plan(payload):
    return StepResult(data={"outline": "..."}, tokens=800, cost_si=2000, source="llm")

def review(payload):
    if not payload.get("approved"):
        return WAITING
    return StepResult(data={"ok": True}, source="manual")

steps = [
    Step("plan", plan, needs=[], retries=2, cache=True),
    Step("review", review, needs=["plan"]),
]

r = Runner(steps, "runs/task-1", cache_dir="runs/task-1/cache.jsonl",
           token_budget=50_000, cost_budget_si=200_000)
st = r.run()             # waiting on review
print(st.status, st.waiting_step)

r.approve("looks good", by="alice")
# Or replace the step result during approval:
# r.approve("edited", by="alice", data={"ok": True, "text": "edited"})
st = r.run()             # done
print(r.result_of("review"))
```

CLI after a run:

```bash
python -m taskflow inspect runs/task-1 --json
python -m taskflow metrics runs/task-1 --format prometheus
python -m taskflow metrics runs/task-1 --format prometheus --out metrics.prom
python -m taskflow events runs/task-1 --tail 20
python -m taskflow approve runs/task-1 --note "ok" --by alice
```

More runnable walkthroughs: [docs/quickstart.md](docs/quickstart.md) (Chinese) and [docs/recipes.md](docs/recipes.md) (Chinese templates: LLM task with budget/approval, batch files with fan-out, subflow + webhook + metrics, Go jobs).

## What this is not

- Not a workflow platform: no web UI, visual editor, multi-tenant auth, distributed workers, or HA scheduler.
- Not a sandbox: workdir state, approvals, and cache are unsigned; workers are trusted code. Run only in private workdirs and with trusted workers. See [docs/security.md](docs/security.md).
- Not a 24/7 service: scheduling/cron is up to your script or OS. See [docs/design.md](docs/design.md) for scope and tradeoffs.

## Documentation

Most detailed docs are currently in Chinese. Start with:

| Doc | Content |
|---|---|
| [docs/quickstart.md](docs/quickstart.md) | 5-minute walkthrough (install → approval → edit result → metrics) |
| [docs/recipes.md](docs/recipes.md) | Copyable scenario templates |
| [docs/api-reference.md](docs/api-reference.md) | `Step` / `Runner` / `GoScheduler` / `PyScheduler` / CLI |
| [docs/architecture.md](docs/architecture.md) | Components, execution modes, keys, state machine, invariants |
| [docs/state-and-recovery.md](docs/state-and-recovery.md) | On-disk formats, recovery, compaction |
| [docs/worker-protocol.md](docs/worker-protocol.md) | oneshot/daemon worker protocol (v2 heartbeat/partial/progress) |
| [docs/compatibility.md](docs/compatibility.md) | Versioning and compatibility policy |
| [CONTRIBUTING.md](CONTRIBUTING.md) | How to contribute and test |
| [SECURITY.md](SECURITY.md) | How to report vulnerabilities and the trust model |

## Development

```bash
pip install -e .[dev]
pytest -q
python scripts/prepush_check.py
```

See [docs/development.md](docs/development.md) for Go/C++ builds, CI details, and release steps.
