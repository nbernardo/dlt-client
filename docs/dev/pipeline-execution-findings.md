# Pipeline execution: five defects found while running locally

Found on 2026-09-12 while getting a SQL-database pipeline to run against a
PostgreSQL source. One misconfigured primary key took several hours to identify,
because four separate defects hid the error and turned a clean failure into a
hang.

Each section below is written to be pasted into its own issue. Line numbers are
against branch `cabenda/infra-as-code`.

None of these are fixed. They are recorded here so they can be triaged.

---

## 1. A failed pipeline spins the backend at 100% CPU forever

**Severity: high** — one bad pipeline makes the backend burn a core indefinitely.
Only a restart clears it.

`backend/src/services/pipeline/DltPipeline.py:525`

```python
while True:
    line = await proc.stdout.readline()
    line = line.decode().strip()
    result = await asyncio.to_thread(DltPipeline._handle_pipeline_trace, line, refs, context, logger)
    if result == False:
        break
```

When the subprocess dies, `readline()` returns `b''` immediately and keeps doing
so. `_handle_pipeline_trace` returns `True` for an empty line
(`DltPipeline.py:290`: `if line == '': return True`), so the loop never breaks.
Each iteration also dispatches an `asyncio.to_thread` call.

Measured: 5.86 s of CPU time per 5 s of wall clock, with no child process alive.

In the UI the run simply never finishes — it looks like a slow pipeline.

**Suggested fix:** break on EOF.

```python
while True:
    raw = await proc.stdout.readline()
    if not raw:                     # EOF: the child has exited
        break
    line = raw.decode().strip()
    ...
```

The exit code should then be checked and surfaced as a failed run.

---

## 2. The subprocess `stderr` is piped and never read

**Severity: high** — this is what makes every pipeline failure undiagnosable.

`backend/src/services/pipeline/DltPipeline.py:518`

```python
proc = await asyncio.create_subprocess_exec(
    'python', ppline_file, stdout=PIPE, stdin=PIPE, stderr=PIPE, env=env_vars)
```

`stderr=PIPE` is allocated but nothing ever drains it. Every traceback the child
writes is discarded. The logs for a failed run end at

```
Before draining process for the sent time to subprocess
```

and give no reason at all.

Reading stderr manually is how the actual cause was finally found:

```
ModuleNotFoundError: No module named 'dlt'
```

There is also a latent deadlock: a child that writes more than the pipe buffer
(~64 KB on Windows) to stderr blocks forever, because nobody is consuming it.

**Suggested fix:** drain stderr concurrently (`asyncio.gather`) and log it with
the run, or use `stderr=asyncio.subprocess.STDOUT` to fold it into the stream
already being read.

---

## 3. The generated pipeline template crashes in its own error handler

**Severity: medium** — turns a clean, reported failure into a hard crash.

Generated file, e.g.
`backend/destinations/pipeline/<namespace>/<pipeline>__toschedule__.py:100-104`
(template lives in the pipeline generator):

```python
try:
    info = pipeline.run(source, write_disposition='merge', )
except Exception as err:
    print('======= Exception while running the pipeline START =======')
    print(f'ACTUAL EXCEPTION IS: {str(err)}')
    print('======= Exception while running the pipeline END =======')

if hasattr(info, 'loads_ids') and info.loads_ids:   # info is unbound here
```

The `except` branch neither re-raises nor returns, so execution falls through to
a line that reads `info` — which was never assigned:

```
UnboundLocalError: cannot access local variable 'info' where it is not
associated with a value
```

The process dies with this secondary error instead of reporting the real one,
and (because of #2) the real one is invisible.

**Suggested fix:** initialise `info = None` before the `try`, and return or
re-raise in the `except` branch after reporting, so the failure reaches the
parent as a proper status.

---

## 4. Pipelines are spawned as `'python'` instead of `sys.executable`

**Severity: high on Windows** — pipelines cannot run at all under a uv-managed
venv. Latent everywhere else.

`backend/src/services/pipeline/DltPipeline.py:518`

```python
proc = await asyncio.create_subprocess_exec('python', ppline_file, ...)
```

The child runs whatever `python` resolves to, which is not necessarily the
interpreter the backend itself is running under.

On Windows this is not fixable from the environment. `.venv\Scripts\python.exe`
created by `uv` is a trampoline that re-execs the base interpreter, so the
backend's real process image lives in the uv python directory. `CreateProcess`
resolves a bare executable name against **the calling process's directory first**,
and only then consults `PATH` — so it finds the base `python.exe` sitting next to
the real image and never reaches `PATH`.

Measured, with `.venv\Scripts` first on `PATH` and `VIRTUAL_ENV` set:

| spawn | child `sys.prefix` | `dlt` importable |
|---|---|---|
| `'python'` | uv base interpreter | **no** |
| `sys.executable` | the venv | **yes** |

Creating the venv with `python -m venv` instead of `uv venv` makes no difference.

**Suggested fix:**

```python
import sys
proc = await asyncio.create_subprocess_exec(sys.executable, ppline_file, ...)
```

This is correct on every platform and removes the dependency on `PATH` and on
venv activation.

---

## 5. All log diagnostic endpoints return HTTP 500

**Severity: low** — the endpoints are simply unusable.

`backend/src/utils/logging/log_storage.py:14`

```python
class DuckDBLogStore:
    def _get_conn(): return DuckdbUtil.get_log_db_instance()
```

Declared with no `self` and no `@staticmethod`, but called as `self._get_conn()`:

```
TypeError: DuckDBLogStore._get_conn() takes 0 positional arguments but 1 was given
```

Affects `/health/pivot`, `/health/stuck`, `/metrics/performance` and
`/metrics/errors` — every one of which would have helped diagnose the hang.
`/logs/<namespace>` is unaffected: it goes through `LoggingService`, which opens
its own connection.

**Suggested fix:** add `@staticmethod`.

---

## How they compounded

The original mistake was small: a pipeline configured with primary keys
`products_id` / `categories_id` against a schema whose columns are `product_id`
/ `category_id`. PostgreSQL reported it precisely, hint included.

That message then had to survive four layers:

1. #3 crashed the template before it could report the failure
2. #2 threw away the stderr where the crash was printed
3. #1 turned the dead child into an infinite loop rather than a failed run
4. #5 broke the endpoints built to diagnose exactly this

Fixing #1 and #2 alone would have reduced this to a one-minute diagnosis.
