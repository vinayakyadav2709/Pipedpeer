"""Case table for the baseline fairness audit (step C1).

Rows check that each Ray/Dask port follows its framework's documented idiom
(docs/benchmarks/baseline-fairness.md) and still prints the original's result
line. Ray and Dask are replaced by in-process stubs that record the calls a
port makes and run the work eagerly, so no cluster is started here; the same
ports against real local clusters are rows of test/ports_test.sh.
"""

import ast
import importlib.util
import io
import math
import os
import re
import socket
import subprocess
import sys
import types
from contextlib import redirect_stdout
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
WORKLOADS = REPO / "docs" / "benchmarks" / "workloads"
BASELINES = WORKLOADS / "baselines"
FAIRNESS_DOC = REPO / "docs" / "benchmarks" / "baseline-fairness.md"

RESULT = re.compile(r"^(SWEEP-OK|POOLMAP-OK) items=(\d+) seconds=[0-9.]+ checksum=([0-9.]+)$", re.M)


# --- stubs ------------------------------------------------------------------


class _Ref:
    def __init__(self, value):
        self.value = value


class FakeRay(types.ModuleType):
    """ray with eager tasks; records every .remote call and ray.put/get."""

    def __init__(self):
        super().__init__("ray")
        self.remote_calls = []  # list of (fn name, args)
        self.puts = []
        self.gets = []
        self.inits = []

    def remote(self, fn):
        stub = self

        class _Remote:
            def remote(self, *args, **kwargs):
                stub.remote_calls.append((fn.__name__, args))
                args = [a.value if isinstance(a, _Ref) else a for a in args]
                return _Ref(fn(*args, **kwargs))

        return _Remote()

    def init(self, **kwargs):
        self.inits.append(kwargs)

    def put(self, value):
        self.puts.append(value)
        return _Ref(value)

    def get(self, refs):
        self.gets.append(refs)
        if isinstance(refs, list):
            return [r.value for r in refs]
        return refs.value


class _Future:
    def __init__(self, value):
        self.value = value


class FakeClient:
    """dask.distributed.Client with eager tasks; records map/scatter calls."""

    log = []

    def __init__(self, address=None, **kwargs):
        FakeClient.log.append(("client", address))

    @staticmethod
    def _val(a):
        return a.value if isinstance(a, _Future) else a

    def scatter(self, data, **kwargs):
        FakeClient.log.append(("scatter", data))
        if isinstance(data, list):
            return [_Future(d) for d in data]
        return _Future(data)

    def map(self, fn, *iterables, **kwargs):
        cols = [list(it) for it in iterables]
        FakeClient.log.append(("map", fn.__name__, cols, kwargs))
        return [
            _Future(fn(*[self._val(a) for a in args], **kwargs))
            for args in zip(*cols)
        ]

    def gather(self, futures):
        return [f.value for f in futures]


def _fake_dask():
    dask = types.ModuleType("dask")
    dist = types.ModuleType("dask.distributed")
    dist.Client = FakeClient
    dask.distributed = dist
    return {"dask": dask, "dask.distributed": dist}


@pytest.fixture
def ray_head(monkeypatch):
    """A listening socket for the ports' fail-fast connect, and a fake ray."""
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    monkeypatch.setenv("RAY_ADDRESS", "127.0.0.1:%d" % srv.getsockname()[1])
    fake = FakeRay()
    util = types.ModuleType("ray.util")
    mp = types.ModuleType("ray.util.multiprocessing")

    class Pool:
        def __init__(self, processes=None):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def map(self, fn, iterable):
            fake.remote_calls.append(("pool.map", (list(iterable),)))
            return [fn(x) for x in fake.remote_calls[-1][1][0]]

    mp.Pool = Pool
    util.multiprocessing = mp
    fake.util = util
    for name, mod in {"ray": fake, "ray.util": util, "ray.util.multiprocessing": mp}.items():
        monkeypatch.setitem(sys.modules, name, mod)
    yield fake
    srv.close()


@pytest.fixture
def dask_client(monkeypatch):
    FakeClient.log = []
    monkeypatch.setenv("DASK_SCHEDULER", "tcp://127.0.0.1:1")
    for name, mod in _fake_dask().items():
        monkeypatch.setitem(sys.modules, name, mod)
    return FakeClient


def _run_port(path, env, monkeypatch):
    """Runs a port's __main__ in-process (stubs in sys.modules); its stdout."""
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    spec = importlib.util.spec_from_file_location("__main__", path)
    mod = importlib.util.module_from_spec(spec)
    buf = io.StringIO()
    saved = sys.modules.get("__main__")
    sys.modules["__main__"] = mod
    try:
        with redirect_stdout(buf):
            spec.loader.exec_module(mod)  # runs the port's __main__ block
    finally:
        sys.modules["__main__"] = saved
    return buf.getvalue()


def _run_original(path, env):
    full = {k: v for k, v in os.environ.items() if not k.startswith("BENCH_")}
    full.update(env)
    r = subprocess.run(
        [sys.executable, str(path)], env=full, capture_output=True, text=True, timeout=300
    )
    assert r.returncode == 0, r.stderr
    return r.stdout


def _line(out):
    m = RESULT.search(out)
    assert m, "no result line in: %r" % out
    return m.group(1), m.group(2), m.group(3)


def _sweep_env(items, task_ms, payload=0):
    return {
        "BENCH_ITEMS": str(items),
        "BENCH_TASK_MS": str(task_ms),
        "BENCH_ITERS_PER_MS": "1",
        "BENCH_PROCS": "2",
        "BENCH_PAYLOAD_BYTES": str(payload),
    }


# --- rows -------------------------------------------------------------------


def test_sweep_ray_batches_2000_items_of_5ms_into_100ms_tasks(ray_head, monkeypatch):
    env = _sweep_env(2000, 5)
    out = _run_port(BASELINES / "sweep_ray.py", env, monkeypatch)
    calls = [a for name, a in ray_head.remote_calls if name == "run_batch"]
    assert len(calls) == 100
    assert all(len(a[0]) == 20 for a in calls)  # 20 x 5 ms = 100 ms per task
    assert len(ray_head.gets) == 1  # one ray.get on the whole list
    assert _line(out) == _line(_run_original(WORKLOADS / "sweep_map.py", env))


def test_sweep_dask_batches_2000_items_of_5ms_into_100ms_tasks(dask_client, monkeypatch):
    env = _sweep_env(2000, 5)
    out = _run_port(BASELINES / "sweep_dask.py", env, monkeypatch)
    maps = [e for e in dask_client.log if e[0] == "map"]
    assert len(maps) == 1
    chunks = maps[0][2][0]
    assert len(chunks) == 100
    assert all(len(dask_client._val(c)) == 20 for c in chunks)
    assert _line(out) == _line(_run_original(WORKLOADS / "sweep_map.py", env))


def test_sweep_ray_payload_each_sent_to_one_task_only(ray_head, monkeypatch):
    # DS-shaped: long tasks (batch 1), a distinct 200 KB payload per item.
    env = _sweep_env(4, 2000, payload=200_000)
    out = _run_port(BASELINES / "sweep_ray.py", env, monkeypatch)
    seen = {}
    for _, args in ray_head.remote_calls:
        for _i, payload in args[0]:
            seen[id(payload)] = seen.get(id(payload), 0) + 1
            assert len(payload) == 200_000
    assert len(seen) == 4 and set(seen.values()) == {1}  # no argument repeated
    assert _line(out) == _line(_run_original(WORKLOADS / "sweep_map.py", env))


def test_sweep_dask_payload_scattered_once_before_map(dask_client, monkeypatch):
    env = _sweep_env(4, 2000, payload=200_000)
    out = _run_port(BASELINES / "sweep_dask.py", env, monkeypatch)
    kinds = [e[0] for e in dask_client.log]
    assert kinds.count("scatter") == 1
    assert kinds.index("scatter") < kinds.index("map")
    (_, _, cols, _) = next(e for e in dask_client.log if e[0] == "map")
    assert all(isinstance(a, _Future) for a in cols[0])  # batches by key: no bytes in the graph
    assert _line(out) == _line(_run_original(WORKLOADS / "sweep_map.py", env))


def test_sweep_dask_without_payload_does_not_scatter(dask_client, monkeypatch):
    env = _sweep_env(8, 1)
    out = _run_port(BASELINES / "sweep_dask.py", env, monkeypatch)
    assert "scatter" not in [e[0] for e in dask_client.log]
    assert _line(out) == _line(_run_original(WORKLOADS / "sweep_map.py", env))


@pytest.mark.parametrize("port", ["w1_ray.py", "w1_ray_pool.py", "w1_dask.py"])
def test_w1_port_at_n1_matches_pool_map(port, ray_head, dask_client, monkeypatch):
    env = {"BENCH_ITEMS": "4", "BENCH_PROCS": "1"}
    out = _run_port(BASELINES / port, env, monkeypatch)
    assert _line(out) == _line(_run_original(WORKLOADS / "pool_map.py", env))


# --- static rows (AST) ------------------------------------------------------


def _tree(name):
    return ast.parse((BASELINES / name).read_text(), name)


def _imports(tree):
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            out.add(node.module or "")
            out |= {"%s.%s" % (node.module, a.name) for a in node.names}
    return out


def _call_lines(tree, pred):
    return sorted(
        n.lineno for n in ast.walk(tree) if isinstance(n, ast.Call) and pred(n)
    )


def _is_call(name):
    def pred(n):
        f = n.func
        return (isinstance(f, ast.Name) and f.id == name) or (
            isinstance(f, ast.Attribute) and f.attr == name
        )

    return pred


def test_w2_dask_keeps_in_ram_pandas_local():
    # Dask DataFrame best practices: "Use pandas" for data that fits in RAM.
    imps = _imports(_tree("w2_dask.py"))
    assert not any(i == "dask.dataframe" or i.startswith("dask.dataframe") for i in imps)
    assert "dask.dataframe" not in imps and "dask" not in imps


@pytest.mark.parametrize("port", ["w2_ray.py", "w3_ray.py"])
def test_ray_joblib_backend_registered_before_use(port):
    t = _tree(port)
    reg = _call_lines(t, _is_call("register_ray"))
    use = _call_lines(
        t,
        lambda n: _is_call("parallel_backend")(n)
        and n.args
        and isinstance(n.args[0], ast.Constant)
        and n.args[0].value == "ray",
    )
    init = _call_lines(t, lambda n: isinstance(n.func, ast.Attribute) and n.func.attr == "init")
    assert reg and use and init
    assert min(init) < min(use) and min(reg) < min(use)


@pytest.mark.parametrize("port", ["w2_dask.py", "w3_dask.py"])
def test_dask_joblib_backend_after_client(port):
    t = _tree(port)
    client = _call_lines(t, _is_call("Client"))
    use = _call_lines(
        t,
        lambda n: _is_call("parallel_backend")(n)
        and n.args
        and isinstance(n.args[0], ast.Constant)
        and n.args[0].value == "dask",
    )
    assert client and use and min(client) < min(use)


RAY_PORTS = sorted(p.name for p in BASELINES.glob("*_ray*.py"))


@pytest.mark.parametrize("port", RAY_PORTS)
def test_ray_get_never_inside_a_loop(port):
    t = _tree(port)
    loops = [n for n in ast.walk(t) if isinstance(n, (ast.For, ast.While, ast.ListComp, ast.GeneratorExp))]
    for loop in loops:
        for n in ast.walk(loop):
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
                if n.func.attr == "get" and isinstance(n.func.value, ast.Name) and n.func.value.id == "ray":
                    # lat_ray measures one round trip per call by design.
                    assert port == "lat_ray.py", "%s:%d ray.get in a loop" % (port, n.lineno)


def test_fairness_doc_lists_every_port_with_a_doc_url():
    text = FAIRNESS_DOC.read_text()
    ports = sorted(
        p.name
        for p in BASELINES.iterdir()
        if p.suffix in (".py", ".sh") and ("_ray" in p.name or "_dask" in p.name)
    )
    missing = [p for p in ports if p not in text]
    assert not missing, missing
    for p in ports:
        header = (BASELINES / p).read_text().split("\nimport", 1)[0]
        assert "https://" in header, "%s cites no docs page" % p
