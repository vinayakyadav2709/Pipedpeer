# Adoption effort: PipedPeer, Ray and Dask on the same machines

What a user must do to run the campaign workloads on a group's machines with
each system: lines of their script to change, commands to type, ports to
open, and what happens to the software environment. Every number below comes
from a command list in this file (with its source line) or from the
changed-line count of `scripts/campaign/port-lines.sh`.

## Summary

| | PipedPeer | Ray | Dask |
|---|---|---|---|
| Script lines changed (code only; W1 / W2 / W3 / sweep) | 0 / 0 / 0 / 0 | 17 / 28 / 16 / 70 | 6 / 23 / 11 / 72 |
| Script lines changed (port-lines.sh, comments included) | 0 / 0 / 0 / 0 | 29 / 61 / 27 / 104 | 20 / 57 / 25 / 109 |
| Commands per machine | 1 | 4 | 4 |
| Commands once per cluster | 1 | 1 | 2 |
| Ports to open | 4 fixed (1 TCP, 3 UDP), opened by `pipedpeer setup` itself | head 6379, 8265, 10001; every node 52365 and random node-manager, object-manager and metrics ports, workers 10002-19999: in practice all TCP between the machines | scheduler 8786 (8787 dashboard); workers and nannies on random ports: in practice all TCP between the machines |
| Same environment needed on every machine | no | yes | yes |
| Script imports a new package | resolved from the imports into the job's Nix closure and shipped to the peers that run it | install it on every machine, or list it in `runtime_env={"pip": [...]}` so every node installs it at job start | install it on every machine, or register a `PipInstall` plugin from the client |
| Time to first result on a fresh machine | pending E5 | pending E5 | pending E5 |

The Ray Pool arm (`baselines/w1_ray_pool.py`, W1 only) changes 9 code lines
(23 with comments).

## Changed lines

Command (reads the repository only):

```
LAB_RESULTS=<dir> scripts/campaign/port-lines.sh
python3 scripts/campaign/port-lines-code.py . <dir>/port-lines.csv
```

`port-lines.sh` counts the lines of `diff -u <original> <port>` that start with
one `+` or `-` (port-lines.sh:47-54), so a port's header comment counts as
changed. `port-lines-code.py` applies the same count after removing comments,
blank lines and the module docstring from both files; the paper uses this
code-only count. PipedPeer runs the original scripts unchanged (port-lines.sh
writes its row as 0, :90).

| Port | Original | port-lines.sh | code only |
|---|---|---|---|
| baselines/w1_ray.py | docs/benchmarks/workloads/pool_map.py | 29 | 17 |
| baselines/w1_ray_pool.py | docs/benchmarks/workloads/pool_map.py | 23 | 9 |
| baselines/w1_dask.py | docs/benchmarks/workloads/pool_map.py | 20 | 6 |
| baselines/w2_ray.py | pipedpeer-demo/cpu.py | 61 | 28 |
| baselines/w2_dask.py | pipedpeer-demo/cpu.py | 57 | 23 |
| baselines/w3_ray.py | docs/benchmarks/workloads/w3_rf.py | 27 | 16 |
| baselines/w3_dask.py | docs/benchmarks/workloads/w3_rf.py | 25 | 11 |
| baselines/sweep_ray.py | docs/benchmarks/workloads/sweep_map.py | 104 | 70 |
| baselines/sweep_dask.py | docs/benchmarks/workloads/sweep_map.py | 109 | 72 |

The sweep ports change the most because the original reads its parameters
into a module global that multiprocessing workers re-read at import, while the
ports pass them explicitly and add the batching of
`docs/benchmarks/baseline-fairness.md` (rule R1). How each port distributes its
workload is in that file. Counts as of the audit of 2026-12-09; rerun the
commands after any port change.

## Commands counted

The starting point is a fresh Ubuntu machine with Python 3, on the same
network as the others. Commands are the ones the campaign harness runs; a user
types the same.

### PipedPeer

Per machine (1):

1. `curl -fsSL .../scripts/install-pipedpeer.sh | bash -s -- --version <v> --connect <code>`
   (README.md:91). Installs the binary, runs `pipedpeer setup` (Nix, cluster
   secret, firewall ports 4242/tcp, 4242/udp, 4243/udp, 4244/udp:
   src/internal/setup/network.go:249-256) and joins. On the first machine the
   same line without `--connect` (README.md:85-88).

Once per cluster (1):

1. `pipedpeer invite` on the first machine, which prints the `pipedpeer connect`
   code (README.md:114).

Then `pipedpeer run main.py` (README.md:122) on any machine. Environments:
the imports are resolved into a Nix closure that the peers receive
(README.md:39-44); nothing is installed by hand.

### Ray

Per machine (4):

1. Python environment: `uv python install <x.y>` and `uv venv --python <x.y> ~/venv`
   (scripts/campaign/venv.sh:85; Ubuntu's own `python3 -m venv` needs the
   `python3-venv` package first). Counted as one step.
2. `pip install -r requirements.txt`, the same pinned file on every machine
   (venv.sh:85), holding `ray[default]==<v>` and every package the scripts
   import (pins.sh:255-275). Ray requires the same Ray and Python versions on
   every node (https://docs.ray.io/en/latest/ray-core/handling-dependencies.html).
3. Firewall, where ufw is active: `ufw allow from <subnet>` (scripts/campaign/lab-pc.sh:58-60),
   because Ray's worker and manager ports are random or a 10002-19999 range
   (https://docs.ray.io/en/latest/ray-core/configure.html, "Ports configurations").
4. Head: `ray start --head --port=6379`; every other machine:
   `ray start --address=<head>:6379` (scripts/campaign/cluster.sh:616, :620; the
   lab adds `--num-cpus` and `--memory` from the machine's cgroup, cluster.sh:396-410).

Once per cluster (1):

1. Resolve one pinned requirements file and copy it to every machine
   (scripts/campaign/pins.sh, venv.sh:140).

In the script: `ray.init(address=...)` and the port's changes (above).

### Dask

Per machine (4):

1-3. As Ray: environment, `pip install -r requirements.txt` with
   `dask[distributed]==<v>`, firewall for the workers' random ports. Dask's
   client reports "Mismatched versions found" when client, scheduler and
   workers differ (distributed/versions.py).
4. `dask worker tcp://<scheduler>:8786 --nworkers <cores> --nthreads 1`
   (scripts/campaign/cluster.sh:637).

Once per cluster (2):

1. Pinned requirements file, as Ray.
2. `dask scheduler --port 8786` on one machine (cluster.sh:626).

In the script: `Client("tcp://<scheduler>:8786")` and the port's changes.

## Time to first result

From a fresh machine to the first distributed result, per system, comes from
E5 (`scripts/campaign/e5.sh`: cold environment, then updates) once it has run
on the local rehearsal lab (D1) and on GCP (E4). Until then the column reads
"pending E5".
