#!/usr/bin/env bash
# overhead.sh: two per-run cost measurements on the submitter (pc00) while it
# is otherwise idle; run-paper.sh runs it once per smoke and run, in the first
# set block before E23. Raw output goes to $LAB/raw/overhead/ (so into the
# fetch tarball):
#
#   interception  bench/interception-startup/run.py --worktree --repeat N:
#                 interpreter start-up with and without the shim, the shim as
#                 of this checkout (its commit is recorded); its JSON, Markdown
#                 and TeX outputs and the log come back
#   run-overhead  the arms of docs/benchmarks/run-overhead.md on the current
#                 set: plain (the job environment's python), local-only
#                 (pipedpeer run, PIPEDPEER_SHIM=0), warm forced and auto in R
#                 interleaved rounds after one unrecorded warm-up, then C cold
#                 forced runs, each right after every daemon of the set was
#                 restarted (overhead_meas.py, one JSON line per run)
#
# usage: overhead.sh [--repeat N] [--warmup N] [--rounds R] [--cold C]
#   defaults 40, 5, 20, 10. OVERHEAD_PY: the python on pc00 (the campaign
#   venv's); OVERHEAD_TASK: the run-overhead task (the split-diagnosis
#   task.py); OVERHEAD_COLD_GAP_S: pause between cold runs (4).
# Prints "OVERHEAD interception=ok|failed run-overhead=ok|failed"; exits 1
# when either failed, 2 on a bad argument.
set -euo pipefail
OH_D="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=/dev/null
. "$OH_D/lib.sh"

oh_usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; }
oh_die() { echo "overhead.sh: $*" >&2; exit 2; }

OH_PC=pc00
OH_R=pipedpeer-lab/overhead

# oh_stage: the interception tree (run.py, the shim, pool_idle.py) and the
# run-overhead workspace (task.py, an empty .pipedpeerignore) on pc00
oh_stage() {
	lab_ssh "$OH_PC" "mkdir -p ~/$OH_R/tree/bench/interception-startup ~/$OH_R/tree/src/internal/nixgen/shim ~/$OH_R/tree/docs/benchmarks/workloads ~/$OH_R/tree/docs/benchmarks/raw ~/$OH_R/tree/docs/paper/ccpe/generated ~/$OH_R/sd ~/$OH_R/out ~/$OH_R/cache && : >~/$OH_R/sd/.pipedpeerignore" &&
		lab_rsync "$REPO/bench/interception-startup/run.py" "$OH_PC:$OH_R/tree/bench/interception-startup/" &&
		lab_rsync --delete --exclude __pycache__ "$REPO/src/internal/nixgen/shim/" "$OH_PC:$OH_R/tree/src/internal/nixgen/shim/" &&
		lab_rsync "$REPO/docs/benchmarks/workloads/pool_idle.py" "$OH_PC:$OH_R/tree/docs/benchmarks/workloads/" &&
		lab_rsync "$OH_D/overhead_meas.py" "$OH_PC:$OH_R/" &&
		lab_rsync "${OVERHEAD_TASK:-$REPO/docs/benchmarks/raw/run-overhead/task.py}" "$OH_PC:$OH_R/sd/task.py"
}

# oh_interception <py> <repeat> <warmup> <out>: run.py on pc00, scipy (its
# intervals) put next to it with --no-deps so the measured interpreter keeps
# the campaign venv's own packages
oh_interception() {
	local py="$1" rep="$2" wu="$3" out="$4" commit dirty=0 rc=0
	commit="$(git -C "$REPO" rev-parse --short=7 HEAD 2>/dev/null)" || { lab_log "overhead: no commit for $REPO"; commit=unknown; }
	[[ -z "$(git -C "$REPO" status --porcelain -- src/internal/nixgen/shim 2>/dev/null)" ]] || dirty=1
	lab_ssh "$OH_PC" "cd ~/$OH_R && { [ -d pylib/scipy ] || $py -m pip install -q --target pylib --no-deps scipy; } && PYTHONPATH=\$HOME/$OH_R/pylib XDG_CACHE_HOME=\$HOME/$OH_R/cache PP_BENCH_COMMIT=$commit PP_BENCH_SHIM_DIRTY=$dirty $py tree/bench/interception-startup/run.py --worktree --repeat $rep --warmup $wu" >"$out/run.log" 2>&1 || rc=$?
	lab_rsync --ignore-missing-args "$OH_PC:$OH_R/tree/docs/benchmarks/raw/interception-startup.json" \
		"$OH_PC:$OH_R/tree/docs/benchmarks/interception-startup.md" \
		"$OH_PC:$OH_R/tree/docs/paper/ccpe/generated/interception.tex" "$out/" ||
		{ lab_log "overhead: pulling the interception outputs from $OH_PC failed"; rc=1; }
	if ((rc != 0)); then
		lab_log "overhead: interception run failed (exit $rc; $out/run.log)"
		return 1
	fi
	[[ -s $out/interception-startup.json ]] || { lab_log "overhead: interception wrote no JSON"; return 1; }
}

# oh_run_overhead <py> <rounds> <cold> <out>
oh_run_overhead() {
	local py="$1" rounds="$2" cold="$3" out="$4" plain i rc=0 hf meas
	meas="cd ~/$OH_R && $py overhead_meas.py --workdir sd --log out/commands.log ${OVERHEAD_DAEMON_MATCH:+--daemon-match $(printf '%q' "$OVERHEAD_DAEMON_MATCH")}"
	# the job environment's python for the plain arm: one pipedpeer run says
	# which; else the campaign venv's (said in meta.txt)
	plain="$(lab_ssh "$OH_PC" "cd ~/$OH_R/sd && printf 'import sys\nprint(\"PP-PYEXE\", sys.executable)\n' >pyexe.py && pipedpeer run -e PIPEDPEER_SHIM=0 pyexe.py; rm -f pyexe.py" 2>&1 | sed -n 's/.*PP-PYEXE //p' | tail -1)" || true
	if [[ -z $plain ]] || ! lab_ssh "$OH_PC" "test -x $(printf '%q' "$plain")"; then
		lab_log "overhead: no job python from pipedpeer run ('$plain'); the plain arm uses $py"
		echo "plain_python $py (the job environment's python was not found)" >>"$out/../meta.txt"
		plain="$py"
	else
		echo "plain_python $plain (the job environment's)" >>"$out/../meta.txt"
	fi
	lab_ssh "$OH_PC" "$meas --plain-python $(printf '%q' "$plain") --rounds 1 --tag warmup local force >out/warmup.jsonl 2>>out/run-overhead.err" ||
		lab_log "overhead: the warm-up runs failed (out/run-overhead.err on $OH_PC)"
	lab_ssh "$OH_PC" "$meas --plain-python $(printf '%q' "$plain") --rounds $rounds --tag warm plain local force auto >>out/run-overhead.jsonl 2>>out/run-overhead.err" || rc=$?
	((rc == 0)) || lab_log "overhead: the warm rounds failed (exit $rc)"
	hf="$LAB/hosts-overhead.txt"
	_lab_available_hosts >"$hf" || { lab_log "overhead: no PCs for the cold runs"; rc=1; }
	for ((i = 1; i <= cold && rc == 0; i++)); do
		lab_fanout overhead-restart "$hf" 'pipedpeer stop; pipedpeer start' >/dev/null ||
			lab_log "overhead: cold run $i: restarting the daemons failed on every PC"
		[[ ! -s $LAB/logs/overhead-restart/FAILED ]] ||
			lab_log "overhead: cold run $i: no restart on $(paste -sd, "$LAB/logs/overhead-restart/FAILED")"
		lab_ssh "$OH_PC" "$meas --rounds 1 --tag cold force >>out/run-overhead.jsonl 2>>out/run-overhead.err" ||
			{ rc=$?; lab_log "overhead: cold run $i failed (exit $rc)"; }
		sleep "${OVERHEAD_COLD_GAP_S:-4}"
	done
	lab_rsync "$OH_PC:$OH_R/out/" "$out/" || { lab_log "overhead: pulling the run-overhead records from $OH_PC failed"; rc=1; }
	((rc == 0)) && [[ -s $out/run-overhead.jsonl ]]
}

oh_main() {
	local rep=40 wu=5 rounds=20 cold=10 v
	while (($#)); do
		case "$1" in
			--repeat | --warmup | --rounds | --cold)
				v="${2:-}"
				[[ $v =~ ^[0-9]+$ ]] || oh_die "$1 needs a number"
				case "$1" in --repeat) rep="$v" ;; --warmup) wu="$v" ;; --rounds) rounds="$v" ;; --cold) cold="$v" ;; esac
				shift 2 ;;
			-h | --help) oh_usage; return 0 ;;
			*) oh_usage >&2; oh_die "unknown argument $1" ;;
		esac
	done
	local py="${OVERHEAD_PY:-\$HOME/pipedpeer-lab/venv/bin/python}" out="$LAB/raw/overhead" si=failed sr=failed
	mkdir -p "$out/interception" "$out/run-overhead"
	{
		echo "date_utc $(date -u +%FT%TZ)"
		echo "commit $(git -C "$REPO" rev-parse HEAD 2>/dev/null || echo unknown)"
		echo "submitter $OH_PC; set $(_lab_available_hosts 2>/dev/null | paste -sd, -)"
		echo "interception repeat $rep warmup $wu; run-overhead rounds $rounds cold $cold"
	} >"$out/meta.txt"
	if ! oh_stage >"$out/stage.log" 2>&1; then
		lab_log "overhead: staging on $OH_PC failed ($out/stage.log)"
		echo "OVERHEAD interception=failed run-overhead=failed (staging failed: $(tail -1 "$out/stage.log"))"
		return 1
	fi
	oh_interception "$py" "$rep" "$wu" "$out/interception" && si=ok
	oh_run_overhead "$py" "$rounds" "$cold" "$out/run-overhead" && sr=ok
	lab_log "overhead: interception=$si run-overhead=$sr ($out)"
	echo "OVERHEAD interception=$si run-overhead=$sr"
	[[ $si == ok && $sr == ok ]]
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
	oh_main "$@"
fi
