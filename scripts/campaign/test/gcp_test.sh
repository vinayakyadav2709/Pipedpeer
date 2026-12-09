#!/usr/bin/env bash
# gcp_test.sh: case table for scripts/campaign/gcp (quota, vms, nothing-left,
# shape, run-paper run/resume/stop, Ray watchdog, local backend). A fake
# gcloud on PATH records every call and serves canned state; a fake tc keeps
# qdiscs in a file; the campaign scripts run-paper calls are stubs. Nothing
# here reaches a cloud, a container runtime or the real lab.
# shellcheck disable=SC2016,SC2030,SC2031,SC2317
set -uo pipefail

REPO="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
GCP="$REPO/scripts/campaign/gcp"
STATE="${XDG_STATE_HOME:-$HOME/.local/state}/pipedpeer-campaign-tests"
mkdir -p "$STATE"
ROOT="$(mktemp -d "$STATE/gcp-test.XXXXXX")"
trap '[[ ${LAB_TEST_KEEP:-0} == 1 ]] || rm -rf "$ROOT"' EXIT
pass=0 fail=0
ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$1"; }
bad() { fail=$((fail + 1)); printf 'FAIL %s -- %s\n' "$1" "$2"; }
ORIG_PATH="$PATH" ORIG_HOME="$HOME"

# newcase: fresh dirs, fake gcloud and tc first on PATH, empty project.
newcase() {
	T="$(mktemp -d "$ROOT/case.XXXXXX")"
	FAKE="$T/gcp"
	mkdir -p "$T/bin" "$FAKE" "$T/lab"
	: >"$FAKE/calls"
	for f in instances disks networks subnets firewalls routers addresses images snapshots sas; do : >"$FAKE/$f"; done
	export FAKE T
	export PATH="$T/bin:$ORIG_PATH"
	# a row starts clean: no driver-side switches left over from an earlier
	# stubcamp row (RP_ON_DRIVER=1 would run driver commands here), own HOME
	unset RP_ON_DRIVER RP_STATE RP_CAMPAIGN_DIR RP_COST_POLL_S RP_DRIVER_START_S
	mkdir -p "$T/home"
	export HOME="$T/home"
	export LAB_RESULTS="$T/lab" GCP_PROJECT=demo GCP_LOG="$T/gcp.log" GCP_PIN_COMMIT=abc123
	export GCP_POLL_S=0 GCP_DRIVER_IP=10.80.1.3 GCP_LABPC_SHA256=0000
	# Cloud Shell side: own settings file, job dir and fetch dir; no waits
	export RP_ENV_FILE="$T/env" RP_JOBS_DIR="$T/jobs" RP_FETCH_DIR="$T/fetched" RP_RETRY_BASE_S=0 RP_RETRY_CREATE_S=0 RP_POLL_S=0
	mkdir -p "$FAKE/drvhome"
	: >"$FAKE/nats"
	cat >"$T/bin/gcloud" <<'FAKEG'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$FAKE/calls"
zone="" type="" labels=""
for a in "$@"; do case "$a" in --zone=*) zone="${a#--zone=}" ;; --machine-type=*) type="${a#--machine-type=}" ;; --labels=*) labels="${a#--labels=}" ;; esac; done
case "$1 $2 $3" in
"config get project") if [[ -f $FAKE/project ]]; then cat "$FAKE/project"; else echo demo; fi ;;
"auth print-access-token"*) [[ -f $FAKE/noauth ]] && { echo "ERROR: (gcloud.auth.print-access-token) no credentialed accounts" >&2; exit 1; } ;;
"compute ssh"*)
	# the driver: logged only, or (ssh-exec) the command runs here with the
	# driver's HOME
	cmd=""; for a in "$@"; do case "$a" in --command=*) cmd="${a#--command=}" ;; esac; done
	if [[ -f $FAKE/ssh-exec ]]; then cd "$FAKE/drvhome" && HOME="$FAKE/drvhome" bash -c "$cmd"; exit $?; fi ;;
"compute scp"*)
	src="" dst=""
	for a in "${@:3}"; do case "$a" in --*) ;; *) if [[ -z $src ]]; then src="$a"; else dst="$a"; fi ;; esac; done
	if [[ $src == *:* ]]; then cp "${src#*:}" "$dst" || exit 1; [[ -f $FAKE/scp-truncate ]] && truncate -s 10 "$dst"
	else cp "$src" "$FAKE/drvhome/${dst#*:}" || exit 1; fi ;;
"compute routers nats")
	case "$4" in list) cat "$FAKE/nats" ;; create) echo "$5" >>"$FAKE/nats" ;; esac ;;
"services list --enabled") cat "$FAKE/services" 2>/dev/null ;;
"compute instances list")
	# a --format naming labels.<key> gets name, zone, then each label's value
	# (empty when the VM has none), as gcloud's value() projection prints them
	fmt=""; for a in "$@"; do case "$a" in --format=*) fmt="${a#--format=}" ;; esac; done
	if [[ $fmt == *labels.* ]]; then
		keys="$(grep -o 'labels\.[a-z_-]*' <<<"$fmt" | sed 's/^labels\.//' | paste -sd' ')"
		awk -F'\t' -v keys="$keys" '{ n = split(keys, k, " "); split("", l); m = split($5, p, ",")
			for (i = 1; i <= m; i++) { split(p[i], kv, "="); l[kv[1]] = kv[2] }
			line = $1 "\t" $2; for (i = 1; i <= n; i++) line = line "\t" l[k[i]]; print line }' "$FAKE/instances"
	else cut -f1-4 "$FAKE/instances"; fi ;;
"compute instances create")
	shift 3
	for a in "$@"; do case "$a" in --*) ;; *)
		n=$(($(wc -l <"$FAKE/instances") + 10))
		printf '%s\t%s\t10.80.1.%s\tRUNNING\t%s\n' "$a" "$zone" "$n" "$labels" >>"$FAKE/instances"
		printf '%s\t%s\n' "$a" "$zone" >>"$FAKE/disks" ;; esac; done ;;
"compute instances delete")
	shift 3
	for a in "$@"; do case "$a" in --*) ;; *)
		awk -F'\t' -v n="$a" '$1 != n' "$FAKE/instances" >"$FAKE/i.tmp"; mv "$FAKE/i.tmp" "$FAKE/instances"
		awk -F'\t' -v n="$a" '$1 != n' "$FAKE/disks" >"$FAKE/d.tmp"; mv "$FAKE/d.tmp" "$FAKE/disks" ;; esac; done ;;
"compute instances get-serial-port-output")
	if [[ -f "$FAKE/serial-$4" ]]; then cat "$FAKE/serial-$4"; else
		echo "startup-script: LAB-PC host=$4 ip=10.80.1.9 user=lab cores=4 ram_gib=16"; fi ;;
"compute disks list") cat "$FAKE/disks" ;;
"compute networks list") cat "$FAKE/networks" ;;
"compute networks subnets") cat "$FAKE/subnets" ;;
"compute firewall-rules list") cat "$FAKE/firewalls" ;;
"compute routers list") cat "$FAKE/routers" ;;
"compute addresses list") cat "$FAKE/addresses" ;;
"compute images list") cat "$FAKE/images" ;;
"compute snapshots list") cat "$FAKE/snapshots" ;;
"iam service-accounts list") cat "$FAKE/sas" ;;
"compute regions describe") cat "$FAKE/quota-$4" 2>/dev/null ;;
"compute project-info describe")
	if [[ "$*" == *commonInstanceMetadata* ]]; then cat "$FAKE/sshkeys" 2>/dev/null; else cat "$FAKE/quota-global" 2>/dev/null; fi ;;
esac
exit 0
FAKEG
	cat >"$T/bin/tc" <<'FAKETC'
#!/usr/bin/env bash
# fake tc: qdisc replace/add/del/show on $FAKE/tc-<dev>, one line per qdisc
q="$FAKE/tc-$4"; touch "$q"
case "$2" in
replace) shift 4; if [[ $1 == root ]]; then k="$2"; [[ $2 == handle ]] && k="$4"; shift
	# as the kernel: replacing the root with the same kind keeps its children
	if [[ $(awk 'NR == 1 { print $2 }' "$q") == "$k" ]]; then sed -i "1s/.*/qdisc $k 1: root $*/" "$q"; else echo "qdisc $k 1: root $*" >"$q"; fi; fi ;;
add) shift 4
	# as the kernel: a second child with the same handle is refused
	if grep -q '^qdisc netem 10:' "$q"; then echo "Error: Exclusivity flag on, cannot modify." >&2; exit 2; fi
	echo "qdisc netem 10: $*" >>"$q" ;;
change) [[ -e "$FAKE/tc-change-fails" ]] && exit 2; shift 4
	if [[ $1 == root ]]; then shift; sed -i "1s/.*/qdisc tbf 1: root $*/" "$q"; else sed -i "2s/.*/qdisc netem 10: $*/" "$q"; fi
	echo "change $*" >>"$FAKE/tc-changes" ;;
del) if [[ ! -s $q ]]; then echo "Error: Cannot delete qdisc with handle of zero." >&2; exit 2; fi; : >"$q" ;;
show) if [[ -s $q ]]; then sed 's/rate \([0-9]*\)mbit/rate \1Mbit/' "$q"; else echo "qdisc fq_codel 0: root refcnt 2"; fi ;;
esac
FAKETC
	chmod +x "$T/bin/gcloud" "$T/bin/tc"
}
ncalls() { grep -c -- "$1" "$FAKE/calls" || true; }

quota_all_ok() {
	for r in us-central1 us-east1 us-west1; do
		printf 'T2D_CPUS\t80.0\t0.0\nCPUS\t24.0\t0.0\nSSD_TOTAL_GB\t1100.0\t0.0\nDISKS_TOTAL_GB\t4096.0\t0.0\nINSTANCES\t48.0\t0.0\nIN_USE_ADDRESSES\t8.0\t0.0\n' >"$FAKE/quota-$r"
	done
	printf 'CPUS_ALL_REGIONS\t96.0\t0.0\nNETWORKS\t5.0\t1.0\n' >"$FAKE/quota-global"
}

# --- quota ------------------------------------------------------------------
newcase; quota_all_ok
out="$(bash "$GCP/run-paper.sh" quota 2>&1)"; rc=$?
if [[ $rc == 0 && $(grep -c '^OK ' <<<"$out") -ge 8 && $out != *LOW* ]]; then ok "quota all >= need: OK lines, exit 0"
else bad "quota all >= need" "rc=$rc out=$out"; fi

newcase; quota_all_ok
sed -i 's/^T2D_CPUS.*/T2D_CPUS\t0.0\t0.0/' "$FAKE/quota-us-east1"
out="$(bash "$GCP/run-paper.sh" quota 2>&1)"; rc=$?
line="$(grep '^LOW ' <<<"$out")"
if [[ $rc == 2 && $line == *us-east1* && $line == *T2D_CPUS* && $line == *have=0* && $line == *need=4* && $line == *zone-delay* ]]; then
	ok "T2D_CPUS us-east1 = 0: LOW line with region, have, need, fallback; exit 2"
else bad "T2D_CPUS us-east1 = 0" "rc=$rc out=$out"; fi

# --- vms --------------------------------------------------------------------
newcase
bash "$GCP/vms.sh" create uneven zone >/dev/null 2>&1
first="$(grep -c . "$FAKE/instances")"
c0="$(ncalls 'compute instances create')"
bash "$GCP/vms.sh" create uneven zone >/dev/null 2>&1
second=$(($(ncalls 'compute instances create') - c0))
if [[ $first == 5 && $second == 0 ]]; then ok "vms.sh create twice: second call creates nothing"
else bad "vms.sh create twice" "first=$first second=$second"; fi
if grep -qE -- '--max-run-duration=[0-9]+h' "$FAKE/calls" && grep -q -- '--instance-termination-action=DELETE' "$FAKE/calls"; then
	ok "vms.sh create sets the run-duration backstop"
else bad "vms.sh create backstop" "$(grep create "$FAKE/calls" | head -1)"; fi

newcase
printf 'pp-pc00\tus-central1-a\t10.80.1.2\tRUNNING\npp-pc03\tus-west1-b\t10.80.3.2\tRUNNING\nother-vm\tus-central1-a\t10.0.0.2\tRUNNING\npp-driver\tus-central1-a\t10.80.1.3\tRUNNING\n' >"$FAKE/instances"
bash "$GCP/vms.sh" delete --measured >/dev/null 2>&1
del="$(grep 'compute instances delete' "$FAKE/calls")"
if [[ $del == *pp-pc00* && $del == *pp-pc03* && $del != *other-vm* && $del != *pp-driver* ]] && grep -q other-vm "$FAKE/instances"; then
	ok "vms.sh delete: exactly config names; foreign VM and driver untouched"
else bad "vms.sh delete" "$del"; fi

newcase
bash "$GCP/vms.sh" create scale-32 scale >/dev/null 2>&1
made="$(grep -c . "$FAKE/instances")" c0="$(ncalls 'compute instances create')"
bash "$GCP/vms.sh" create scale-32 scale >/dev/null 2>&1
again=$(($(ncalls 'compute instances create') - c0))
if [[ $made == 33 && $c0 == 2 && $again == 0 ]] && grep -q 'instances create pp-pc10 pp-pc11' "$FAKE/calls"; then
	ok "scale create (pc00 + 32) twice: batched calls, second call creates nothing"
else bad "scale create twice" "made=$made calls=$c0 again=$again"; fi
printf 'stranger-1\tus-central1-a\t10.0.0.9\tRUNNING\npp-pc99\tus-central1-a\t10.0.0.8\tRUNNING\n' >>"$FAKE/instances"
bash "$GCP/vms.sh" delete --measured >/dev/null 2>&1
if [[ "$(awk -F'\t' '{ print $1 }' "$FAKE/instances" | sort | paste -sd,)" == "pp-pc99,stranger-1" ]]; then
	ok "scale delete: removes the 33 config names only; foreign and unknown pp-pc99 untouched"
else bad "scale delete" "left=$(cut -f1 "$FAKE/instances" | paste -sd,)"; fi

newcase; quota_all_ok
sed -i 's/^T2D_CPUS.*/T2D_CPUS\t68.0\t24.0/' "$FAKE/quota-us-central1"
out="$(bash "$GCP/run-paper.sh" quota 2>&1)"; rc=$?
line="$(grep '^LOW us-central1 T2D_CPUS' <<<"$out")"
if [[ $rc == 2 && $line == *have=44* && $line == *need=68* && $line == *"GCP_SCALE_NS='4 8 16'"* && $line == *"N max 16"* ]]; then
	ok "quota T2D_CPUS us-central1 under 68: LOW names the scale fallback (N max 16)"
else bad "quota scale LOW" "rc=$rc line=$line"; fi

# --- nothing-left -----------------------------------------------------------
newcase
printf 'pp-pc03\tus-west1-b\n' >"$FAKE/disks"
printf 'default\n' >"$FAKE/networks"
out="$(bash "$GCP/nothing-left.sh" 2>&1)"; rc=$?
if [[ $rc == 1 && $out == *"LEFT disk pp-pc03"* ]]; then ok "nothing-left with a stray disk of ours: exit 1, lists it"
else bad "nothing-left stray disk" "rc=$rc out=$out"; fi

newcase
printf 'default\n' >"$FAKE/networks"
printf 'other-vm\tus-central1-a\t10.0.0.2\tRUNNING\n' >"$FAKE/instances"
printf 'other-vm\tus-central1-a\n' >"$FAKE/disks"
out="$(bash "$GCP/nothing-left.sh" 2>&1)"; rc=$?
if [[ $rc == 0 && $out == *"FOREIGN instance other-vm"* && $out == *"FOREIGN network default"* && $out == *NOTHING-LEFT* ]]; then
	ok "nothing-left with only foreign resources: exit 0, lists them as foreign"
else bad "nothing-left foreign only" "rc=$rc out=$out"; fi

# --- shape ------------------------------------------------------------------
newcase
export SHAPE_SUDO=""
bash "$GCP/shape.sh" apply cable --iface eth9 >/dev/null 2>&1
bash "$GCP/shape.sh" apply cable --iface eth9 >/dev/null 2>&1
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
nq="$(grep -c root "$FAKE/tc-eth9")"
if [[ $nq == 1 && $out == "SHAPE cable rate=20mbit delay_ms=0 iface=eth9" ]]; then ok "shape apply cable twice, show: one qdisc, SHAPE cable rate=20mbit delay_ms=0"
else bad "shape apply cable twice" "nq=$nq out=$out tc=$(cat "$FAKE/tc-eth9")"; fi

newcase
bash "$GCP/shape.sh" apply fibre --iface eth9 --delay-ms 20 >/dev/null 2>&1
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
if [[ $out == "SHAPE fibre rate=100mbit delay_ms=20 iface=eth9" ]]; then ok "shape apply fibre --delay-ms 20: rate and delay shown"
else bad "shape fibre delay" "out=$out tc=$(cat "$FAKE/tc-eth9")"; fi

newcase
bash "$GCP/shape.sh" clear --iface eth9 >/dev/null 2>&1; rc=$?
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
if [[ $rc == 0 && $out == "SHAPE lan rate=none delay_ms=0 iface=eth9" ]]; then ok "shape clear on an unshaped iface: exit 0"
else bad "shape clear unshaped" "rc=$rc out=$out"; fi

newcase
PATH="$T/bin:/usr/bin:/bin"; rm -f "$T/bin/tc"
out="$(PATH="$T/bin" /bin/bash "$GCP/shape.sh" show --iface eth9 2>&1)"; rc=$?
export PATH="$T/bin:$ORIG_PATH"
if [[ $rc == 2 ]]; then ok "shape with no tc: exit 2"; else bad "shape no tc" "rc=$rc out=$out"; fi

# unsteady (FEAT-H): a detached cycler changes rate and delay every period
newcase
export SHAPE_STATE_DIR="$T/shape" SHAPE_PERIOD_S=0.2
bash "$GCP/shape.sh" apply unsteady --iface eth9 --delay-ms 5 >"$T/out" 2>&1; rc=$?
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
sleep 1.2
pid="$(cat "$SHAPE_STATE_DIR/cycler.pid" 2>/dev/null)"
rates="$(grep -o 'STEP rate_mbit=[0-9]*' "$SHAPE_STATE_DIR/cycle.log" 2>/dev/null | sort -u | wc -l)"
if [[ $rc == 0 && $out == "SHAPE unsteady "* && -n $pid ]] && kill -0 "$pid" 2>/dev/null && ((rates >= 2)) &&
	grep -q 'delay_ms=125' "$SHAPE_STATE_DIR/cycle.log" && grep -q 'rate 10mbit' "$FAKE/tc-changes"; then
	ok "shape apply unsteady: show says unsteady, cycler alive, rate and delay (+5 ms base) change and are logged"
else bad "shape unsteady" "rc=$rc out=$out pid=$pid rates=$rates log=$(tail -3 "$SHAPE_STATE_DIR/cycle.log" 2>&1)"; fi
bash "$GCP/shape.sh" clear --iface eth9 >/dev/null 2>&1; rc=$?
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
if [[ $rc == 0 && $out == "SHAPE lan rate=none delay_ms=0 iface=eth9" ]] && ! kill -0 "$pid" 2>/dev/null && grep -q ' STOP ' "$SHAPE_STATE_DIR/cycle.log"; then
	ok "shape clear after unsteady: cycler stopped (logged), no qdisc"
else bad "shape clear unsteady" "rc=$rc out=$out pid alive? $(kill -0 "$pid" 2>&1 && echo yes)"; fi

# e23 goes cable -> unsteady without a clear between (found on the local
# lab: "Exclusivity flag on" from the netem add)
newcase
export SHAPE_STATE_DIR="$T/shape" SHAPE_PERIOD_S=0.2
bash "$GCP/shape.sh" apply cable --iface eth9 --delay-ms 30 >/dev/null 2>&1
bash "$GCP/shape.sh" apply unsteady --iface eth9 >"$T/out" 2>&1; rc=$?
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
bash "$GCP/shape.sh" clear --iface eth9 >/dev/null 2>&1
if [[ $rc == 0 && $out == "SHAPE unsteady "* ]]; then ok "shape apply unsteady right after cable (netem child present): applies"
else bad "shape unsteady after cable" "rc=$rc out=$out $(tail -2 "$T/out")"; fi

newcase
export SHAPE_STATE_DIR="$T/shape" SHAPE_PERIOD_S=0.2
bash "$GCP/shape.sh" apply unsteady --iface eth9 >/dev/null 2>&1
pid="$(cat "$SHAPE_STATE_DIR/cycler.pid" 2>/dev/null)"
bash "$GCP/shape.sh" apply cable --iface eth9 >/dev/null 2>&1
sleep 0.5
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
if [[ -n $pid && $out == "SHAPE cable rate=20mbit delay_ms=0 iface=eth9" ]] && ! kill -0 "$pid" 2>/dev/null; then
	ok "shape apply cable after unsteady: the cycler is gone, the steady profile stays"
else bad "shape steady after unsteady" "pid=$pid out=$out"; fi

newcase
export SHAPE_STATE_DIR="$T/shape" SHAPE_PERIOD_S=0.2
touch "$FAKE/tc-change-fails"
bash "$GCP/shape.sh" apply unsteady --iface eth9 >/dev/null 2>&1
sleep 0.6
out="$(bash "$GCP/shape.sh" show --iface eth9 2>&1)"
if grep -q 'CYCLE-FAIL' "$SHAPE_STATE_DIR/cycle.log" 2>/dev/null && [[ $out != "SHAPE unsteady "* ]]; then
	ok "shape unsteady whose tc change fails: CYCLE-FAIL logged, cycler exits, show no longer says unsteady"
else bad "shape unsteady tc fail" "out=$out log=$(cat "$SHAPE_STATE_DIR/cycle.log" 2>&1)"; fi
bash "$GCP/shape.sh" clear --iface eth9 >/dev/null 2>&1
unset SHAPE_STATE_DIR SHAPE_PERIOD_S

# --- run-paper run: stub campaign -------------------------------------------
# stubcamp: a campaign dir whose scripts only log; behaviour via STUB_* env.
stubcamp() {
	S="$T/camp"
	mkdir -p "$S"
	cat >"$S/lib.sh" <<'EOF'
LAB="${LAB_RESULTS}"
lab_log() { printf '%s\n' "$*" >>"$LAB/campaign.log"; }
lab_ssh_config_write() { echo "lib ssh_config" >>"$T/steps.log"; }
lab_ssh() {
	echo "lib ssh $*" >>"$T/steps.log"
	if [[ -f $T/fail-shape && "$*" == *"shape.sh apply"* ]]; then echo "shape.sh: unknown argument --bogus" >&2; return 1; fi
}
lab_rsync() { echo "lib rsync $*" >>"$T/steps.log"; }
lab_fanout() { echo "lib fanout $1 $3" >>"$T/steps.log"; }
EOF
	for s in install pins venv calibrate network e5 e23 e24 cluster inventory clocks serve collect stage preflight overhead; do
		cat >"$S/$s.sh" <<EOF
#!/usr/bin/env bash
echo "$s \$*" >>"\$T/steps.log"
[[ -f "\$T/hook-$s" ]] && source "\$T/hook-$s"
exit 0
EOF
		chmod +x "$S/$s.sh"
	done
	printf 'echo "id,ip,iperf_mbps,rtt_avg_ms,rtt_mdev_ms,tcp4242,doctor_ok" >"$LAB_RESULTS/network.csv"\n' >"$T/hook-network"
	printf 'echo "PREFLIGHT pc04 FAIL ram: 3.8 GiB, a worker needs 4 GiB" >"$LAB_RESULTS/preflight.txt"; exit 1\n' >"$T/hook-preflight"
	# the driver started with the run (the cost estimate counts its hours)
	RP_DRIVER_START_S="$(date +%s)"
	export RP_CAMPAIGN_DIR="$S" RP_ON_DRIVER=1 RP_STATE="$T/state" RP_SHAPE_SHOW_CMD=true RP_COST_POLL_S=1 RP_DRIVER_START_S
}
nsteps() { grep -c -- "$1" "$T/steps.log" || true; }

newcase; stubcamp
cat >"$T/hook-e23" <<'EOF'
if [[ ! -f "$T/killed" ]] && grep -q '^even' "$LAB_RESULTS/sets.tsv"; then touch "$T/killed"; kill -9 "$RP_PID"; sleep 1; fi
EOF
GCP_SCALE_NS="" GCP_LAYOUTS=zone bash "$GCP/run-paper.sh" _inner run >"$T/out1" 2>&1; rc1=$?
c1="$(ncalls "instances create pp-pc01")"
GCP_SCALE_NS="" GCP_LAYOUTS=zone bash "$GCP/run-paper.sh" _inner run >"$T/out2" 2>&1; rc2=$?
if [[ -f $T/killed && $rc1 != 0 && $rc2 == 0 && $(nsteps '^e23 $') == 3 && $(ncalls "instances create pp-pc01") == "$c1" && $(nsteps '^install') == 2 && $(nsteps '^calibrate') == 1 ]]; then
	ok "run killed mid-way and restarted: resumes; finished steps not repeated"
else bad "run resume" "rc1=$rc1 rc2=$rc2 e23=$(nsteps '^e23 $') install=$(nsteps '^install') cal=$(nsteps '^calibrate') out2=$(tail -3 "$T/out2")"; fi
if [[ $(grep -c . "$LAB_RESULTS/sets.tsv") == 2 && $(head -1 "$LAB_RESULTS/sets.tsv") == $'set\tpcs\tlayout' && -s "$LAB_RESULTS/profiles.tsv" ]]; then ok "run writes sets.tsv (header + current set) and profiles.tsv"
else bad "sets.tsv" "$(cat "$LAB_RESULTS/sets.tsv")"; fi
if [[ $(ncalls 'instances create pp-pc00') -ge 1 && -z "$(awk -F'\t' '$1 ~ /^pp-pc/' "$FAKE/instances")" ]] && ! grep -q 'delete.*pp-driver' "$FAKE/calls"; then ok "run end: measured VMs deleted, driver kept"
else bad "run end delete" "$(cat "$FAKE/instances")"; fi

if grep -q 'raw/run.zone.uneven' <<<"$(grep 'lib rsync' "$T/steps.log")" && [[ -f "$LAB_RESULTS/raw/run.zone.uneven/driver.txt" ]] && grep -q 'run.zone.uneven.raw' "$T/state/timeline.tsv"; then
	ok "run keeps raw evidence per set (facts, journals, samples pulled) with a UTC step timeline"
else bad "raw evidence" "$(grep 'lib rsync' "$T/steps.log" | head -2)"; fi

newcase; stubcamp
printf 'echo "FAILED pc01: apt lock held"; echo "FAILED pc02: apt lock held"; echo "FAILED pc03: apt lock held"; exit 1\n' >"$T/hook-install"
GCP_SCALE_NS="" GCP_LAYOUTS=zone bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 3 ]] && grep -q 'STOP' "$LAB_RESULTS/BLOCKERS.md" && grep -q 'apt lock held' "$LAB_RESULTS/BLOCKERS.md" &&
	[[ $(nsteps '^e23') == 0 && -z "$(awk -F'\t' '$1 ~ /^pp-pc/' "$FAKE/instances")" ]] && ! grep -q 'delete.*pp-driver' "$FAKE/calls"; then
	ok "same install error on 3 VMs in a row: stops, BLOCKERS.md, measured VMs deleted"
else bad "3 errors stop" "rc=$rc e23=$(nsteps '^e23') blockers=$(cat "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null) inst=$(cat "$FAKE/instances")"; fi

newcase; stubcamp
GCP_SCALE_NS="4 8" GCP_LAYOUTS=zone GCP_SETS=even bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
grow="$(grep 'instances create' "$FAKE/calls" | grep -c 'pp-pc14 pp-pc15 pp-pc16 pp-pc17')"
if [[ $rc == 0 && $(nsteps '^e24 $') == 2 && $grow == 1 && $(ncalls 'create pp-pc10') == 1 && "$(tail -1 "$LAB_RESULTS/sets.tsv")" == $'scale\tpc00,pc10,pc11,pc12,pc13,pc14,pc15,pc16,pc17\tzone' ]]; then
	ok "run E24 after E23: N=4 then N=8 grown in place (only pc14-17 created), sets.tsv set scale"
else bad "E24 scale block" "rc=$rc e24=$(nsteps '^e24 $') grow=$grow out=$(tail -3 "$T/out")"; fi

# --- Ray watchdog -------------------------------------------------------------
newcase; stubcamp
printf 'pc00\t10.80.1.2\tlab\npc01\t10.80.1.3\tlab\n' >"$LAB_RESULTS/hosts.tsv"
export RAYWATCH_CHECK_CMD="false" RAYWATCH_RESTART_CMD="echo restart >>$T/steps.log" RAYWATCH_INTERVAL=1 RAYWATCH_TIMEOUT=1
bash "$GCP/raywatch.sh" guard GT50_10-ray -- sleep 3 >"$T/out" 2>&1; rc=$?
if [[ $rc == 3 && $(grep -c 'RAY-STALL' "$LAB_RESULTS/BLOCKERS.md") -ge 1 ]] && grep -q 'GT50_10-ray.*skipped' "$LAB_RESULTS/BLOCKERS.md" && [[ $(nsteps '^restart') == 1 ]]; then
	ok "Ray status times out twice on one point: RAY-STALL logged, arm skipped (exit 3), run continues"
else bad "ray stall" "rc=$rc blockers=$(cat "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null) restarts=$(nsteps '^restart')"; fi
export RAYWATCH_CHECK_CMD="true"
bash "$GCP/raywatch.sh" guard GT50_10-ray -- true >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 ]]; then ok "Ray healthy: guarded point runs, exit 0"; else bad "ray healthy" "rc=$rc"; fi
unset RAYWATCH_CHECK_CMD RAYWATCH_RESTART_CMD RAYWATCH_INTERVAL RAYWATCH_TIMEOUT

# --- local backend ------------------------------------------------------------
newcase; stubcamp
unset RP_ON_DRIVER
cat >"$T/ubulab" <<'EOF'
#!/usr/bin/env bash
echo "ubulab $*" >>"$T/steps.log"
EOF
chmod +x "$T/ubulab"
# the lab's scan: 5 PCs; a fake container runtime records the CPU quotas
printf 'pc%02d\t10.0.0.%d\tlab\n' 0 1 1 2 2 3 3 4 4 5 >"$LAB_RESULTS/hosts.tsv"
fakert() { printf '#!/usr/bin/env bash\necho "rt $*" >>"$T/steps.log"\n' >"$T/bin/fakert"; chmod +x "$T/bin/fakert"; }
fakert
printf 'echo "E23_WORKLOADS=${E23_WORKLOADS:-unset}" >>"$T/steps.log"\n' >"$T/hook-e23"
export RP_LOCAL_LAB="$T/ubulab" RP_LOCAL_EXEC="env -i PATH=$PATH T=$T bash -c" RP_LOCAL_CAMP="$S" RP_LOCAL_LAB_RESULTS="$LAB_RESULTS" RP_LOCAL_GCP="$GCP" RP_LOCAL_RT=fakert
E23_WORKLOADS=GT5_2 RUN_PAPER_BACKEND=local GCP_SCALE_NS="" GCP_LAYOUTS=zone bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
RUN_PAPER_BACKEND=local bash "$GCP/run-paper.sh" quota >>"$T/out" 2>&1
RUN_PAPER_BACKEND=local bash "$GCP/run-paper.sh" nothing-left >>"$T/out" 2>&1
if [[ $rc == 0 && ! -s "$FAKE/calls" && $(nsteps '^ubulab up') -ge 1 && $(nsteps '^e23') -ge 1 ]]; then ok "RUN_PAPER_BACKEND=local: no gcloud call at all"
else bad "local backend" "rc=$rc calls=$(cat "$FAKE/calls") out=$(tail -5 "$T/out")"; fi
q_un="$(awk -F'\t' '$1 == "uneven" { printf "%s ", $4 }' "$LAB_RESULTS/cpu-quota.tsv" 2>/dev/null)"
if [[ $q_un == "cpus=2 cpus=4 cpus=4 cpus=2 cpus=1 " && $(nsteps '^rt update --cpus 4 ubu2') -ge 1 && $(nsteps '^E23_WORKLOADS=GT5_2$') -ge 1 ]]; then
	ok "local backend: CPU quota per PC of the set applied and logged; E23_* knobs reach the driver"
else bad "local backend quota/env" "quota=$q_un steps=$(grep -E '^(rt|E23_)' "$T/steps.log" | head -5)"; fi
# a set larger than the lab stops with the reason, no quota touched
newcase; stubcamp
unset RP_ON_DRIVER
printf '#!/usr/bin/env bash\n' >"$T/ubulab"; chmod +x "$T/ubulab"
printf 'pc%02d\t10.0.0.%d\tlab\n' 0 1 1 2 2 3 >"$LAB_RESULTS/hosts.tsv"
fakert
export RP_LOCAL_LAB="$T/ubulab" RP_LOCAL_EXEC="env -i PATH=$PATH T=$T bash -c" RP_LOCAL_LAB_RESULTS="$LAB_RESULTS" RP_LOCAL_CAMP="$S" RP_LOCAL_RT=fakert
RUN_PAPER_BACKEND=local GCP_SCALE_NS="" GCP_LAYOUTS=zone bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 3 && $(grep -c 'set uneven needs 5 PCs, the lab has 3' "$T/out") -ge 1 ]] && ! grep -q '^rt ' "$T/steps.log" 2>/dev/null; then
	ok "local backend: a set larger than the lab stops with the reason, no quota changed"
else bad "local backend lab too small" "rc=$rc out=$(tail -3 "$T/out")"; fi
unset RP_LOCAL_LAB RP_LOCAL_EXEC RP_LOCAL_CAMP RP_LOCAL_LAB_RESULTS RP_LOCAL_GCP RP_LOCAL_RT

# run: the E23 budget sees every set block; the campaign file is there before
# the first e23 call and lists each layout x set x profile; smoke removes it
newcase; stubcamp
printf '[[ -f "$T/camp1" ]] || cp "$LAB_RESULTS/e23-campaign.tsv" "$T/camp1" 2>/dev/null || touch "$T/camp1"\n' >"$T/hook-e23"
GCP_SCALE_NS="" GCP_LAYOUTS="zone regions" GCP_SETS="uneven even" bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
blk="$(awk -F'\t' 'NR > 1 { print $1 "/" $2 }' "$T/camp1" | sort -u | paste -sd' ')"
np="$(awk -F'\t' 'NR > 1 && $1 == "regions" && $2 == "even"' "$T/camp1" | wc -l)"
bash "$GCP/run-paper.sh" _inner smoke >>"$T/out" 2>&1
if [[ $rc == 0 && $blk == "regions/even regions/uneven zone/even zone/uneven" && $np -ge 2 && $(head -1 "$T/camp1") == $'layout\tset\tpcs\tprofile\tdelay_ms' && ! -f $LAB_RESULTS-smoke/e23-campaign.tsv ]]; then
	ok "run writes the E23 campaign file (every layout x set x profile) before the first block; the smoke has none"
else bad "e23 campaign file" "rc=$rc blocks=[$blk] regions/even profiles=$np head=$(head -1 "$T/camp1") smoke-has=$([[ -f $LAB_RESULTS-smoke/e23-campaign.tsv ]] && echo yes)"; fi

# smoke: e23 gets its one point and one repeat as flags (e23.sh overwrites
# E23_WORKLOADS from the environment)
newcase; stubcamp
bash "$GCP/run-paper.sh" _inner smoke >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 && $(nsteps '^e23 --workloads GT50_10 --repeats 1$') == 1 ]]; then ok "smoke runs e23 with --workloads GT50_10 --repeats 1"
else bad "smoke e23 flags" "rc=$rc e23=$(grep '^e23' "$T/steps.log")"; fi

# stage.sh before calibrate; a preflight FAIL is a NOTE, the run goes on
newcase; stubcamp
GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
st_line="$(grep -n '^stage' "$T/steps.log" | head -1 | cut -d: -f1)" cal_line="$(grep -n '^calibrate' "$T/steps.log" | head -1 | cut -d: -f1)"
if [[ $rc == 0 && -n $st_line && -n $cal_line && $st_line -lt $cal_line ]] && grep -q 'NOTE run.zone.uneven PREFLIGHT pc04 FAIL' "$LAB_RESULTS/BLOCKERS.md" && [[ -f $LAB_RESULTS/preflight-run.zone.uneven.txt ]]; then
	ok "run stages the workload files before calibrate; a preflight FAIL is a NOTE and the run goes on"
else bad "stage/preflight" "rc=$rc stage=$st_line cal=$cal_line blockers=$(tail -2 "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null)"; fi


# --- FIX-4: build version, fetch twice, shape errors, the long run's plan and
# backstops, the overhead measurements -------------------------------------

# build-version.sh: the commit the Makefile stamps into the binary
newcase
vr="$T/vr"
mkdir -p "$vr/src"
echo 'package main' >"$vr/src/a.go"
git -C "$vr" init -q && git -C "$vr" add -A && git -C "$vr" -c user.name=t -c user.email=t@example.invalid commit -qm one
sha="$(git -C "$vr" rev-parse --short=7 HEAD)"
v1="$(bash "$REPO/scripts/build-version.sh" "$vr" 2>&1)"
echo '// edit' >>"$vr/src/a.go"
v2="$(bash "$REPO/scripts/build-version.sh" "$vr" 2>&1)"
mkdir -p "$T/nogit"
v3="$(GIT_CEILING_DIRECTORIES="$T" bash "$REPO/scripts/build-version.sh" "$T/nogit" 2>/dev/null)"
if [[ $v1 == "dev-$sha" && $v2 == "dev-$sha-dirty" && $v3 == dev ]]; then ok "build-version.sh: dev-<commit> clean, -dirty after a src edit, dev outside git"
else bad "build-version" "clean=[$v1] want dev-$sha; dirty=[$v2]; nogit=[$v3]"; fi
mk="$(make --no-print-directory -n -C "$REPO" build 2>/dev/null | grep 'go build' || true)"
if [[ $mk == *"-X main.version=dev-"* ]]; then ok "make build stamps main.version with the checkout's commit"
else bad "make build version" "recipe: $mk"; fi

# shape.sh: a bad argument says which and exits non-zero, no qdisc touched
newcase
bash "$GCP/shape.sh" apply cable --iface eth9 --bogus >"$T/out" 2>&1; rc=$?
if [[ $rc != 0 ]] && grep -q 'unknown argument --bogus' "$T/out" && [[ ! -s $FAKE/tc-eth9 ]]; then ok "shape.sh apply with an unknown flag: exit $rc, names it, no qdisc"
else bad "shape bad flag" "rc=$rc out=$(head -2 "$T/out") tc=$(cat "$FAKE/tc-eth9" 2>/dev/null)"; fi
bash "$GCP/shape.sh" apply cable --iface eth9 --delay-ms >"$T/out" 2>&1; rc=$?
if [[ $rc != 0 ]] && grep -q -- '--delay-ms needs a value' "$T/out" && [[ ! -s $FAKE/tc-eth9 ]]; then ok "shape.sh apply --delay-ms without a value: exit $rc, says so, no qdisc"
else bad "shape missing value" "rc=$rc out=$(head -2 "$T/out")"; fi

# the network step: a shape apply that fails on the PCs fails the step (it
# used to be swallowed and the baseline measured an unshaped link)
newcase; stubcamp
touch "$T/fail-shape"
GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 3 ]] && grep -q 'shape apply' "$LAB_RESULTS/BLOCKERS.md" && [[ $(nsteps '^e23 $') == 0 ]]; then ok "network baseline: a failing shape apply fails the step (3 tries, stop), no E23 on an unshaped link"
else bad "network shape failure" "rc=$rc e23=$(nsteps '^e23 $') blockers=$(tail -2 "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null)"; fi

# fetch twice (local backend): both tarballs carry the bundle; a failing
# collect.sh still packs the results, without it, and says so
newcase; stubcamp
unset RP_ON_DRIVER
export HOME="$T/home"
mkdir -p "$HOME"
fakert
cat >"$T/hook-collect" <<'EOF'
to=""
while (($#)); do case "$1" in --to) to="$2"; shift 2 ;; *) shift ;; esac; done
to="${to:-$HOME/Documents/pipedpeer/lab-bundle}"
if [[ -d $to && -n "$(ls -A "$to")" ]]; then echo "Error: target directory '$to' exists and is not empty" >&2; exit 1; fi
[[ -f $T/collect-fails ]] && { echo "ANALYSIS-FAILED: stub" >&2; exit 1; }
mkdir -p "$to"; echo manifest >"$to/MANIFEST.sha256"
EOF
echo '{"run_id":"r1"}' >"$LAB_RESULTS/runs.jsonl"
export RP_LOCAL_RT=fakert RP_LOCAL_LAB_RESULTS="$LAB_RESULTS"
RUN_PAPER_BACKEND=local bash "$GCP/run-paper.sh" fetch >"$T/out1" 2>&1; rc1=$?
tar tzf "$(sed -n 's/^PACKED //p' "$T/out1")" >"$T/list1" 2>/dev/null
sleep 1
RUN_PAPER_BACKEND=local bash "$GCP/run-paper.sh" fetch >"$T/out2" 2>&1; rc2=$?
p1="$(sed -n 's/^PACKED //p' "$T/out1")" p2="$(sed -n 's/^PACKED //p' "$T/out2")"
b1="$(grep -c '^lab-bundle/MANIFEST.sha256$' "$T/list1")" b2="$(tar tzf "$p2" 2>/dev/null | grep -c '^lab-bundle/MANIFEST.sha256$')"
if [[ $rc1 == 0 && $rc2 == 0 && -n $p1 && -n $p2 && $p1 != "$p2" && $b1 == 1 && $b2 == 1 ]] && ! grep -q 'collect.sh failed' "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null; then
	ok "fetch twice: two tarballs, each with the lab bundle (collect.sh gets a fresh folder each time)"
	# M6: the second fetch removes the first tarball and bundle (each holds all results so far)
	if [[ ! -e $p1 && $(find "$HOME" -maxdepth 1 -name 'pp-results-*' | wc -l) == 1 && $(find "$HOME/Documents/pipedpeer" -maxdepth 1 -name 'lab-bundle-*' | wc -l) == 1 ]]; then
		ok "fetch twice: only the newest tarball and lab bundle stay on the driver (disk does not fill)"
	else bad "fetch cleanup" "tarballs=$(find "$HOME" -maxdepth 1 -name 'pp-results-*' | wc -l) bundles=$(find "$HOME/Documents/pipedpeer" -maxdepth 1 -name 'lab-bundle-*' | wc -l)"; fi
else bad "fetch twice" "rc=$rc1/$rc2 p1=$p1 p2=$p2 bundle=$b1/$b2 blockers=$(cat "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null)"; fi
touch "$T/collect-fails"
RUN_PAPER_BACKEND=local bash "$GCP/run-paper.sh" fetch >"$T/out3" 2>&1; rc3=$?
p3="$(sed -n 's/^PACKED //p' "$T/out3")"
if [[ $rc3 == 0 && -n $p3 ]] && tar tzf "$p3" | grep -q 'runs.jsonl' && ! tar tzf "$p3" | grep -q '^lab-bundle/' && grep -q 'collect.sh failed' "$LAB_RESULTS/BLOCKERS.md"; then
	ok "fetch with a failing collect.sh: results packed without the bundle, BLOCKERS says so"
else bad "fetch collect fails" "rc=$rc3 p3=$p3 blockers=$(cat "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null)"; fi
unset RP_LOCAL_RT RP_LOCAL_LAB_RESULTS
export HOME="$ORIG_HOME"

# the plan: the up-front estimate names every part of the run with its hours
# and cost; config's backstops fit it with 50 % margin; the cost stop stays
newcase
out="$(bash "$GCP/run-paper.sh" estimate 2>&1)"; rc=$?
tl="$(grep '^PLAN-TOTAL ' <<<"$out")"
kv() { sed -n "s/.* $1=\([0-9.]*\).*/\1/p" <<<"$tl"; }
tot="$(kv hours)"
if [[ $rc == 0 && ! -s $FAKE/calls ]] && awk -v t="$tot" 'BEGIN { exit !(t + 0 >= 40) }' &&
	[[ -n $(kv e5) && -n $(kv e23) && -n $(kv ablation) && -n $(kv e24) && -n $(kv usd) ]] &&
	awk -v i="$(kv inr)" 'BEGIN { exit !(i + 0 > 0 && i + 0 < 18000) }'; then
	ok "run-paper.sh estimate: PLAN-TOTAL $tot h with E5, E23 (ablation), E24, USD and INR under the cost stop; no gcloud"
else bad "estimate" "rc=$rc calls=$(cat "$FAKE/calls") total=[$tl]"; fi
cfg="$(bash -c 'source "$1/config.sh"; printf "%s %s %s\n" "$GCP_DRIVER_MAX_RUN" "$GCP_COST_STOP_INR" "$GCP_E23_BUDGET_H"' _ "$GCP")"
read -r drun cstop ecap <<<"$cfg"
if [[ $cstop == 18000 ]] && awk -v d="${drun%h}" -v t="$tot" -v c="$ecap" -v e="$(kv e23)" 'BEGIN { exit !(d >= 168 && d >= 1.5 * t && c >= e) }'; then
	ok "config: driver backstop $drun >= 7 days and >= 1.5 x the plan; E23 cap $ecap h >= the plan's E23; cost stop 18000 INR"
else bad "config backstops" "driver=$drun stop=$cstop e23cap=$ecap plan=$tot e23=$(kv e23)"; fi
blk="$(sed -n 's/^PLAN-BLOCK zone uneven hours=\([0-9.]*\).*/\1/p' <<<"$out")"
bash "$GCP/vms.sh" create uneven zone >/dev/null 2>&1
d00="$(grep 'instances create pp-pc00 ' "$FAKE/calls" | sed -n 's/.*--max-run-duration=\([0-9]*\)h.*/\1/p')"
d01="$(grep 'instances create .*pp-pc01' "$FAKE/calls" | sed -n 's/.*--max-run-duration=\([0-9]*\)h.*/\1/p')"
if [[ -n $d00 && -n $d01 && -n $blk ]] && awk -v a="$d00" -v b="$d01" -v t="$tot" -v k="$blk" 'BEGIN { exit !(a >= 1.5 * t && b >= 1.5 * k && b < a) }'; then
	ok "vms.sh create: pc00 lives the whole run ($d00 h >= 1.5 x $tot h), a set's peers their block + 50 % ($d01 h >= 1.5 x $blk h)"
else bad "vm backstops" "pc00=$d00 pc01=$d01 plan=$tot block=$blk calls=$(grep 'instances create' "$FAKE/calls" | cut -c1-200)"; fi

# run: e23 gets the run's cap; status shows the plan and an ETA in hours
newcase; stubcamp
printf 'echo "E23_BUDGET_H=${E23_BUDGET_H:-unset}" >>"$T/steps.log"\n' >"$T/hook-e23"
GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
echo "$(($(date +%s) - 7200))" >"$T/state/started"
# status asks systemd --user about the run's unit: a stand-in answers here
printf '#!/usr/bin/env bash
echo "systemctl $*" >>"$T/steps.log"; echo inactive
' >"$T/bin/systemctl"
chmod +x "$T/bin/systemctl"
st="$(bash "$GCP/run-paper.sh" status 2>&1)"
eta="$(sed -n 's/^RUNS .* ETA=\([0-9.]*\) h.*/\1/p' <<<"$st")"
if [[ $rc == 0 && $(nsteps '^E23_BUDGET_H=32$') -ge 1 ]] && grep -q '^PLAN total=' <<<"$st" && [[ -n $eta ]]; then
	ok "run: e23 runs under the run's cap (E23_BUDGET_H=32); status prints the plan and an ETA in hours ($eta h)"
else bad "cap/status" "rc=$rc cap=$(grep '^E23_BUDGET_H' "$T/steps.log") status=$st"; fi

# after calibrate the driver's own estimate replaces config's plan; a set
# block whose E23 points were all cut is skipped (no VMs), the others run
est_hook() {
	cat >"$T/hook-e23" <<'EOF'
if [[ ${1:-} == --estimate ]]; then
	echo "E23-ABLATION floor 0.25x and 4x on uneven x lan: +0.8 h of the estimate"
	echo "E23-BLOCK zone uneven lan points=18 runs=600 hours=8.40 reps=x"
	[[ -f $T/even-planned ]] && echo "E23-BLOCK zone even lan points=18 runs=500 hours=7.00 reps=x (another block)"
	echo "E23-FEAT-ESTIMATE runs=215 hours=1.68 after cuts"
	echo "E23-TOTAL-ESTIMATE hours=8.4 (base 6.7 + feat 1.68)"
fi
EOF
}
newcase; stubcamp; est_hook
GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS="uneven even" bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 && $(ncalls 'create pp-pc05') == 0 && $(nsteps '^e23 $') == 1 ]] && grep -q 'NOTE .*zone even.*skipped' "$LAB_RESULTS/BLOCKERS.md" && grep -q 'driver estimate' "$T/state/plan.txt"; then
	ok "driver estimate: a block with no E23 point left is skipped (no VMs, NOTE); the plan is the driver's"
else bad "skip empty block" "rc=$rc pc05=$(ncalls 'create pp-pc05') e23=$(nsteps '^e23 $') plan=$(head -3 "$T/state/plan.txt" 2>/dev/null) blockers=$(cat "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null)"; fi
newcase; stubcamp; est_hook
touch "$T/even-planned"
GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS="uneven even" bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 && $(ncalls 'create pp-pc05') == 1 && $(nsteps '^e23 $') == 2 ]]; then ok "driver estimate with points in every block: every block runs"
else bad "no skip" "rc=$rc pc05=$(ncalls 'create pp-pc05') e23=$(nsteps '^e23 $')"; fi

# the overhead measurements: once, in the first block, after E5 and before
# the first E23 (pc00 otherwise idle); 40 interception runs; smoke a short
# version; a failure is a NOTE and the run goes on
newcase; stubcamp
GCP_SCALE_NS="" GCP_LAYOUTS="zone regions" GCP_SETS="uneven even" bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
ov="$(grep -n '^overhead' "$T/steps.log" | head -1 | cut -d: -f1)" e5l="$(grep -n '^e5' "$T/steps.log" | head -1 | cut -d: -f1)" e23l="$(grep -n '^e23 $' "$T/steps.log" | head -1 | cut -d: -f1)"
if [[ $rc == 0 && $(nsteps '^overhead') == 1 && -n $ov && -n $e5l && -n $e23l && $e5l -lt $ov && $ov -lt $e23l ]] && grep -q '^overhead .*--repeat 40' "$T/steps.log"; then
	ok "run: overhead.sh once, after E5 and before the first E23, --repeat 40"
else bad "overhead in run" "rc=$rc n=$(nsteps '^overhead') lines e5=$e5l ov=$ov e23=$e23l args=$(grep '^overhead' "$T/steps.log")"; fi
newcase; stubcamp
printf 'exit 1\n' >"$T/hook-overhead"
bash "$GCP/run-paper.sh" _inner smoke >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 && $(nsteps '^overhead .*--repeat 3') == 1 && $(nsteps '^e23 --workloads') == 1 ]] && grep -q 'NOTE .*overhead' "$LAB_RESULTS-smoke/BLOCKERS.md"; then
	ok "smoke: a short overhead run (--repeat 3); its failure is a NOTE, E23 still runs"
else bad "overhead smoke" "rc=$rc ov=$(grep '^overhead' "$T/steps.log") e23=$(nsteps '^e23 --workloads') blockers=$(cat "$LAB_RESULTS-smoke/BLOCKERS.md" 2>/dev/null)"; fi

# FIX-5 rows (review of the hand-over): gcp_fix5_rows.sh
# shellcheck source=scripts/campaign/test/gcp_fix5_rows.sh
source "$(dirname "${BASH_SOURCE[0]}")/gcp_fix5_rows.sh"
# FIX-6 rows (second review of the hand-over): gcp_fix6_rows.sh
# shellcheck source=scripts/campaign/test/gcp_fix6_rows.sh
source "$(dirname "${BASH_SOURCE[0]}")/gcp_fix6_rows.sh"

printf '\n%s passed, %s failed\n' "$pass" "$fail"
((fail == 0))
