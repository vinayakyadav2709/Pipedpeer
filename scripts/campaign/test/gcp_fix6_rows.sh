#!/usr/bin/env bash
# gcp_fix6_rows.sh: rows of gcp_test.sh from the second review of the
# hand-over: the run never starts beside the smoke or on VMs it did not
# create, vms.sh never reuses a VM made for something else, clear-smoke,
# status lists the measured VMs, a job's pid must still be the job, the cost
# estimate counts extras, the driver's whole life and the smoke.
# Sourced by gcp_test.sh (its helpers and fakes); not run alone.
# shellcheck disable=SC2016,SC2030,SC2031,SC2154,SC2317

# unitstub: systemd --user on the driver: is-active reads $T/unit-active,
# stop removes it, systemd-run only logs (nothing is started)
unitstub() {
	cat >"$T/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
echo "systemctl $*" >>"$T/steps.log"
case " $* " in
*" is-active "*) if [[ -f $T/unit-active ]]; then echo active; exit 0; fi; echo inactive; exit 3 ;;
*" stop "*) rm -f "$T/unit-active" ;;
esac
exit 0
EOF
	printf '#!/usr/bin/env bash\necho "systemd-run $*" >>"$T/steps.log"\n' >"$T/bin/systemd-run"
	printf '#!/usr/bin/env bash\nexit 0\n' >"$T/bin/journalctl"
	chmod +x "$T/bin/systemctl" "$T/bin/systemd-run" "$T/bin/journalctl"
	: >"$T/steps.log"
}
# smokevms: what a smoke that died before its end left: pc00, pc02 (east),
# pc03 (west) with the smoke's labels and 4 h backstop, in the smoke's events
smokevms() {
	local now n
	now=$(date +%s)
	printf 'pp-pc00\tus-central1-a\t10.80.1.10\tRUNNING\tpp-lab=measured,pp_phase=smoke,pp_layout=all,pp_set=all,pp_region=us-central1,pp_life=4h\n' >>"$FAKE/instances"
	printf 'pp-pc02\tus-east1-b\t10.80.2.10\tRUNNING\tpp-lab=measured,pp_phase=smoke,pp_layout=smoke,pp_set=smoke,pp_region=us-east1,pp_life=4h\n' >>"$FAKE/instances"
	printf 'pp-pc03\tus-west1-b\t10.80.3.10\tRUNNING\tpp-lab=measured,pp_phase=smoke,pp_layout=smoke,pp_set=smoke,pp_region=us-west1,pp_life=4h\n' >>"$FAKE/instances"
	mkdir -p "$LAB_RESULTS-smoke"
	for n in pp-pc00 pp-pc02 pp-pc03; do printf '%s\tcreate\t%s\t4\n' "$((now - 7200))" "$n" >>"$LAB_RESULTS-smoke/gcp-vm-events.tsv"; done
}
# ondriver: the driver-side calls run here (RP_ON_DRIVER), run state in $T/state
ondriver() { export RP_ON_DRIVER=1 RP_STATE="$T/state"; }
nsysrun() { grep -c '^systemd-run' "$T/steps.log" || true; }

# --- H1: run refuses while the smoke runs or its VMs are left -------------------
newcase; unitstub; ondriver
mkdir -p "$T/state-smoke"; date +%s >"$T/state-smoke/started"; touch "$T/unit-active"
out="$(bash "$GCP/run-paper.sh" _start run 2>&1)"; rc=$?
if [[ $rc == 3 && $out == *SMOKE-STILL-RUNNING* && $out == *"run-paper.sh clear-smoke"* && $(nsysrun) == 0 && ! -f $T/state/started ]]; then
	ok "run while the smoke's unit is active: SMOKE-STILL-RUNNING with the clean-up command, nothing started (exit 3)"
else bad "run beside smoke" "rc=$rc out=$out sysrun=$(nsysrun)"; fi
newcase; unitstub; ondriver
mkdir -p "$T/state"; date +%s >"$T/state/started"; touch "$T/unit-active"
out="$(bash "$GCP/run-paper.sh" _start run 2>&1)"; rc=$?
if [[ $rc == 0 && $out == *"ALREADY-RUNNING run"* && $(nsysrun) == 0 ]]; then ok "run while the run's own unit is active: ALREADY-RUNNING run, no second unit"
else bad "run already running" "rc=$rc out=$out"; fi

newcase; unitstub; ondriver; smokevms
mkdir -p "$T/state-smoke"; date +%s >"$T/state-smoke/started"
out="$(bash "$GCP/run-paper.sh" _start run 2>&1)"; rc=$?
if [[ $rc == 3 && $out == *LEFTOVER-VMS* && $out == *pp-pc00* && $out == *pp-pc02* && $out == *pp-pc03* && $out == *"run-paper.sh clear-smoke"* && $(nsysrun) == 0 ]]; then
	ok "run with the smoke's VMs still up (smoke died before its end): LEFTOVER-VMS lists them and the command, nothing started"
else bad "run on leftovers" "rc=$rc out=$out sysrun=$(nsysrun)"; fi
newcase; unitstub; ondriver
out="$(bash "$GCP/run-paper.sh" _start run --setenv=GCP_SETS=uneven 2>&1)"; rc=$?
if [[ $rc == 0 && $out == *"STARTED run"* ]] && grep -q '^systemd-run .*--unit=pp-paper-run.*--setenv=GCP_SETS=uneven .*_inner run$' "$T/steps.log"; then
	ok "run with no smoke unit and no VM left: STARTED, the unit gets the settings"
else bad "run clean start" "rc=$rc out=$out steps=$(cat "$T/steps.log")"; fi
newcase; unitstub; ondriver
mkdir -p "$T/state"; date +%s >"$T/state/started"
printf 'pp-pc00\tus-central1-a\t10.80.1.10\tRUNNING\tpp-lab=measured,pp_phase=run,pp_layout=all,pp_set=all,pp_region=us-central1,pp_life=64h\n' >"$FAKE/instances"
printf '%s\tcreate\tpp-pc00\t4\n' "$(date +%s)" >"$LAB_RESULTS/gcp-vm-events.tsv"
out="$(bash "$GCP/run-paper.sh" _start run 2>&1)"; rc=$?
if [[ $rc == 0 && $out == *"STARTED run"* && $out != *LEFTOVER* ]]; then ok "run again after its unit died: its own pc00 is no leftover, the run resumes"
else bad "run resume start" "rc=$rc out=$out"; fi

# the same refusal from Cloud Shell (the driver answers over ssh)
newcase; unitstub; touch "$FAKE/ssh-exec"; ln -s "$REPO" "$FAKE/drvhome/Pipedpeer"
mkdir -p "$T/lab-smoke/gcp-run"; date +%s >"$T/lab-smoke/gcp-run/started"; touch "$T/unit-active"
out="$(timeout 30 bash "$GCP/run-paper.sh" run 2>&1)"; rc=$?
if [[ $rc != 0 && $out == *SMOKE-STILL-RUNNING* && $(nsysrun) == 0 ]]; then ok "run from Cloud Shell while the smoke runs: refused with a non-zero exit"
else bad "run cloud refusal" "rc=$rc out=$(tail -4 <<<"$out")"; fi

# --- H1: clear-smoke stops the smoke and deletes its VMs, never the run's ----------
newcase; unitstub; touch "$FAKE/ssh-exec"; ln -s "$REPO" "$FAKE/drvhome/Pipedpeer"; smokevms
mkdir -p "$T/lab-smoke/gcp-run"; date +%s >"$T/lab-smoke/gcp-run/started"; touch "$T/unit-active"
out="$(timeout 30 bash "$GCP/run-paper.sh" clear-smoke 2>&1)"; rc=$?
if [[ $rc == 0 && $out == *CLEAR-SMOKE-OK* && ! -f $T/unit-active && -z "$(awk -F'\t' '$1 ~ /^pp-pc/' "$FAKE/instances")" ]] &&
	grep -q 'systemctl --user stop pp-paper-run' "$T/steps.log" && [[ $(grep -c $'\tdelete\t' "$T/lab-smoke/gcp-vm-events.tsv") == 3 ]]; then
	ok "clear-smoke: stops the smoke's unit, deletes its VMs (in the smoke's events), CLEAR-SMOKE-OK"
else bad "clear-smoke" "rc=$rc out=$(tail -4 <<<"$out") inst=$(cut -f1 "$FAKE/instances" | paste -sd' ')"; fi
newcase; unitstub; ondriver; smokevms
mkdir -p "$T/state"; date +%s >"$T/state/started"; touch "$T/unit-active"
out="$(bash "$GCP/run-paper.sh" _clear_smoke 2>&1)"; rc=$?
if [[ $rc == 3 && $out == *REFUSED* && -f $T/unit-active && $(grep -c '^pp-pc' "$FAKE/instances") == 3 ]] && ! grep -q 'instances delete' "$FAKE/calls"; then
	ok "clear-smoke once the run has started: REFUSED, the run's unit and VMs untouched"
else bad "clear-smoke refused" "rc=$rc out=$out"; fi

# --- H1: vms.sh never reuses a VM made for another phase, set, zone or backstop -----
newcase
printf 'pp-pc02\tus-east1-b\t10.80.2.10\tRUNNING\tpp-lab=measured,pp_phase=smoke,pp_layout=smoke,pp_set=smoke,pp_region=us-east1,pp_life=4h\n' >"$FAKE/instances"
out="$(bash "$GCP/vms.sh" create uneven zone 2>&1)"; rc=$?
z="$(awk -F'\t' '$1 == "pp-pc02" { print $2 }' "$FAKE/instances")"
if [[ $rc == 0 && $out == *"VM-REPLACED pp-pc02"* && $(ncalls 'instances delete pp-pc02') == 1 && $z == us-central1-a ]] &&
	[[ $(awk -F'\t' '$3 == "pp-pc02" { printf "%s ", $2 }' "$LAB_RESULTS/gcp-vm-events.tsv") == "delete create " ]]; then
	ok "vms.sh create: the smoke's pc02 (east, smoke labels) is deleted and made again for the run in the zone layout's zone"
else bad "vms replace smoke vm" "rc=$rc out=$out zone=$z"; fi
newcase
printf 'pp-pc00\tus-central1-a\t10.80.1.10\tRUNNING\tpp-lab=measured,pp_phase=run,pp_layout=all,pp_set=all,pp_region=us-central1,pp_life=4h\n' >"$FAKE/instances"
out="$(bash "$GCP/vms.sh" create uneven zone 2>&1)"; rc=$?
life="$(awk -F'\t' '$1 == "pp-pc00" { print $5 }' "$FAKE/instances" | grep -o 'pp_life=[0-9]*h')"
if [[ $rc == 0 && $out == *"VM-REPLACED pp-pc00"* && -n $life && $life != pp_life=4h ]]; then ok "vms.sh create: a pc00 with another backstop (4 h) is not reused; made again with the run's ($life)"
else bad "vms replace lifetime" "rc=$rc out=$out life=$life"; fi
newcase
bash "$GCP/vms.sh" create uneven zone >/dev/null 2>&1
l00="$(awk -F'\t' '$1 == "pp-pc00" { print $5 }' "$FAKE/instances")" l01="$(awk -F'\t' '$1 == "pp-pc01" { print $5 }' "$FAKE/instances")"
bash "$GCP/vms.sh" delete pp-pc01 pp-pc02 pp-pc03 pp-pc04 >/dev/null 2>&1
printf 'zone\tuneven\t90\nregions\teven\t90\n' >"$T/blocks"
out="$(GCP_PLAN_BLOCKS="$T/blocks" bash "$GCP/vms.sh" create even regions 2>&1)"; rc=$?
if [[ $rc == 0 && $out != *VM-REPLACED* && $(ncalls 'instances create pp-pc00') == 1 && $(ncalls 'instances delete pp-pc00') == 0 &&
	$l00 == *pp_phase=run*pp_layout=all*pp_set=all*pp_region=us-central1*pp_life=*h* && $l01 == *pp_phase=run*pp_layout=zone*pp_set=uneven*pp_region=us-central1*pp_life=*h* ]]; then
	ok "vms.sh create: VMs carry phase/layout/set/region/backstop labels; pc00 is kept across sets and layouts even after the plan changed"
else bad "vms keep pc00" "rc=$rc out=$out l00=$l00 l01=$l01 c00=$(ncalls 'instances create pp-pc00')"; fi

# --- H1: status lists the measured VMs ------------------------------------------------
newcase; unitstub; ondriver; smokevms
mkdir -p "$T/state-smoke"; date +%s >"$T/state-smoke/started"
s1="$(RP_DRIVER_START_S="$(date +%s)" bash "$GCP/run-paper.sh" _status smoke 2>&1)"
: >"$FAKE/instances"
s2="$(RP_DRIVER_START_S="$(date +%s)" bash "$GCP/run-paper.sh" _status smoke 2>&1)"
if grep -q '^MEASURED-VMS .*pp-pc00.*pp-pc02.*pp-pc03' <<<"$s1" && grep -qx 'MEASURED-VMS none' <<<"$s2"; then
	ok "status: MEASURED-VMS lists the measured VMs still up; none when they are gone"
else bad "status vms" "s1=$(grep MEASURED <<<"$s1") s2=$(grep MEASURED <<<"$s2")"; fi

# --- M3: a job's pid is the job only while its command line says so ------------------
newcase; mkdir -p "$T/jobs"; echo "=== fetch started" >"$T/jobs/fetch.log"
sleep 60 &
fp=$!
echo "$fp" >"$T/jobs/fetch.pid"
w="$(timeout 20 bash "$GCP/run-paper.sh" wait fetch 5 2>&1)"; wrc=$?
out="$(bash "$GCP/run-paper.sh" fetch 2>&1)"
kill "$fp" 2>/dev/null; wait "$fp" 2>/dev/null
timeout 40 bash "$GCP/run-paper.sh" wait fetch 30 >/dev/null 2>&1
if [[ $wrc == 1 && $w == *"JOB fetch DIED"* && $out == *FETCH-STARTED* ]]; then ok "a fetch pid now held by another process (new Cloud Shell): wait says DIED, fetch starts a new job"
else bad "job pid reused" "wrc=$wrc w=$(tail -1 <<<"$w") out=$out"; fi
newcase; mkdir -p "$T/jobs"; echo "=== fetch started" >"$T/jobs/fetch.log"
bash -c 'sleep 60; :' run-paper.sh _job fetch &
fp=$!
echo "$fp" >"$T/jobs/fetch.pid"
w="$(timeout 20 bash "$GCP/run-paper.sh" wait fetch 1 2>&1)"; wrc=$?
out="$(bash "$GCP/run-paper.sh" fetch 2>&1)"
pkill -P "$fp" 2>/dev/null; kill "$fp" 2>/dev/null; wait "$fp" 2>/dev/null
if [[ $wrc == 4 && $w == *"JOB fetch RUNNING"* && $out == *ALREADY-RUNNING* ]]; then ok "a fetch job still running: wait says RUNNING, fetch does not start a second one"
else bad "job pid live" "wrc=$wrc w=$(tail -1 <<<"$w") out=$out"; fi

# --- L4: the cost estimate counts extras, the driver's whole life and the smoke --------
read -r cp_v cp_d cp_x cp_r <<<"$(bash -c 'source "$1"; echo "$GCP_PRICE_VCPU_H_USD $GCP_PRICE_DRIVER_H_USD $GCP_PRICE_VM_EXTRA_H_USD $GCP_INR_PER_USD"' _ "$GCP/config.sh")"
costof() { RP_DRIVER_START_S="$1" bash "$GCP/run-paper.sh" _status run 2>&1 | sed -n 's/^COST about \([0-9]*\) INR.*/\1/p'; }
near() { awk -v a="$1" -v b="$2" 'BEGIN { d = a - b; exit !(a != "" && d <= 2 && d >= -2) }'; }
newcase; unitstub; ondriver
now=$(date +%s); mkdir -p "$T/state"; echo "$now" >"$T/state/started"
printf '%s\tcreate\tpp-pc01\t8\n' "$((now - 7200))" >"$LAB_RESULTS/gcp-vm-events.tsv"
c="$(costof "$((now - 36000))")"
want="$(awk -v p="$cp_v" -v d="$cp_d" -v x="$cp_x" -v r="$cp_r" 'BEGIN { printf "%d", (8 * 2 * p + 2 * x + 10 * (d + x)) * r }')"
if near "$c" "$want"; then ok "cost: a VM's vCPU hours plus its disk/NAT extras, and the driver since it started 10 h before the run ($c INR)"
else bad "cost undercount" "got=$c want=$want"; fi
newcase; unitstub; ondriver
now=$(date +%s); mkdir -p "$T/state" "$LAB_RESULTS-smoke"; echo "$now" >"$T/state/started"
printf '%s\tcreate\tpp-pc02\t4\n%s\tdelete\tpp-pc02\t0\n' "$((now - 10800))" "$((now - 3600))" >"$LAB_RESULTS-smoke/gcp-vm-events.tsv"
c="$(costof "$now")"
want="$(awk -v p="$cp_v" -v x="$cp_x" -v r="$cp_r" 'BEGIN { printf "%d", (4 * 2 * p + 2 * x) * r }')"
if near "$c" "$want"; then ok "cost: the smoke's VMs count for their 2 h of life only, nothing after their delete ($c INR)"
else bad "cost smoke" "got=$c want=$want"; fi
