#!/usr/bin/env bash
# gcp_fix5_rows.sh: rows of gcp_test.sh from the review of the hand-over
# files: subcommands return at once (long work is a job with its own log),
# the driver outlives every allowed wait, the smoke is kept apart from the
# run, the settings file, the project and login guards, retries with backoff,
# the NAT check, the cost guard inside a step, fetch verifies and cleans up.
# Sourced by gcp_test.sh (its helpers and fakes); not run alone.
# shellcheck disable=SC2016,SC2030,SC2031,SC2154,SC2317

# drvtools: the driver's tools for cases where the fake ssh runs the command
# here: sudo logs, systemd-run runs its command at once, systemctl says
# inactive, journalctl prints nothing
drvtools() {
	cat >"$T/bin/sudo" <<'EOF'
#!/usr/bin/env bash
echo "sudo $*" >>"$T/steps.log"
EOF
	cat >"$T/bin/systemd-run" <<'EOF'
#!/usr/bin/env bash
echo "systemd-run $*" >>"$T/steps.log"
while [[ ${1:-} == --* ]]; do shift; done
"$@"
EOF
	cat >"$T/bin/systemctl" <<'EOF'
#!/usr/bin/env bash
echo "systemctl $*" >>"$T/steps.log"
[[ " $* " == *" is-active "* ]] && { echo inactive; exit 3; }
exit 0
EOF
	printf '#!/usr/bin/env bash\nexit 0\n' >"$T/bin/journalctl"
	chmod +x "$T/bin/sudo" "$T/bin/systemd-run" "$T/bin/systemctl" "$T/bin/journalctl"
	touch "$FAKE/ssh-exec"
}
# srcrepo: the repository the driver clones (branch paper1, a stub driver-setup.sh)
srcrepo() {
	local s="$T/src"
	mkdir -p "$s/scripts/campaign/gcp"
	cat >"$s/scripts/campaign/gcp/driver-setup.sh" <<'EOF'
#!/usr/bin/env bash
echo "driver-setup" >>"$T/steps.log"
[[ -f $T/slow-setup ]] && sleep 6
echo "DRIVER-READY 10.80.1.3 0000"
EOF
	git -C "$s" init -q -b paper1 && git -C "$s" add -A && git -C "$s" -c user.name=t -c user.email=t@example.invalid commit -qm one
	export GCP_REPO_URL="$s" GCP_REPO_BRANCH=paper1 GCP_PIN_COMMIT
	GCP_PIN_COMMIT="$(git -C "$s" rev-parse HEAD)"
}

# --- H1: up is a job; wait reports it ---------------------------------------
newcase; drvtools; srcrepo
mkdir -p "$FAKE/drvhome/Pipedpeer"; echo half >"$FAKE/drvhome/Pipedpeer/README" # a clone cut off mid-way
t0=$(date +%s)
out="$(timeout 30 bash "$GCP/run-paper.sh" up 2>&1)"; rc=$?
dt=$(($(date +%s) - t0))
w="$(timeout 60 bash "$GCP/run-paper.sh" wait up 50 2>&1)"; wrc=$?
head="$(git -C "$FAKE/drvhome/Pipedpeer" rev-parse HEAD 2>/dev/null)"
if [[ $rc == 0 && $dt -lt 10 && $out == *UP-STARTED* && $wrc == 0 && $w == *"JOB up DONE"* && $head == "$GCP_PIN_COMMIT" ]] &&
	grep -q '^UP-OK' "$T/jobs/up.log" && grep -q 'sudo dpkg --configure -a' "$T/steps.log"; then
	ok "up returns at once (a job with its own log), wait up reports DONE; a half clone on the driver is replaced, dpkg repaired first"
else bad "up job" "rc=$rc dt=$dt out=$out wrc=$wrc w=$(tail -3 <<<"$w") head=$head log=$(tail -5 "$T/jobs/up.log" 2>&1)"; fi
out="$(timeout 30 bash "$GCP/run-paper.sh" up 2>&1)"
w="$(timeout 60 bash "$GCP/run-paper.sh" wait up 50 2>&1)"; wrc=$?
if [[ $wrc == 0 && $w == *"JOB up DONE"* && $(grep -c '^=== up started' "$T/jobs/up.log") == 2 && $(grep -c '^driver-setup' "$T/steps.log") == 1 ]]; then
	ok "up again: the log is appended (both runs kept), a finished driver setup is not redone"
else bad "up again" "wrc=$wrc headers=$(grep -c '^=== up started' "$T/jobs/up.log") setups=$(grep -c '^driver-setup' "$T/steps.log") w=$(tail -3 <<<"$w")"; fi

newcase; drvtools; srcrepo; touch "$T/slow-setup"
bash "$GCP/run-paper.sh" up >/dev/null 2>&1
sleep 1
out2="$(bash "$GCP/run-paper.sh" up 2>&1)"
w1="$(bash "$GCP/run-paper.sh" wait up 1 2>&1)"; wrc1=$?
w2="$(timeout 60 bash "$GCP/run-paper.sh" wait up 50 2>&1)"; wrc2=$?
if [[ $out2 == *ALREADY-RUNNING* && $wrc1 == 4 && $w1 == *"JOB up RUNNING"* && $wrc2 == 0 && $(grep -c '^=== up started' "$T/jobs/up.log") == 1 ]]; then
	ok "up while its job runs: ALREADY-RUNNING (no second job); wait returns within its limit with RUNNING (exit 4), later DONE"
else bad "up running" "out2=$out2 wrc1=$wrc1 w1=$(tail -1 <<<"$w1") wrc2=$wrc2 w2=$(tail -1 <<<"$w2")"; fi

# --- M2/M4: login and project guards before any job --------------------------
newcase; touch "$FAKE/noauth"
out="$(timeout 30 bash "$GCP/run-paper.sh" up 2>&1)"; rc=$?
if [[ $rc != 0 && $out == *AUTHORIZE* && ! -e $T/jobs/up.log && $(ncalls 'networks create') == 0 ]]; then ok "up without a usable login: says AUTHORIZE, starts nothing"
else bad "auth guard" "rc=$rc out=$out"; fi
newcase
bash "$GCP/run-paper.sh" set GCP_PROJECT=other >/dev/null 2>&1
out="$(timeout 30 bash "$GCP/run-paper.sh" up 2>&1)"; rc=$?
bash "$GCP/run-paper.sh" set GCP_PROJECT=demo >/dev/null 2>&1
out2="$(timeout 30 bash "$GCP/run-paper.sh" status 2>&1)"; rc2=$?
if [[ $rc != 0 && $out == *WRONG-PROJECT* && ! -e $T/jobs/up.log && $rc2 == 0 && $out2 != *WRONG-PROJECT* ]]; then
	ok "settings name project other, gcloud points at demo: WRONG-PROJECT, nothing started; the right project passes"
else bad "project guard" "rc=$rc out=$out rc2=$rc2 out2=$out2"; fi

# --- M1: settings file -----------------------------------------------------------
newcase
bash "$GCP/run-paper.sh" set GCP_SETS=uneven-small >/dev/null 2>&1
bash "$GCP/run-paper.sh" set GCP_SCALE_NS='4 8 16' >/dev/null 2>&1
est="$(bash "$GCP/run-paper.sh" estimate 2>&1)"
st="$(bash "$GCP/run-paper.sh" settings 2>&1)"
bash "$GCP/run-paper.sh" run >"$T/out" 2>&1
if grep -q '^PLAN-BLOCK zone uneven-small ' <<<"$est" && ! grep -q 'scale-32' <<<"$est" && [[ $st == *"GCP_SETS=uneven-small"* ]] &&
	grep -q 'setenv=GCP_SETS=uneven-small' "$FAKE/calls" && grep -q "setenv=GCP_SCALE_NS=4\\\\ 8\\\\ 16" "$FAKE/calls"; then
	ok "settings file: set GCP_SETS/GCP_SCALE_NS once, later calls (estimate, run on the driver) use them"
else bad "settings file" "est=$(grep PLAN-BLOCK <<<"$est" | head -3) st=$st calls=$(grep -o 'setenv=GCP_S[A-Z_]*=[^ ]*' "$FAKE/calls" | head -3)"; fi
cp "$T/env" "$T/env.before"
out="$(bash "$GCP/run-paper.sh" set FOO=1 2>&1)"; rc=$?
if [[ $rc != 0 && $out == *"unknown setting"* ]] && cmp -s "$T/env" "$T/env.before"; then ok "set with an unknown name: refused, settings file unchanged"
else bad "set unknown" "rc=$rc out=$out"; fi

# --- L12: plan lines start at column 0 -------------------------------------------
newcase
out="$(timeout 30 bash "$GCP/run-paper.sh" smoke 2>&1)"; rc=$?
if [[ $rc == 0 ]] && grep -q '^PLAN-TOTAL mode=smoke ' <<<"$out" && ! grep -q '^ \+PLAN' <<<"$out"; then ok "smoke prints its plan as PLAN- lines (no indent)"
else bad "plan lines" "rc=$rc out=$out"; fi

# --- M8: the driver's zone is its own --------------------------------------------
newcase
GCP_ZONE_CENTRAL=us-central1-f bash "$GCP/run-paper.sh" status >/dev/null 2>&1
z1="$(grep -o 'compute ssh pp-driver --zone=[a-z0-9-]*' "$FAKE/calls" | tail -1)"
GCP_DRIVER_ZONE=us-central1-c bash "$GCP/run-paper.sh" status >/dev/null 2>&1
z2="$(grep -o 'compute ssh pp-driver --zone=[a-z0-9-]*' "$FAKE/calls" | tail -1)"
if [[ $z1 == *"--zone=us-central1-a" && $z2 == *"--zone=us-central1-c" ]]; then ok "a moved measured zone leaves the driver's zone; GCP_DRIVER_ZONE moves it"
else bad "driver zone" "z1=$z1 z2=$z2"; fi

# --- M8: retries wait, longer each time ------------------------------------------
newcase; stubcamp
printf 'echo "FAILED pc01: apt lock held"; exit 1\n' >"$T/hook-install"
RP_RETRY_BASE_S=1 GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 3 ]] && grep -q 'next try in 1 s' "$T/out" && grep -q 'next try in 2 s' "$T/out"; then ok "a failing step waits before each new try (1 s, then 2 s)"
else bad "retry backoff" "rc=$rc $(grep 'next try' "$T/out")"; fi
newcase; stubcamp
RP_RETRY_BASE_S=1 GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 ]] && ! grep -q 'next try' "$T/out"; then ok "steps that pass at once never wait"
else bad "no backoff" "rc=$rc $(grep 'next try' "$T/out" | head -2)"; fi

# --- M7: a router without its NAT gets the NAT ------------------------------------
newcase
printf 'pp-lab-router-us-central1\npp-lab-router-us-east1\npp-lab-router-us-west1\n' >"$FAKE/routers"
bash "$GCP/net.sh" up >/dev/null 2>&1
n1="$(ncalls 'routers nats create')"
bash "$GCP/net.sh" up >/dev/null 2>&1
n2="$(ncalls 'routers nats create')"
if [[ $n1 == 3 && $n2 == 3 && $(ncalls 'routers create') == 0 ]]; then ok "net.sh up: routers without NAT get it; a second up creates nothing"
else bad "nat check" "first=$n1 second=$n2 routers=$(ncalls 'routers create')"; fi

# --- H3: the smoke never mixes into the run ----------------------------------------
newcase; stubcamp
printf '[[ "$1" == --estimate ]] && exit 0; mkdir -p "$LAB_RESULTS/analysis-input"; echo "{\\"run_id\\":\\"r$RANDOM\\",\\"lab\\":\\"$LAB_RESULTS\\"}" >>"$LAB_RESULTS/runs.jsonl"; echo "row,$LAB_RESULTS" >>"$LAB_RESULTS/analysis-input/e23.csv"\n' >"$T/hook-e23"
printf 'echo "W1=$LAB_RESULTS" >"$LAB_RESULTS/sizes.env"\n' >"$T/hook-calibrate"
bash "$GCP/run-paper.sh" _inner smoke >"$T/out1" 2>&1; rc1=$?
sleep 1
GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out2" 2>&1; rc2=$?
L="$LAB_RESULTS" LS="$LAB_RESULTS-smoke"
if [[ $rc1 == 0 && $rc2 == 0 ]] && ! grep -q -- '-smoke' "$L/runs.jsonl" "$L/analysis-input/e23.csv" "$L/sizes.env" &&
	[[ $(grep -c . "$L/runs.jsonl") == 1 && $(nsteps '^calibrate') == 2 ]] && (($(cat "$T/state/started") > $(cat "$T/state-smoke/started"))); then
	ok "smoke then run: no smoke row in the run's runs.jsonl/e23.csv, the run calibrates for itself, its ETA starts at the run"
else bad "smoke apart" "rc=$rc1/$rc2 run-rows=$(cat "$L/runs.jsonl" 2>&1) cal=$(nsteps '^calibrate') sizes=$(cat "$L/sizes.env" 2>&1)"; fi
if [[ $(grep -c . "$LS/runs.jsonl") == 1 ]] && grep -q -- '-smoke' "$LS/runs.jsonl" && grep -q -- '-smoke' "$LS/sizes.env"; then
	ok "the smoke's rows and sizes stay in its own tree (results/lab-smoke)"
else bad "smoke tree" "$(cat "$LS/runs.jsonl" 2>&1)"; fi

# --- H2/M10: status warns about the driver, pc00 and an overrun -------------------
newcase; stubcamp
drvtools; rm -f "$FAKE/ssh-exec"
now=$(date +%s)
mkdir -p "$T/state"
echo "$((now - 2 * 3600))" >"$T/state/started"
printf '# PLAN source: config\nPLAN-TOTAL mode=run hours=40.00 e5=0.5 usd=40 inr=3400\n' >"$T/state/plan.txt"
printf '%s\tpp-pc00\tall\t64\n' "$((now - 3600))" >"$LAB_RESULTS/gcp-vm-backstops.tsv"
printf '%s\tcreate\tpp-pc00\t4\n' "$((now - 3600))" >"$LAB_RESULTS/gcp-vm-events.tsv"
s1="$(RP_DRIVER_START_S=$((now - 3600)) bash "$GCP/run-paper.sh" status 2>&1)"
echo "$((now - 100 * 3600))" >"$T/state/started"
printf '%s\tpp-pc00\tall\t64\n' "$((now - 60 * 3600))" >"$LAB_RESULTS/gcp-vm-backstops.tsv"
printf '%s\tcreate\tpp-pc00\t4\n' "$((now - 60 * 3600))" >"$LAB_RESULTS/gcp-vm-events.tsv"
s2="$(RP_DRIVER_START_S=$((now - 150 * 3600)) bash "$GCP/run-paper.sh" status 2>&1)"
if [[ $s1 == *"DRIVER left=167"* && $s1 == *"PC00 backstop left=63"* && $s1 != *WARNING* ]]; then ok "status: driver and pc00 time left, no warning when far"
else bad "status far" "$s1"; fi
if [[ $s2 == *"WARNING DRIVER-ENDS"* && $s2 == *"WARNING PC00-BACKSTOP"* && $s2 == *"WARNING OVERRUN"* ]]; then ok "status: driver < 24 h, pc00 < 6 h and elapsed > 1.3 x plan each print a WARNING line"
else bad "status warnings" "$s2"; fi

# --- M10: the cost guard acts inside a long step --------------------------------
newcase; stubcamp
printf 'printf "%%s\\tcreate\\tpp-pcX\\t1000\\n" "$(($(date +%%s) - 360000))" >>"$LAB_RESULTS/gcp-vm-events.tsv"; sleep 8\n' >"$T/hook-e23"
t0=$(date +%s)
RP_COST_POLL_S=1 GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
dt=$(($(date +%s) - t0))
if [[ $rc == 3 && $dt -lt 8 && ! -f $T/state/done/run.zone.uneven.e23 ]] && grep -q 'STOP cost estimate' "$LAB_RESULTS/BLOCKERS.md"; then
	ok "cost over the stop during a long step: the run stops within the poll, not at the next step"
else bad "cost guard mid-step" "rc=$rc dt=$dt blockers=$(cat "$LAB_RESULTS/BLOCKERS.md" 2>&1)"; fi
newcase; stubcamp
printf 'sleep 2\n' >"$T/hook-e23"
RP_COST_POLL_S=1 GCP_SCALE_NS="" GCP_LAYOUTS=zone GCP_SETS=uneven bash "$GCP/run-paper.sh" _inner run >"$T/out" 2>&1; rc=$?
if [[ $rc == 0 && -f $T/state/done/run.zone.uneven.e23 ]] && ! grep -q 'cost estimate' "$LAB_RESULTS/BLOCKERS.md" 2>/dev/null; then ok "cost under the stop: the watched step finishes"
else bad "cost guard quiet" "rc=$rc out=$(tail -3 "$T/out")"; fi

# --- H1/M6/L9: fetch is a job; the copy is verified; old copies go -----------------
newcase; stubcamp; unset RP_ON_DRIVER; drvtools
ln -s "$REPO" "$FAKE/drvhome/Pipedpeer"
echo '{"run_id":"r1"}' >"$LAB_RESULTS/runs.jsonl"
out="$(timeout 30 bash "$GCP/run-paper.sh" fetch 2>&1)"; rc=$?
w="$(timeout 90 bash "$GCP/run-paper.sh" wait fetch 80 2>&1)"; wrc=$?
f1="$(find "$T/fetched" -name 'pp-results-*' 2>/dev/null)"
if [[ $rc == 0 && $out == *FETCH-STARTED* && $wrc == 0 && $w == *"JOB fetch DONE"* && -s $f1 ]] && grep -q "^FETCHED $f1 bytes=[0-9]* sha256=[0-9a-f]* VERIFIED" "$T/jobs/fetch.log" &&
	grep -q "^cloudshell download $f1\$" "$T/jobs/fetch.log"; then
	ok "fetch: a job; the tarball is copied, size and sha256 checked against the driver, the download line has the full path"
else bad "fetch job" "rc=$rc out=$out wrc=$wrc w=$(tail -3 <<<"$w") f1=$f1 log=$(tail -4 "$T/jobs/fetch.log" 2>&1)"; fi
sleep 1
bash "$GCP/run-paper.sh" fetch >/dev/null 2>&1; timeout 90 bash "$GCP/run-paper.sh" wait fetch 80 >/dev/null 2>&1
f2="$(find "$T/fetched" -name 'pp-results-*' 2>/dev/null)"
if [[ $(wc -l <<<"$f2") == 1 && $f2 != "$f1" && $(find "$FAKE/drvhome" -maxdepth 1 -name 'pp-results-*' | wc -l) == 1 ]]; then ok "fetch again: the older copy is removed in Cloud Shell and on the driver"
else bad "fetch again" "fetched=$f2 driver=$(find "$FAKE/drvhome" -maxdepth 1 -name 'pp-results-*')"; fi
sleep 1
touch "$FAKE/scp-truncate"
bash "$GCP/run-paper.sh" fetch >/dev/null 2>&1; w="$(timeout 90 bash "$GCP/run-paper.sh" wait fetch 80 2>&1)"; wrc=$?
f3="$(find "$T/fetched" -name 'pp-results-*' 2>/dev/null)"
if [[ $wrc == 1 && $w == *"JOB fetch FAILED"* && $f3 == "$f2" ]] && grep -q 'FETCH-INCOMPLETE' "$T/jobs/fetch.log"; then
	ok "fetch with a short copy: FETCH-INCOMPLETE, job FAILED, the earlier good copy kept"
else bad "fetch short copy" "wrc=$wrc w=$(tail -2 <<<"$w") files=$f3"; fi

# --- L3: disks and NAT are in the estimate ------------------------------------------
newcase
a="$(bash "$GCP/run-paper.sh" estimate | grep '^PLAN-TOTAL')"
b="$(GCP_PRICE_VM_EXTRA_H_USD=0 bash "$GCP/run-paper.sh" estimate | grep '^PLAN-TOTAL')"
ea="$(sed -n 's/.* extras_usd=\([0-9.]*\).*/\1/p' <<<"$a")" ua="$(sed -n 's/.* usd=\([0-9.]*\).*/\1/p' <<<"$a")"
eb="$(sed -n 's/.* extras_usd=\([0-9.]*\).*/\1/p' <<<"$b")" ub="$(sed -n 's/.* usd=\([0-9.]*\).*/\1/p' <<<"$b")"
if awk -v ea="$ea" -v ua="$ua" -v eb="$eb" -v ub="$ub" 'BEGIN { exit !(ea > 0 && eb == 0 && ua > ub && (ua - ub - ea) < 0.02 && (ua - ub - ea) > -0.02) }'; then
	ok "estimate: disks and NAT per VM-hour add extras_usd=$ea to the total; at price 0 they add nothing"
else bad "estimate extras" "a=[$a] b=[$b]"; fi

# --- L6: nothing-left notes the ssh key gcloud added -----------------------------------
newcase
printf 'default\n' >"$FAKE/networks"
printf 'user:ssh-ed25519 AAAA user\n' >"$FAKE/sshkeys"
out="$(bash "$GCP/nothing-left.sh" 2>&1)"; rc=$?
rm -f "$FAKE/sshkeys"
out2="$(bash "$GCP/nothing-left.sh" 2>&1)"; rc2=$?
if [[ $rc == 0 && $out == *"NOTE ssh-keys"* && $out == *NOTHING-LEFT* && $rc2 == 0 && $out2 != *"NOTE ssh-keys"* ]]; then
	ok "nothing-left: the project ssh key gcloud added is a NOTE (exit stays 0); none, no NOTE"
else bad "nothing-left ssh-keys" "rc=$rc out=$out rc2=$rc2"; fi
