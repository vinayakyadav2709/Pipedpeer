#!/usr/bin/env bash
# rawcapture.sh: keeps the raw evidence of a machine set before its VMs are
# deleted, so later questions need no second run. Runs on the driver, over the
# campaign's ssh (lib.sh), on every PC in $LAB/hosts.tsv. <tag> names the set,
# e.g. run.regions.uneven; everything lands in $LAB/raw/<tag>/<pc>/.
#
#   rawcapture.sh facts <tag>    machine facts and tool versions per PC
#       (lscpu, nproc, free -b, uname -a, cgroup fs type, /etc/os-release,
#       GCE metadata machine-type/zone/image when present, pipedpeer --version,
#       venv Python/Ray/Dask versions, nix --version), and the driver's commit
#   rawcapture.sh sampler-start <tag>
#       a 1 s sampler per PC under systemd --user (pp-sampler): vmstat -t -w
#       (CPU us/sy/id/wa/st, memory) and the Ray unit's MemoryCurrent, UTC stamps
#   rawcapture.sh pull <tag> <since_epoch>
#       stops the sampler, then copies per PC: the samples, the user and kernel
#       journals since <since_epoch> (daemon, Ray, Dask, run units; OOM lines),
#       Ray's session logs, and ~/pipedpeer-lab/runs (stdout/stderr, receipts),
#       all gzip/tar compressed. A PC that does not answer is logged and skipped.
# Every failure is logged to campaign.log and $LAB/raw/<tag>/MISSING.txt.
set -uo pipefail
GCP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CAMP="${RP_CAMPAIGN_DIR:-$(cd "$GCP_DIR/.." && pwd)}"
# shellcheck source=/dev/null
source "$CAMP/lib.sh"
LAB="${LAB_RESULTS:-$LAB}"
cmd="${1:?usage: rawcapture.sh facts|sampler-start|pull <tag> [since_epoch]}"
tag="${2:?tag}"
out="$LAB/raw/$tag"
mkdir -p "$out"
pcs() { awk -F'\t' '!/^#/ && NF >= 3 { print $1 }' "$LAB/hosts.tsv"; }
missing() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >>"$out/MISSING.txt"; lab_log "rawcapture: $*"; }

FACTS='md() { curl -fsS -m 2 -H "Metadata-Flavor: Google" "http://metadata.google.internal/computeMetadata/v1/instance/$1" 2>/dev/null; }
echo "## date_utc $(date -u +%FT%T.%3NZ)"; echo "## uname"; uname -a; echo "## nproc $(nproc)"
echo "## lscpu"; lscpu; echo "## free_b"; free -b; echo "## cgroup_fs $(stat -fc %T /sys/fs/cgroup)"
echo "## os-release"; cat /etc/os-release; echo "## gce"; echo "machine_type=$(md machine-type)"; echo "zone=$(md zone)"; echo "image=$(md image)"
echo "## pipedpeer"; ~/.local/bin/pipedpeer --version 2>&1; echo "## python"; ~/pipedpeer-lab/venv/bin/python -V 2>&1
echo "## pip_freeze"; ~/pipedpeer-lab/venv/bin/python -m pip freeze 2>&1 | grep -iE "^(ray|dask|distributed|numpy|pandas|scikit-learn|joblib)=" ; echo "## nix"; nix --version 2>&1'

facts() {
	local pc
	{ echo "## driver_commit $(git -C "$CAMP" rev-parse HEAD 2>&1)"; echo "## date_utc $(date -u +%FT%TZ)"; } >"$out/driver.txt"
	for pc in $(pcs); do
		mkdir -p "$out/$pc"
		lab_ssh "$pc" "$FACTS" >"$out/$pc/facts.txt" 2>&1 </dev/null || missing "$pc: facts incomplete (ssh rc $?)"
	done
	echo "FACTS $tag"
}

sampler_start() {
	local pc
	for pc in $(pcs); do
		lab_ssh "$pc" "mkdir -p ~/pipedpeer-lab/raw && systemctl --user stop pp-sampler 2>/dev/null; systemd-run --user --unit=pp-sampler --collect bash -c 'TZ=UTC vmstat -t -w -n 1 >~/pipedpeer-lab/raw/vmstat-$tag.txt & while sleep 1; do printf \"%s %s\n\" \"\$(date -u +%FT%T.%3NZ)\" \"\$(systemctl --user show lab-ray -p MemoryCurrent --value 2>/dev/null)\"; done >~/pipedpeer-lab/raw/raymem-$tag.txt'" </dev/null ||
			missing "$pc: sampler not started"
	done
	echo "SAMPLER-STARTED $tag"
}

pull() {
	local since="${3:?since_epoch}" pc
	for pc in $(pcs); do
		mkdir -p "$out/$pc"
		lab_ssh "$pc" "systemctl --user stop pp-sampler 2>/dev/null; cd ~/pipedpeer-lab/raw &&
journalctl --user --since @$since -o short-iso-precise --no-pager | gzip >journal-user-$tag.txt.gz;
sudo journalctl -k --since @$since -o short-iso-precise --no-pager | gzip >journal-kernel-$tag.txt.gz;
gzip -f vmstat-$tag.txt raymem-$tag.txt 2>/dev/null;
if ls -d /tmp/ray/session_*/logs >/dev/null 2>&1; then tar czf ray-logs-$tag.tar.gz /tmp/ray/session_*/logs 2>/dev/null; fi;
tar czf runs-$tag.tar.gz -C ~/pipedpeer-lab runs 2>/dev/null; true" </dev/null || missing "$pc: raw files not prepared (ssh rc $?)"
		lab_rsync "$pc:pipedpeer-lab/raw/" "$out/$pc/" || missing "$pc: raw files not copied (rsync rc $?)"
	done
	echo "PULLED $tag"
}

case "$cmd" in
	facts) facts ;;
	sampler-start) sampler_start ;;
	pull) pull "$@" ;;
	*) echo "usage: rawcapture.sh facts|sampler-start|pull <tag> [since_epoch]" >&2; exit 1 ;;
esac
