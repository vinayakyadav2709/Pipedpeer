#!/usr/bin/env bash
# nothing-left.sh: lists every instance, disk, address, router, firewall
# rule, subnet, network, image, snapshot and service account in the project.
# Ours (names from config.sh: pp-pc*, pp-driver, pp-lab*) print as
# "LEFT <kind> <name>", everything else as "FOREIGN <kind> <name>" and is never
# touched. Exit 0 and "NOTHING-LEFT" only when none of ours remain; else exit 1.
set -euo pipefail
# shellcheck source=scripts/campaign/gcp/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

ours() { [[ $1 == pp-pc[0-9]* || $1 == "$GCP_DRIVER" || $1 == "$GCP_NET" || $1 == "$GCP_NET"-* || $1 == "$GCP_DRIVER_SA"@* ]]; }
left=0
report() {
	local kind="$1" name
	while read -r name _; do
		[[ -n $name ]] || continue
		if ours "$name"; then printf 'LEFT %s %s\n' "$kind" "$name"; left=1
		else printf 'FOREIGN %s %s\n' "$kind" "$name"; fi
	done
}
report instance < <(gc compute instances list --format="value(name,zone.basename())")
report disk < <(gc compute disks list --format="value(name,zone.basename())")
report address < <(gc compute addresses list --format="value(name)")
report router < <(gc compute routers list --format="value(name)")
report firewall < <(gc compute firewall-rules list --format="value(name)")
report subnet < <(gc compute networks subnets list --format="value(name)")
report network < <(gc compute networks list --format="value(name)")
report image < <(gc compute images list --no-standard-images --format="value(name)")
report snapshot < <(gc compute snapshots list --format="value(name)")
report service-account < <(gc iam service-accounts list --format="value(email)")
if ((left)); then
	echo "LEFTOVERS: run 'run-paper.sh down' again, then this check"
	exit 1
fi
echo "NOTHING-LEFT"
