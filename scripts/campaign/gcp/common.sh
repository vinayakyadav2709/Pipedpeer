#!/usr/bin/env bash
# common.sh: helpers the GCP scripts share. Sourced, never run.
# shellcheck disable=SC2034
GCP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/campaign/gcp/config.sh
source "$GCP_DIR/config.sh"

gcp_log() {
	local line
	line="$(date -Is) ${0##*/}: $*"
	printf '%s\n' "$line" >&2
	if [[ -n ${GCP_LOG:-} ]]; then printf '%s\n' "$line" >>"$GCP_LOG" || true; fi
}

# gc <args>: gcloud, logged.
gc() {
	gcp_log "gcloud $*"
	gcloud "$@"
}

# vm_rows: the GCP_VMS rows, one per line.
vm_rows() { printf '%s\n' "${GCP_VMS[@]}"; }
vm_field() { # vm_field <name> <index 1..6>
	vm_rows | awk -F'|' -v n="$1" -v i="$2" '$1 == n { print $i; exit }'
}
vm_is_ours() { vm_rows | awk -F'|' -v n="$1" '$1 == n { f = 1 } END { exit !f }'; }
# vm_names_for <set>: pc00 first, then the set's peers. uneven-small = uneven
# without the 8-vCPU peer (quota fallback). all = every measured VM.
vm_names_for() {
	local set="$1" want="$1"
	if [[ $set =~ ^scale-([0-9]+)$ ]]; then
		vm_rows | awk -F'|' -v n="${BASH_REMATCH[1]}" '$4 == "all" { print $1 } $4 == "scale" && k++ < n { print $1 }'
		return
	fi
	[[ $set == uneven-small ]] && want=uneven
	vm_rows | awk -F'|' -v s="$want" -v set="$set" '
		$4 == "all" || s == "all" { print $1; next }
		{ n = split($4, a, ","); for (i = 1; i <= n; i++) if (a[i] == s) {
			if (set == "uneven-small" && $3 == "t2d-standard-8") next
			print $1 } }'
}
# zone_for <name> <layout>
zone_for() {
	local key
	case "$2" in
		regions | smoke) key="$(vm_field "$1" 6)" ;;
		*) key="$(vm_field "$1" 5)" ;;
	esac
	case "$key" in
		central) printf '%s\n' "$GCP_ZONE_CENTRAL" ;;
		east) printf '%s\n' "$GCP_ZONE_EAST" ;;
		west) printf '%s\n' "$GCP_ZONE_WEST" ;;
		*) return 1 ;;
	esac
}
vcpus_of() { local t="$1"; printf '%s\n' "${t##*-}"; }
# gcp_instances: "name<TAB>zone<TAB>ip<TAB>status" for every instance in the project.
gcp_instances() {
	gc compute instances list --format="value(name,zone.basename(),networkInterfaces[0].networkIP,status)"
}
