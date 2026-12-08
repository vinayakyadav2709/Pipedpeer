#!/usr/bin/env bash
# hosts.sh <set> <layout>: $LAB/hosts.tsv (id<TAB>ip<TAB>user, submitter pc00
# first) from the running VMs of the set, $LAB/sets.tsv (header
# "set<TAB>pcs<TAB>layout", one row: the set that exists now) and
# $LAB/profiles.tsv (header "profile<TAB>delay_ms", the layout's link profiles),
# then $LAB/ssh_config via lib.sh. Layout labels follow the sets.tsv contract:
# zone-delay and scale are written as zone, smoke as regions; set uneven-small and
# smoke as uneven, scale-<N> as scale. scale-16 adds the cable profile (E24).
set -euo pipefail
# shellcheck source=scripts/campaign/gcp/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
set_="${1:?usage: hosts.sh <set> <layout>}" layout="${2:?usage: hosts.sh <set> <layout>}"
CAMP="${RP_CAMPAIGN_DIR:-$(cd "$GCP_DIR/.." && pwd)}"
# shellcheck source=/dev/null
source "$CAMP/lib.sh"

declare -A ip_of=()
while IFS=$'\t' read -r name _zone ip st; do
	[[ $st == RUNNING ]] && ip_of[$name]="$ip"
done < <(gcp_instances)

tsv="$(mktemp)"
pcs=""
for name in $(vm_names_for "$set_"); do
	[[ -n ${ip_of[$name]:-} ]] || { echo "hosts.sh: $name is not running" >&2; rm -f "$tsv"; exit 1; }
	id="$(vm_field "$name" 2)"
	printf '%s\t%s\t%s\n' "$id" "${ip_of[$name]}" "$GCP_LAB_USER" >>"$tsv"
	pcs+="${pcs:+,}$id"
done
mkdir -p "$LAB"
mv "$tsv" "$LAB/hosts.tsv"
case "$set_" in uneven-small | smoke) label=uneven ;; scale-*) label=scale ;; *) label="$set_" ;; esac
case "$layout" in zone-delay | scale) llabel=zone ;; smoke) llabel=regions ;; *) llabel="$layout" ;; esac
pkey="$layout"
[[ $set_ == scale-16 ]] && pkey=scale16
printf 'set\tpcs\tlayout\n%s\t%s\t%s\n' "$label" "$pcs" "$llabel" >"$LAB/sets.tsv"
{
	printf 'profile\tdelay_ms\n'
	for pd in ${GCP_PROFILES[$pkey]}; do printf '%s\t%s\n' "${pd%%:*}" "${pd##*:}"; done
} >"$LAB/profiles.tsv"
lab_ssh_config_write
echo "HOSTS $label $pcs $llabel"
