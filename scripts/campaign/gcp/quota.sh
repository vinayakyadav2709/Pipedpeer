#!/usr/bin/env bash
# quota.sh: read-only. Compares the project's Compute Engine quotas with what
# the run needs at its peak (config.sh GCP_QUOTA_NEED) and prints one line per
# metric:  OK <region> <metric> have=<limit-usage> need=<n>
#          LOW <region> <metric> have=<..> need=<n> fallback: <what to set>
# Exit 0 when all are OK, 2 when any is LOW. A metric the project does not
# report (no global CPUS_ALL_REGIONS cap on older projects) counts as OK.
set -euo pipefail
# shellcheck source=scripts/campaign/gcp/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

declare -A have=()
for r in $GCP_REGIONS; do
	while IFS=$'\t' read -r m lim use; do
		[[ -n $m ]] || continue
		have["$r $m"]="$(awk -v l="$lim" -v u="$use" 'BEGIN { printf "%d", l - u }')"
	done < <(gc compute regions describe "$r" --flatten="quotas[]" --format="value(quotas.metric,quotas.limit,quotas.usage)")
done
while IFS=$'\t' read -r m lim use; do
	[[ -n $m ]] || continue
	have["global $m"]="$(awk -v l="$lim" -v u="$use" 'BEGIN { printf "%d", l - u }')"
done < <(gc compute project-info describe --flatten="quotas[]" --format="value(quotas.metric,quotas.limit,quotas.usage)")

low=0
for row in "${GCP_QUOTA_NEED[@]}"; do
	read -r region metric need fallback <<<"$row"
	key="$region $metric"
	if [[ -z ${have[$key]+x} ]]; then
		printf 'OK %s %s have=unset need=%s (not reported: no cap)\n' "$region" "$metric" "$need"
	elif ((have[$key] >= need)); then
		printf 'OK %s %s have=%s need=%s\n' "$region" "$metric" "${have[$key]}" "$need"
	else
		printf 'LOW %s %s have=%s need=%s fallback: %s\n' "$region" "$metric" "${have[$key]}" "$need" "$fallback"
		low=1
	fi
done
if ((low)); then
	echo "QUOTA LOW: request the LOW lines (pipedpeer-gcp-1-quota.md Step 7) or run with the fallback shown"
	exit 2
fi
echo "QUOTA OK"
