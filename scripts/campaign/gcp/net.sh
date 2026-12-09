#!/usr/bin/env bash
# net.sh up|down: the lab network. up creates, when missing, the VPC
# ($GCP_NET, custom subnets), one subnet per region, the IAP ssh rule (22/tcp
# from 35.235.240.0/20 only), the internal rule (everything inside the lab
# range), and a Cloud Router + Cloud NAT per region so VMs without external
# addresses can download packages (the NAT is checked apart from its router,
# so a rerun after a cut-off up adds a missing one). down removes exactly those names, in
# dependency order; a name already gone is skipped.
set -euo pipefail
# shellcheck source=scripts/campaign/gcp/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

has() { grep -qxF "$2" < <(eval "$1" 2>/dev/null | awk '{ print $1 }'); }
LIST_NET='gcloud compute networks list --format="value(name)"'
LIST_SUB='gcloud compute networks subnets list --format="value(name)"'
LIST_FW='gcloud compute firewall-rules list --format="value(name)"'
LIST_RT='gcloud compute routers list --format="value(name)"'

up() {
	local r
	has "$LIST_NET" "$GCP_NET" || gc compute networks create "$GCP_NET" --subnet-mode=custom
	for r in $GCP_REGIONS; do
		has "$LIST_SUB" "$GCP_NET-$r" ||
			gc compute networks subnets create "$GCP_NET-$r" --network="$GCP_NET" --region="$r" --range="${GCP_SUBNET_RANGE[$r]}"
	done
	has "$LIST_FW" "$GCP_FW_IAP" ||
		gc compute firewall-rules create "$GCP_FW_IAP" --network="$GCP_NET" --direction=INGRESS --allow=tcp:22 --source-ranges="$GCP_IAP_RANGE"
	has "$LIST_FW" "$GCP_FW_INTERNAL" ||
		gc compute firewall-rules create "$GCP_FW_INTERNAL" --network="$GCP_NET" --direction=INGRESS --allow=tcp,udp,icmp --source-ranges="$GCP_LAB_CIDR"
	for r in $GCP_REGIONS; do
		has "$LIST_RT" "$GCP_ROUTER_PREFIX-$r" ||
			gc compute routers create "$GCP_ROUTER_PREFIX-$r" --network="$GCP_NET" --region="$r"
		# checked on its own: a router whose NAT create failed or was cut off
		# would leave the VMs without downloads
		has "gcloud compute routers nats list --router=$GCP_ROUTER_PREFIX-$r --region=$r --format='value(name)'" "$GCP_NAT_PREFIX-$r" ||
			gc compute routers nats create "$GCP_NAT_PREFIX-$r" --router="$GCP_ROUTER_PREFIX-$r" --region="$r" \
				--auto-allocate-nat-external-ips --nat-all-subnet-ip-ranges
	done
	echo "NET-UP $GCP_NET"
}

down() {
	local r
	for r in $GCP_REGIONS; do
		# Deleting the router deletes its NAT config with it.
		if has "$LIST_RT" "$GCP_ROUTER_PREFIX-$r"; then gc compute routers delete "$GCP_ROUTER_PREFIX-$r" --region="$r" --quiet; fi
	done
	for f in "$GCP_FW_IAP" "$GCP_FW_INTERNAL"; do
		if has "$LIST_FW" "$f"; then gc compute firewall-rules delete "$f" --quiet; fi
	done
	for r in $GCP_REGIONS; do
		if has "$LIST_SUB" "$GCP_NET-$r"; then gc compute networks subnets delete "$GCP_NET-$r" --region="$r" --quiet; fi
	done
	if has "$LIST_NET" "$GCP_NET"; then gc compute networks delete "$GCP_NET" --quiet; fi
	echo "NET-DOWN $GCP_NET"
}

case "${1:-}" in
	up) up ;;
	down) down ;;
	*) echo "usage: net.sh up|down" >&2; exit 1 ;;
esac
