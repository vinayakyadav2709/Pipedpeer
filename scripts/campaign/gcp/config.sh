#!/usr/bin/env bash
# config.sh: every name, size and place the GCP scripts use. Sourced, never run.
# Change a value here, not in the scripts. Only names listed here are ever
# created or deleted by vms.sh, net.sh and run-paper.sh down.
# shellcheck disable=SC2034  # read by the scripts that source this file

# The commit the driver checks out. The main session sets it before the
# hand-over file ships; run-paper.sh up refuses to start while it is empty.
GCP_PIN_COMMIT="${GCP_PIN_COMMIT:-27dd0cd19c6ee122273f6355189af5547825e0a2}"
GCP_REPO_URL="${GCP_REPO_URL:-https://github.com/vinayakyadav2709/Pipedpeer.git}"
GCP_REPO_BRANCH="${GCP_REPO_BRANCH:-paper1}"

# Network: one VPC, one subnet per region, internal addresses only.
GCP_NET=pp-lab
GCP_LAB_CIDR=10.80.0.0/16
GCP_REGIONS="us-central1 us-east1 us-west1"
declare -A GCP_SUBNET_RANGE=([us-central1]=10.80.1.0/24 [us-east1]=10.80.2.0/24 [us-west1]=10.80.3.0/24)
GCP_FW_IAP=pp-lab-iap         # 22/tcp from Google's IAP range only
GCP_FW_INTERNAL=pp-lab-internal
GCP_IAP_RANGE=35.235.240.0/20
GCP_ROUTER_PREFIX=pp-lab-router # + -<region>
GCP_NAT_PREFIX=pp-lab-nat       # + -<region>

# Zones (E0's zone list says which offer t2d-standard-1 and -8).
GCP_ZONE_CENTRAL="${GCP_ZONE_CENTRAL:-us-central1-a}"
GCP_ZONE_EAST="${GCP_ZONE_EAST:-us-east1-b}"
GCP_ZONE_WEST="${GCP_ZONE_WEST:-us-west1-b}"
# The driver's zone, apart from the measured VMs' zones: a later change of
# GCP_ZONE_CENTRAL (a stockout) must not cut Cloud Shell off from the driver.
GCP_DRIVER_ZONE="${GCP_DRIVER_ZONE:-us-central1-a}"

# Machines: Ubuntu 24.04, 30 GB pd-balanced, on demand, no external address.
GCP_IMAGE_FAMILY=ubuntu-2404-lts-amd64
GCP_IMAGE_PROJECT=ubuntu-os-cloud
GCP_DISK_GB=30
GCP_DISK_TYPE=pd-balanced
# Cost backstop (--max-run-duration, then deleted): a measured VM gets its
# planned hours + GCP_BACKSTOP_MARGIN_PCT (pc00: the whole run; see the run
# plan below). The driver holds every result until the last fetch: it lives
# 7 days from `up` (smoke, a wait for the OK, the run, slips, fetch), and
# status warns when less than GCP_DRIVER_WARN_H remain.
GCP_DRIVER=pp-driver
GCP_DRIVER_TYPE=e2-standard-2
GCP_DRIVER_MAX_RUN=168h
GCP_DRIVER_WARN_H=24
GCP_PC00_WARN_H=6       # status warns when pc00's backstop is this close
GCP_OVERRUN_FACTOR=1.3  # status warns when the run's elapsed time passes plan x this
GCP_DRIVER_SA=pp-driver   # service account id; role below on the project
GCP_DRIVER_ROLE=roles/compute.instanceAdmin.v1
GCP_LAB_USER=lab

# Measured VMs: name|id|type|sets|zone in layout zone|zone in layout regions.
# pc00 is the submitter (Ray head) of every set and lives for the whole run.
# Regions layout keeps T2D vCPUs at us-east1 <= 4 and us-west1 <= 4.
GCP_VMS=(
	"pp-pc00|pc00|t2d-standard-4|all|central|central"
	"pp-pc01|pc01|t2d-standard-8|uneven|central|central"
	"pp-pc02|pc02|t2d-standard-4|uneven,smoke|central|east"
	"pp-pc03|pc03|t2d-standard-2|uneven,smoke|central|west"
	"pp-pc04|pc04|t2d-standard-1|uneven|central|west"
	"pp-pc05|pc05|t2d-standard-4|even|central|central"
	"pp-pc06|pc06|t2d-standard-4|even|central|east"
	"pp-pc07|pc07|t2d-standard-4|even|central|west"
)
# Scale peers (E24): 32 x t2d-standard-2 (8 GB) in the central zone, ids
# pc10..pc41. Set scale-<N> = pc00 + the first N of them; N grows in place.
for ((_i = 10; _i < 42; _i++)); do GCP_VMS+=("pp-pc$_i|pc$_i|t2d-standard-2|scale|central|central"); done
unset _i
GCP_SCALE_NS="${GCP_SCALE_NS-4 8 16 32}" # empty = no scale block; quota fallback '4 8 16'

# What run runs: layouts in order, sets in order. Fallbacks (quota.sh names
# them): GCP_LAYOUTS="zone zone-delay" when us-east1/us-west1 have no T2D quota;
# GCP_SETS="uneven-small" when CPUS_ALL_REGIONS < 24.
GCP_LAYOUTS="${GCP_LAYOUTS:-zone regions}"
GCP_SETS="${GCP_SETS:-uneven even}"
# Link profiles per layout: "profile:delay_ms". The regions supply real delay;
# zone-delay stands in for it with netem (labelled emulated either way).
declare -A GCP_PROFILES=([zone]="lan:0" [regions]="fibre:0 cable:0" [zone-delay]="lan:0 fibre:20 cable:30" [smoke]="cable:0" [scale]="lan:0" [scale16]="lan:0 cable:0")
# Egress rate per profile (shape.sh), Mbit/s; lan is unshaped.
declare -A GCP_RATE_MBIT=([lan]=none [fibre]=100 [cable]=20)

# Quota need at peak (sets run one at a time): region metric need fallback.
# The scale block (pc00 + 32 x 2 vCPU) sets the central and global peaks.
GCP_QUOTA_NEED=(
	"us-central1 T2D_CPUS 68 GCP_SCALE_NS='4 8 16' (scale N max 16: needs 36; under 20 also GCP_SETS=uneven-small)"
	"us-east1 T2D_CPUS 4 GCP_LAYOUTS='zone zone-delay' (one zone, netem delay)"
	"us-west1 T2D_CPUS 4 GCP_LAYOUTS='zone zone-delay' (one zone, netem delay)"
	"us-central1 CPUS 2 none: the driver (e2) needs 2"
	"us-central1 SSD_TOTAL_GB 1020 GCP_SCALE_NS='4 8 16' (N max 16: needs 540)"
	"us-central1 INSTANCES 35 GCP_SCALE_NS='4 8 16' (N max 16: needs 19)"
	"us-east1 SSD_TOTAL_GB 60 GCP_LAYOUTS='zone zone-delay'"
	"us-west1 SSD_TOTAL_GB 60 GCP_LAYOUTS='zone zone-delay'"
	"global CPUS_ALL_REGIONS 72 GCP_SCALE_NS='4 8 16' (N max 16: needs 38; under 24 also GCP_SETS=uneven-small)"
)

# Run plan, hours. The up-front estimate (run-paper.sh estimate), every VM's
# --max-run-duration and the status ETA use these until the driver's own
# e23.sh/e24.sh --estimate after calibrate replaces the E23/E24 parts. E23 per
# layout.set: e23.sh --estimate at GCP_E23_BUDGET_H on the rehearsal's
# calibration fixture (BENCH_PROCS=4, 15 s per run; docs/benchmarks/
# rehearsal-1b.md): uneven x every profile with the ablation and the feat extras
# (first-run, busy peer, unsteady), even x cable; even x lan and even x fibre are
# cut, so zone.even has no E23 point and its block is skipped.
GCP_E23_BUDGET_H="${GCP_E23_BUDGET_H:-32}" # E23 cap over the whole run, incl. ablation and feat
declare -A GCP_EST_E23_H=([zone.uneven]=9.12 [zone.even]=0 [regions.uneven]=15.10 [regions.even]=7.03)
GCP_EST_E23_OTHER_H=25   # a layout.set not in the table (quota fallbacks): the largest block, rounded up
GCP_EST_ABLATION_H=0.8   # within the E23 hours: the floor ablation (0.25x, 4x)
GCP_EST_FEAT_H=1.68      # within the E23 hours: first-run arm, busy peer, unsteady profile
GCP_EST_E24_H=4.0        # e24.sh --estimate after its own cuts (E24_BUDGET_H 4), all N
GCP_EST_SETUP_H=0.75     # per set block: create, LAB-PC wait, install, stage, venv, network baseline, raw pull
GCP_EST_E5_H=0.5         # E5, once per layout
GCP_EST_ONCE_H=0.75      # first block only: pins, calibrate, interception start-up, run overhead
GCP_EST_SMOKE_H=1.5      # the whole smoke
GCP_BACKSTOP_MARGIN_PCT=50
GCP_BACKSTOP_MIN_H=4

# Cost guard (estimate from VM lifetimes; the bill is the truth).
GCP_PRICE_VCPU_H_USD=0.0422     # t2d on demand, us-central1, per vCPU hour
GCP_PRICE_DRIVER_H_USD=0.067    # e2-standard-2
# per VM-hour on top of the vCPUs: a 30 GB pd-balanced disk (USD 0.10 per
# GB-month) and the Cloud NAT gateway (USD 0.0014 per VM-hour); NAT traffic,
# inter-region egress and IAP are not in the estimate (a few USD)
GCP_PRICE_VM_EXTRA_H_USD="${GCP_PRICE_VM_EXTRA_H_USD:-0.0055}"
GCP_INR_PER_USD=84
GCP_COST_STOP_INR="${GCP_COST_STOP_INR:-18000}" # run stops and deletes the VMs above this

# Smoke: GT50_10 x every arm x 1 repeat, cable, set "smoke" (pc00 + pc02 + pc03).
GCP_SMOKE_WORKLOADS=GT50_10
