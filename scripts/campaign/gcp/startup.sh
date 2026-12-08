#!/bin/bash
# startup.sh: the startup script of every measured VM (runs as root at each
# boot). Fetches lab-pc.sh from the driver's serve.sh, checks its sha256 from
# metadata, and runs lab-pc.sh setup for the lab user. Its last line, on the
# serial console, is the LAB-PC line, or LAB-SETUP-ERROR <why> (vms.sh wait reads both).
set -u
say() { echo "$*"; echo "$*" >/dev/ttyS0 2>/dev/null || true; }
md() { curl -fsS -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/instance/attributes/$1"; }
line_file=/var/lib/pipedpeer-lab/lab-pc.line
if [[ -s $line_file ]]; then say "$(cat "$line_file")"; exit 0; fi
drv="$(md lab-driver-ip)" || { say "LAB-SETUP-ERROR no lab-driver-ip metadata"; exit 1; }
sha="$(md lab-sha256)" || { say "LAB-SETUP-ERROR no lab-sha256 metadata"; exit 1; }
user="$(md lab-user)" || user=lab
id "$user" >/dev/null 2>&1 || useradd -m -s /bin/bash "$user" || { say "LAB-SETUP-ERROR useradd $user"; exit 1; }
for _ in $(seq 90); do
	curl -fsS -o /tmp/lab-pc.sh "http://$drv:8000/lab-pc.sh" && break
	sleep 10
done
[[ -s /tmp/lab-pc.sh ]] || { say "LAB-SETUP-ERROR cannot fetch lab-pc.sh from $drv:8000"; exit 1; }
echo "$sha  /tmp/lab-pc.sh" | sha256sum -c --quiet || { say "LAB-SETUP-ERROR lab-pc.sh sha256 mismatch"; exit 1; }
if ! SUDO_USER="$user" bash /tmp/lab-pc.sh setup >/var/log/pipedpeer-lab-setup.log 2>&1; then
	say "LAB-SETUP-ERROR lab-pc.sh setup failed: $(tail -1 /var/log/pipedpeer-lab-setup.log)"
	exit 1
fi
say "$(cat "$line_file")"
