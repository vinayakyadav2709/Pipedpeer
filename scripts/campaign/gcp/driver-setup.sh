#!/usr/bin/env bash
# driver-setup.sh: makes the GCP driver VM (Ubuntu 24.04) ready; run on the
# driver from the checkout by run-paper.sh up. setup-driver.sh is Fedora-only,
# so this installs the same tools with apt, builds pipedpeer (go.mod asks for a
# newer Go than Ubuntu's, so GOTOOLCHAIN=auto fetches it), runs
# check-driver.sh --no-r2 and starts serve.sh under systemd --user (pp-serve).
# Prints DRIVER-READY <ip> <sha256 of the served lab-pc.sh> at the end.
set -euo pipefail
REPO="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
CAMP="$REPO/scripts/campaign"
# shellcheck source=scripts/campaign/gcp/config.sh
source "$CAMP/gcp/config.sh"
export DEBIAN_FRONTEND=noninteractive
sudo apt-get update -qq
sudo apt-get install -y -qq pssh parallel rsync nmap iperf3 openssh-client python3-matplotlib \
	python3-pandas python3-scipy python3-pytest rclone shellcheck golang-go make pipx git curl >/dev/null
if ! command -v uv >/dev/null 2>&1; then
	pipx install -q uv >/dev/null
	sudo ln -sf "$HOME/.local/bin/uv" /usr/local/bin/uv
fi
command -v gcloud >/dev/null 2>&1 || sudo snap install google-cloud-cli --classic
(cd "$REPO" && GOTOOLCHAIN=auto make -s build >/dev/null)
[[ -x $REPO/bin/pipedpeer ]] || { echo "DRIVER-ERROR build produced no bin/pipedpeer" >&2; exit 1; }
if [[ ! -f $HOME/.ssh/pipedpeer-lab ]]; then
	mkdir -p "$HOME/.ssh"; chmod 700 "$HOME/.ssh"
	ssh-keygen -q -t ed25519 -N '' -f "$HOME/.ssh/pipedpeer-lab"
fi
"$CAMP/check-driver.sh" --no-r2
sudo loginctl enable-linger "$USER"
ip="$(hostname -I | awk '{ print $1 }')"
systemctl --user stop pp-serve 2>/dev/null || true
systemd-run --user --unit=pp-serve --collect bash "$CAMP/serve.sh" "$ip" "$GCP_LAB_CIDR"
for _ in $(seq 30); do curl -fsS -o /dev/null "http://$ip:8000/lab-pc.sh" && break; sleep 2; done
curl -fsS -o /dev/null "http://$ip:8000/lab-pc.sh" || { echo "DRIVER-ERROR serve.sh is not answering on $ip:8000" >&2; exit 1; }
echo "DRIVER-READY $ip $(sha256sum "$REPO/results/lab/serve/lab-pc.sh" | cut -d' ' -f1)"
