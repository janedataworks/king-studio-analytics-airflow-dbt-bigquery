#!/usr/bin/env bash
# One-time setup of the GCP VM (Ubuntu 24.04). Run as your own login user (needs sudo):
#   curl -fsSL https://raw.githubusercontent.com/janedataworks/king-studio-analytics-airflow-dbt-bigquery/main/scripts/vm_setup.sh | bash
# Installs Docker Engine + Compose plugin (official Docker apt repo), clones the repo into /opt/king-studio
# owned by the `deploy` user (the account GitHub Actions uses to deploy), and prepares secrets/ and logs/.
# Safe to run again.
set -euo pipefail

REPO_URL="https://github.com/janedataworks/king-studio-analytics-airflow-dbt-bigquery.git"
APP_DIR="/opt/king-studio"
DEPLOY_USER="deploy"

echo "== 1. Docker Engine + Compose plugin"
if ! command -v docker >/dev/null 2>&1; then
  sudo apt-get update -q
  sudo apt-get install -y -q ca-certificates curl git
  sudo install -m 0755 -d /etc/apt/keyrings
  sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  sudo chmod a+r /etc/apt/keyrings/docker.asc
  # shellcheck disable=SC1091
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu \
$(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}") stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -q
  sudo apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
sudo systemctl enable --now docker   # containers (restart: always) come back after a reboot
docker --version && docker compose version

echo "== 2. deploy user (created by GCP from the SSH key added in the console)"
if ! id "$DEPLOY_USER" >/dev/null 2>&1; then
  echo "User $DEPLOY_USER does not exist: add the deploy SSH public key to the VM first (see docs/runbook-vm.md)" >&2
  exit 1
fi
sudo usermod -aG docker "$DEPLOY_USER"
sudo usermod -aG docker "$USER"

echo "== 3. Repository in $APP_DIR"
if [ ! -d "$APP_DIR/.git" ]; then
  sudo git clone "$REPO_URL" "$APP_DIR"
fi
sudo mkdir -p "$APP_DIR/secrets" "$APP_DIR/logs"
sudo chown -R "$DEPLOY_USER:$DEPLOY_USER" "$APP_DIR"
sudo chmod 700 "$APP_DIR/secrets"
sudo -u "$DEPLOY_USER" git config --global --add safe.directory "$APP_DIR"

echo
echo "Done. Next (docs/runbook-vm.md, part 2):"
echo "  - put .env and secrets/gcp-sa.json into $APP_DIR (owner $DEPLOY_USER)"
echo "  - log out and back in (docker group), then: sudo -u $DEPLOY_USER bash $APP_DIR/scripts/deploy.sh"
