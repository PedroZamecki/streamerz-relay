#!/usr/bin/env bash
# Installs or updates streamerz-relay on a Debian, Ubuntu or Oracle Linux server. Run as root:
#
#   curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
#     | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=caddy bash
#
# EXPOSE=caddy   Caddy on ports 80 and 443 with automatic HTTPS (the domain points at this server)
# EXPOSE=tunnel  Cloudflare Tunnel: no open port at all; give CLOUDFLARE_TUNNEL_TOKEN
# EXPOSE=none    only the relay on 127.0.0.1:8787, for your own proxy
# VERSION=v0.1.0 a given release instead of the latest
#
# Running it again updates the relay and keeps /etc/streamerz-relay.env.
set -euo pipefail

REPO=PedroZamecki/streamerz-relay
EXPOSE=${EXPOSE:-caddy}
VERSION=${VERSION:-latest}
ENV_FILE=/etc/streamerz-relay.env

say() { printf '\n== %s\n' "$*"; }
[ "$(id -u)" = 0 ] || { echo "Run as root (sudo)."; exit 1; }

case "$(uname -m)" in
  x86_64|amd64) ARCH=x86_64 ;;
  aarch64|arm64) ARCH=aarch64 ;;
  *) echo "Unsupported CPU: $(uname -m)"; exit 1 ;;
esac

if command -v apt-get >/dev/null; then PKG=apt; elif command -v dnf >/dev/null; then PKG=dnf; else PKG=none; fi
install_pkgs() {
  case $PKG in
    apt) DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "$@" >/dev/null ;;
    dnf) dnf install -y -q "$@" >/dev/null ;;
    *) echo "Install $* yourself, then run this again."; exit 1 ;;
  esac
}
[ $PKG = apt ] && apt-get update -qq
command -v curl >/dev/null || install_pkgs curl
command -v openssl >/dev/null || install_pkgs openssl

say "Downloading streamerz-relay ($VERSION, $ARCH)"
if [ "$VERSION" = latest ]; then BASE="https://github.com/$REPO/releases/latest/download"
else BASE="https://github.com/$REPO/releases/download/$VERSION"; fi
NAME="streamerz-relay-$ARCH-linux.tar.gz"
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
curl -fsSL -o "$TMP/$NAME" "$BASE/$NAME"
curl -fsSL -o "$TMP/$NAME.sha256" "$BASE/$NAME.sha256"
(cd "$TMP" && sha256sum -c "$NAME.sha256" >/dev/null) || { echo "Checksum mismatch, nothing installed."; exit 1; }
tar -xzf "$TMP/$NAME" -C "$TMP"
install -m 755 "$TMP/streamerz-relay" /usr/local/bin/streamerz-relay

if [ ! -f "$ENV_FILE" ]; then
  say "Writing $ENV_FILE"
  # Private from the start; what comes after (repository keys) must stay readable by others.
  install -m 600 /dev/null "$ENV_FILE"
  cat > "$ENV_FILE" <<CONF
KICK_CLIENT_ID=${KICK_CLIENT_ID:-}
KICK_CLIENT_SECRET=${KICK_CLIENT_SECRET:-}
AUTH_MODE=${AUTH_MODE:-shared_secret}
RELAY_SHARED_SECRET=$(openssl rand -hex 32)
STREAMERZ_VERIFY_URL=${STREAMERZ_VERIFY_URL:-}
STREAMERZ_REQUIRED_FEATURE=kick_follows
HOST=127.0.0.1
PORT=8787
IDLE_UNSUBSCRIBE_MS=600000
WORKERS=2
CONF
fi

curl -fsSL -o /etc/systemd/system/streamerz-relay.service \
  "https://raw.githubusercontent.com/$REPO/main/deploy/streamerz-relay.service"
systemctl daemon-reload
systemctl enable streamerz-relay >/dev/null 2>&1
NEED_KICK=0
# Without the Kick app the relay can't start: it waits for the settings.
if grep -qE '^KICK_CLIENT_(ID|SECRET)=$' "$ENV_FILE"; then NEED_KICK=1; else systemctl restart streamerz-relay; fi

open_port() {
  # Oracle's images reject everything but SSH in iptables, besides the cloud security list.
  if command -v firewall-cmd >/dev/null && firewall-cmd --state >/dev/null 2>&1; then
    firewall-cmd --permanent --add-service=http --add-service=https >/dev/null && firewall-cmd --reload >/dev/null
  elif command -v ufw >/dev/null && ufw status | grep -q active; then
    ufw allow 80/tcp >/dev/null; ufw allow 443/tcp >/dev/null
  elif command -v iptables >/dev/null; then
    for p in 80 443; do
      iptables -C INPUT -p tcp --dport $p -m state --state NEW -j ACCEPT 2>/dev/null && continue
      # Before the first REJECT, where Oracle's images end the chain.
      at=$(iptables -L INPUT --line-numbers -n | awk '$2 == "REJECT" { print $1; exit }')
      if [ -n "$at" ]; then iptables -I INPUT "$at" -p tcp --dport $p -m state --state NEW -j ACCEPT
      else iptables -A INPUT -p tcp --dport $p -m state --state NEW -j ACCEPT; fi
    done
    command -v netfilter-persistent >/dev/null && netfilter-persistent save >/dev/null 2>&1 || true
  fi
}

case $EXPOSE in
  caddy)
    : "${RELAY_DOMAIN:?Set RELAY_DOMAIN, for example acc.streamerz.app}"
    if ! command -v caddy >/dev/null; then
      say "Installing Caddy"
      if [ $PKG = apt ]; then
        install_pkgs debian-keyring debian-archive-keyring apt-transport-https gnupg
        curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/gpg.key | gpg --dearmor --yes -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
        curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt > /etc/apt/sources.list.d/caddy-stable.list
        apt-get update -qq && install_pkgs caddy
      else
        dnf install -y -q 'dnf-command(copr)' >/dev/null && dnf copr enable -y -q @caddy/caddy >/dev/null && install_pkgs caddy
      fi
    fi
    curl -fsSL "https://raw.githubusercontent.com/$REPO/main/deploy/Caddyfile" | sed "s/{\$RELAY_DOMAIN:acc.streamerz.app}/$RELAY_DOMAIN/" > /etc/caddy/Caddyfile
    open_port || echo "Could not open ports 80 and 443 in the firewall: open them yourself."
    systemctl enable caddy >/dev/null 2>&1; systemctl reload-or-restart caddy
    URL="https://$RELAY_DOMAIN"
    ;;
  tunnel)
    : "${CLOUDFLARE_TUNNEL_TOKEN:?Set CLOUDFLARE_TUNNEL_TOKEN from Cloudflare Zero Trust, Networks, Tunnels}"
    if ! command -v cloudflared >/dev/null; then
      say "Installing cloudflared"
      if [ $PKG = apt ]; then
        install -d -m 0755 /usr/share/keyrings
        curl -fsSL https://pkg.cloudflare.com/cloudflare-main.gpg > /usr/share/keyrings/cloudflare-main.gpg
        echo 'deb [signed-by=/usr/share/keyrings/cloudflare-main.gpg] https://pkg.cloudflare.com/cloudflared any main' > /etc/apt/sources.list.d/cloudflared.list
        apt-get update -qq && install_pkgs cloudflared
      else
        curl -fsSL https://pkg.cloudflare.com/cloudflared-ascii.repo > /etc/yum.repos.d/cloudflared.repo && install_pkgs cloudflared
      fi
    fi
    cloudflared service uninstall >/dev/null 2>&1 || true
    cloudflared service install "$CLOUDFLARE_TUNNEL_TOKEN" >/dev/null
    URL="https://${RELAY_DOMAIN:-<your tunnel hostname>}"
    ;;
  none) URL="http://127.0.0.1:8787" ;;
  *) echo "EXPOSE must be caddy, tunnel or none"; exit 1 ;;
esac

if [ $PKG = apt ] && ! dpkg -s unattended-upgrades >/dev/null 2>&1; then
  say "Turning on automatic security updates"
  install_pkgs unattended-upgrades
fi

say "Done"
echo "Relay:        $URL"
echo "Kick webhook: $URL/api/v1/kick/events"
[ "$EXPOSE" = none ] && echo "              (put your HTTPS proxy in front of it)"
echo "Settings:     $ENV_FILE"
if [ "$NEED_KICK" = 1 ]; then
  echo
  echo "Next: put your Kick app's KICK_CLIENT_ID and KICK_CLIENT_SECRET in $ENV_FILE, then"
  echo "      sudo systemctl restart streamerz-relay"
fi
echo "Relay secret for Streamerz (Accounts, Kick, Custom VPS relay): sudo grep RELAY_SHARED_SECRET $ENV_FILE"
