#!/bin/bash
# Rendered by the borg queen into a burst VM's `startup-script` metadata.
# Runs as root on every boot; the marker makes it a no-op after the first.
# Secrets (tailnet key, one-time enrollment token) come from instance metadata
# and the queen removes them there once the drone heartbeats.
set -uo pipefail
MARK=/var/lib/borg-burst-bootstrapped
[ -e "$MARK" ] && exit 0
QUEEN_URL=__QUEEN_URL_SHELL__
DRONE_QUEEN_URL=__DRONE_QUEEN_URL_SHELL__
DRONE='__DRONE__'
TAG='__TAG__'
TRUST='__TRUST__'
MAX_VCPU='__MAX_VCPU__'
MAX_MEM_MIB='__MAX_MEM_MIB__'
# The queen's own build as a published release asset and its SHA-256; empty
# when the queen is not a release build.
BORG_URL='__BORG_URL__'
BORG_SHA256='__BORG_SHA256__'
MD=http://metadata.google.internal/computeMetadata/v1/instance/attributes
stage=setup
stage_start=$SECONDS
W=
progress() { printf 'borg-burst-stage v1 %s %s %s\n' "$stage" "$1" "$((SECONDS - stage_start))"; }
begin() {
  progress done
  stage=$1
  stage_start=$SECONDS
  progress running
}
cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    progress failed
  fi
  if [ -n "$W" ]; then
    cd /
    rm -rf -- "$W"
  fi
}
trap cleanup EXIT
progress running
W=$(mktemp -d) || exit 1
cd "$W" || exit 1
begin metadata
md() { curl -fsS --connect-timeout 3 --max-time 10 -H 'Metadata-Flavor: Google' "$MD/$1"; }
md borg-ts-authkey > ts.key || { echo "borg-burst: no tailnet key in metadata"; exit 2; }
md borg-enroll-token > drone.token || { echo "borg-burst: no enrollment token in metadata"; exit 3; }
begin packages
export DEBIAN_FRONTEND=noninteractive
id runner >/dev/null 2>&1 || useradd -m -s /bin/bash runner || exit 10
# Burst VMs are replaced instead of upgraded in place. Stop the periodic
# apt jobs that can take the dpkg lock while the bootstrap is installing.
systemctl mask --now apt-daily.timer apt-daily-upgrade.timer apt-daily.service \
  apt-daily-upgrade.service unattended-upgrades.service >/dev/null 2>&1 || true
echo 'DPkg::Lock::Timeout "600";' > /etc/apt/apt.conf.d/90borg-burst-lock-wait || exit 10
# The toolchain script requires the shellcheck command but does not install
# it; without it the baseline check fails (rc=1) on a fresh VM.
if ! command -v curl >/dev/null || ! command -v protoc >/dev/null ||
  ! command -v psql >/dev/null || ! command -v shellcheck >/dev/null ||
  ! dpkg-query -W -f='${db:Status-Status}\n' postgresql 2>/dev/null | grep -qx installed; then
  timeout 300 apt-get update -q >/dev/null &&
    timeout 720 apt-get install -y -q curl protobuf-compiler postgresql shellcheck >/dev/null ||
    { echo "borg-burst: apt extras failed"; exit 10; }
fi
systemctl disable --now postgresql >/dev/null 2>&1 || true
begin tailnet
command -v tailscale >/dev/null ||
  curl -fsSL --connect-timeout 10 --max-time 30 https://tailscale.com/install.sh | timeout 300 sh >/dev/null 2>&1 ||
  exit 11
timeout 120 tailscale up --auth-key="file:$W/ts.key" --hostname="$DRONE" --advertise-tags="$TAG" || { shred -u ts.key; echo "borg-burst: tailscale up failed"; exit 11; }
shred -u ts.key
begin queen
# Accept the release asset only when its bytes match the running Queen.
if [ -n "$BORG_URL" ] && [ -n "$BORG_SHA256" ]; then
  if timeout 300 curl -fsSL --connect-timeout 20 --max-time 120 --retry 3 -o borg.tmp "$BORG_URL" &&
    printf '%s  borg.tmp\n' "$BORG_SHA256" | sha256sum -c - >/dev/null 2>&1 &&
    mv borg.tmp borg; then
    echo "borg-burst: drone binary from the release $(date -u +%FT%TZ)"
  else
    echo "borg-burst: release binary unavailable or not the queen's; fetching it from the queen"
  fi
fi
if [ ! -s borg ]; then
  # The tailnet fallback can take over 13 minutes at its observed 30 KB/s.
  fallback_start=$SECONDS
  while (( SECONDS - fallback_start < 300 )); do
    if curl -fsS --connect-timeout 5 --max-time 1200 --speed-limit 1024 --speed-time 60 \
      -o borg.tmp "$QUEEN_URL/bootstrap/borg" && [ -s borg.tmp ] && mv borg.tmp borg; then
      echo "borg-burst: drone binary from the queen $(date -u +%FT%TZ)"
      break
    fi
    sleep 10
  done
fi
[ -s borg ] || { echo "borg-burst: could not fetch the drone binary from $QUEEN_URL"; exit 12; }
curl -fsS --connect-timeout 5 --max-time 60 -o toolchain.sh "$QUEEN_URL/bootstrap/toolchain.sh" &&
  [ -s toolchain.sh ] || { echo "borg-burst: could not fetch the toolchain script"; exit 13; }
begin toolchain
# Current installers validate burst hosts without requiring runner sudo.
# Older installers stop at the sudo check. Run their remaining tool probes
# with the runner's permissions before accepting the installation.
BORG_BURST_TOOLCHAIN=1 bash ./toolchain.sh --install > /var/log/borg-toolchain.log 2>&1
rc=$?
if [ "$rc" -eq 1 ] && tail -n 1 /var/log/borg-toolchain.log | grep -qx 'sudo: a password is required'; then
  (
    probe=(timeout 30 sudo -H -u runner --)
    "${probe[@]}" rustc --version &&
      "${probe[@]}" cargo --version &&
      "${probe[@]}" cargo nextest --version &&
      "${probe[@]}" cargo kani --version
  ) >> /var/log/borg-toolchain.log 2>&1
  rc=$?
fi
if [ "$rc" -ne 0 ]; then
  echo "borg-burst: toolchain FAILED rc=$rc"
  exit 15
fi
echo "borg-burst: toolchain ok"
begin enrollment
install -m 755 ./borg /usr/local/bin/borg || exit 14
/usr/local/bin/borg drone install --queen "$DRONE_QUEEN_URL" __QUEEN_URL_ARGS__ --token-file "$W/drone.token" \
  --trust "$TRUST" --max-vcpu "$MAX_VCPU" --max-mem-mib "$MAX_MEM_MIB" __EXTRA_LABEL_ARGS__
rc=$?
shred -u drone.token
[ "$rc" -eq 0 ] || { echo "borg-burst: drone install rc=$rc"; exit 14; }
begin cache
# Jobs run as borg-job and share the toolchain's Cargo registry and git
# caches. Read CARGO_HOME from the cargo wrapper the toolchain script installs
# so this script names no host-specific path.
CARGO_CACHE_HOME=$(sed -n 's/^export CARGO_HOME=//p' /usr/local/bin/cargo 2>/dev/null)
if [ -n "$CARGO_CACHE_HOME" ]; then
  mkdir -p "$CARGO_CACHE_HOME/registry" "$CARGO_CACHE_HOME/git"
  chown -R borg-job: "$CARGO_CACHE_HOME/registry" "$CARGO_CACHE_HOME/git"
else
  echo "borg-burst: no CARGO_HOME in /usr/local/bin/cargo; Cargo caches not prepared"
fi
touch "$MARK" || exit 16
progress done
echo "borg-burst: BOOTSTRAP_DONE $DRONE"
