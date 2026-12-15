#!/usr/bin/env bash
# Installs what hostd's drivers run on a host (docs/runbook/deploy.md):
# the packages (ZFS, Docker, git, qemu-img), Cloud Hypervisor and its
# firmware, BuildKit as a service, and the tailscale boxes run, each at
# the version versions.env pins and checked against its sha256. It leaves
# Docker with live-restore on, so containers and VMs outlive a restart of
# dockerd.
# Idempotent. Run as root, on Ubuntu or Debian.
#
# Ubuntu ships ZFS's kernel module built. Debian ships it as source, in
# contrib, built by DKMS against the headers of each kernel installed: the
# script enables contrib and installs zfs-dkms with the headers of the
# running kernel and of the kernel metapackage, so the module is built now
# and again for every kernel an upgrade brings.
#
# TOWER_REGISTRY_HTTP, if set, is a registry (host:port) served over plain
# HTTP, as the testbed's is, which Docker and BuildKit are told to use so.
# A production registry is served over TLS and needs nothing here.
#
# TOWER_BUILD_SUBNET, if set, is the build steps' network
# (10.231.0.0/24 otherwise): it must be no other network of the host's.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=deploy/hostd/versions.env
. "$here/versions.env"

fail() { echo "FAIL: $*" >&2; exit 1; }
[ "$(id -u)" = 0 ] || fail "must run as root"

# fetch URL SHA256 DEST fetches a file once, checked, and installs it.
fetch() {
	local url=$1 sum=$2 dest=$3 mode=${4:-0755} tmp
	if [ -f "$dest" ] && echo "$sum  $dest" | sha256sum -c --status; then
		return 0
	fi
	tmp=$(mktemp)
	curl -fsSL --retry 3 -o "$tmp" "$url"
	echo "$sum  $tmp" | sha256sum -c --status || { rm -f "$tmp"; fail "$url does not match its sha256"; }
	install -D -m "$mode" "$tmp" "$dest"
	rm -f "$tmp"
	echo "installed $dest"
}

# install_packages PACKAGE... installs packages, updating the package lists only
# when they are not found as they are.
install_packages() {
	DEBIAN_FRONTEND=noninteractive apt-get install -qy --no-install-recommends "$@" >/dev/null ||
		{ apt-get update -q && DEBIAN_FRONTEND=noninteractive apt-get install -qy --no-install-recommends "$@"; }
}

# enable_contrib adds the contrib component of every Debian archive the
# host uses (whatever mirror serves it: apt says which sources are
# Debian's, by their Release files' Origin) that has main without it, in
# a file of its own. No source file is edited, and no other repository's
# is named.
enable_contrib() {
	local list=/etc/apt/sources.list.d/tower-debian-contrib.list wanted
	apt-get update -q >/dev/null
	wanted=$(apt-cache policy | awk '
		$2 ~ /^https?:/ { url = $2; n = split($3, s, "/"); suite = s[1]; comp = s[n > 1 ? 2 : 1] }
		/[ ,]o=Debian,/ && comp == "main" { main[url " " suite] = 1 }
		/[ ,]o=Debian,/ && comp == "contrib" { contrib[url " " suite] = 1 }
		END { for (k in main) if (!(k in contrib)) print "deb " k " contrib" }' | sort)
	[ -n "$wanted" ] || return 0
	{
		echo "# Written by deploy/hostd/install-deps.sh: Debian's contrib, for zfs-dkms."
		echo "$wanted"
	} >"$list"
	echo "enabled contrib: $list"
	apt-get update -q
}

# shellcheck source=/dev/null
distro=$(. /etc/os-release && echo "$ID")
case $distro in
ubuntu) ;;
debian)
	enable_contrib
	# DKMS builds ZFS's module here; the metapackage's headers follow
	# every kernel upgrade, the running kernel's build it now.
	install_packages "linux-headers-$(uname -r)" "linux-headers-$(dpkg --print-architecture)" dkms
	# Under Secure Boot the kernel loads the module only once DKMS's
	# signing key is enrolled (mokutil --import, then a reboot).
	if command -v mokutil >/dev/null && mokutil --sb-state 2>/dev/null | grep -q enabled; then
		echo "Secure Boot is on: enroll DKMS's key (mokutil --import /var/lib/dkms/mok.pub) and reboot if modprobe zfs fails" >&2
	fi
	install_packages zfs-dkms
	# Debian's docker.io only recommends its CLI, which the runbooks and
	# the testbed use.
	install_packages docker-cli
	;;
*) fail "$distro is neither Ubuntu nor Debian" ;;
esac
# shellcheck disable=SC2086
install_packages $TOWER_HOSTD_PACKAGES
modprobe zfs

fetch "$TOWER_CH_URL" "$TOWER_CH_SHA256" /usr/local/bin/cloud-hypervisor
# The firmware is read by Cloud Hypervisor inside each VM's container.
fetch "$TOWER_FW_URL" "$TOWER_FW_SHA256" /usr/local/share/tower/CLOUDHV.fd 0644

# BuildKit: buildkitd as a service on its own socket, root's alone.
bk=/usr/local/lib/tower/buildkit-$TOWER_BUILDKIT_VERSION
if [ ! -x "$bk/bin/buildkitd" ]; then
	fetch "$TOWER_BUILDKIT_URL" "$TOWER_BUILDKIT_SHA256" "$bk.tar.gz" 0644
	mkdir -p "$bk"
	tar -xzf "$bk.tar.gz" -C "$bk"
	rm -f "$bk.tar.gz"
fi
for b in "$bk"/bin/*; do ln -sf "$b" "/usr/local/bin/$(basename "$b")"; done

# tailscale's static build, which hostd binds read-only into each box that
# joins a tailnet (docs/decisions/tailnet.md); it never runs on the host
# from here. The link is what hostd's --tailscaled and --tailscale name.
ts=/usr/local/lib/tower/tailscale-$TOWER_TAILSCALE_VERSION
if [ ! -x "$ts/tailscaled" ]; then
	fetch "$TOWER_TAILSCALE_URL" "$TOWER_TAILSCALE_SHA256" "$ts.tgz" 0644
	mkdir -p "$ts"
	tar -xzf "$ts.tgz" -C "$ts" --strip-components=1
	rm -f "$ts.tgz"
fi
ln -sfn "$ts" /usr/local/lib/tower/tailscale

# A build step's network (docs/decisions/images.md): a network namespace
# of its own on the bridge tower-build0, which is no workstream's, whose
# packets reach the internet and DNS, and nothing of the host's nor any
# other bridge's: the nftables table tower_build, loaded as buildkitd
# starts.
cni=/usr/local/lib/tower/cni-$TOWER_CNI_VERSION
if [ ! -x "$cni/bridge" ]; then
	fetch "$TOWER_CNI_URL" "$TOWER_CNI_SHA256" "$cni.tgz" 0644
	mkdir -p "$cni"
	tar -xzf "$cni.tgz" -C "$cni"
	rm -f "$cni.tgz"
fi
build_subnet=${TOWER_BUILD_SUBNET:-10.231.0.0/24}
mkdir -p /etc/buildkit
cat >/etc/buildkit/cni.conflist <<EOF
{
  "cniVersion": "1.0.0",
  "name": "tower-build",
  "plugins": [
    {
      "type": "bridge",
      "bridge": "tower-build0",
      "isDefaultGateway": true,
      "ipMasq": true,
      "ipam": {"type": "host-local", "ranges": [[{"subnet": "$build_subnet"}]]}
    },
    {"type": "firewall", "backend": "iptables"}
  ]
}
EOF
install -m 0644 "$here/build-network.nft" /etc/buildkit/build-network.nft
nft -c -f /etc/buildkit/build-network.nft

{
	echo "# Written by deploy/hostd/install-deps.sh."
	echo "[worker.oci]"
	echo "  enabled = true"
	echo "  gc = true"
	echo "  networkMode = \"cni\""
	echo "  cniConfigPath = \"/etc/buildkit/cni.conflist\""
	echo "  cniBinaryPath = \"$cni\""
	echo "[worker.containerd]"
	echo "  enabled = false"
	# A build step resolves through public servers, as a guest does
	# (hostd's --guest-dns). BuildKit gives it the host's resolv.conf
	# otherwise, which on a tailnet host names tailscale's resolver at
	# 100.100.100.100 and an fd7a:: address, both of which the build
	# network drops (build-network.nft): no step could resolve a name.
	echo "[dns]"
	echo "  nameservers = [\"1.1.1.1\", \"9.9.9.9\"]"
	if [ -n "${TOWER_REGISTRY_HTTP:-}" ]; then
		echo "[registry.\"$TOWER_REGISTRY_HTTP\"]"
		echo "  http = true"
	fi
} >/etc/buildkit/buildkitd.toml
install -m 0644 "$here/buildkitd.service" /etc/systemd/system/buildkitd.service
systemctl daemon-reload
systemctl enable buildkitd.service >/dev/null
systemctl restart buildkitd.service

# What the guests reach (docs/decisions/traffic.md): the nftables table
# tower_guest, loaded before Docker starts. Docker requires it, so a table
# that fails to load keeps every container down rather than any guest
# unfenced.
install -d -m 0755 /etc/tower
# The site's own exceptions, included by guest-network.nft; left as they are.
install -d -m 0755 /etc/tower/guest-network.d
install -m 0644 "$here/guest-network.nft" /etc/tower/guest-network.nft
nft -c -f /etc/tower/guest-network.nft
install -m 0644 "$here/tower-guest-network.service" /etc/systemd/system/tower-guest-network.service
systemctl daemon-reload
systemctl enable tower-guest-network.service >/dev/null
# A reload replaces the table without a moment unfenced; a restart would
# restart Docker too, which requires it.
systemctl reload-or-restart tower-guest-network.service

# Docker: live-restore, and the plain-HTTP registry if there is one.
python3 - "${TOWER_REGISTRY_HTTP:-}" <<'EOF'
import json, os, sys
path = "/etc/docker/daemon.json"
conf = {}
if os.path.exists(path):
    with open(path) as f:
        conf = json.load(f)
conf["live-restore"] = True
reg = sys.argv[1]
if reg:
    regs = conf.setdefault("insecure-registries", [])
    if reg not in regs:
        regs.append(reg)
os.makedirs("/etc/docker", exist_ok=True)
with open(path, "w") as f:
    json.dump(conf, f, indent=2)
EOF
systemctl enable docker.service >/dev/null
systemctl restart docker.service

echo "cloud-hypervisor $(cloud-hypervisor --version)"
echo "$(buildkitd --version)"
docker version --format 'docker {{.Server.Version}}'
zfs version | head -n 1
