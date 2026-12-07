#!/usr/bin/env bash
# make.sh makes a base image a VM boots (VMSpec.BaseImage): a raw disk
# image the VM driver writes onto a blank disk at its first boot. The
# baseimages driver runs it, embedded in hostd, in a mount namespace and
# process group of its own, with the image in its environment:
#
#   WORK      a directory of its own to work in, which the driver removes
#   OUT       the raw image to write, in WORK, which the driver puts in place
#   URL       the cloud image, qcow2 or raw
#   SHA256    its sha256
#   PACKAGES  what apt installs in it, space-separated (ansible-core, which
#             a machine's golden phase runs); none leaves the image as its
#             distribution made it
#
# Asked to stop (SIGTERM), it undoes its mounts and loop device first.
# Run as root.
set -euo pipefail
# What it makes is read by others: the VMs' launchers, and the image's own
# users for what apt writes. hostd's unit runs it under umask 0077.
umask 022

fail() { echo "FAIL: $*" >&2; exit 1; }
[ "$(id -u)" = 0 ] || fail "must run as root"
: "${WORK:?}" "${OUT:?}" "${URL:?}" "${SHA256:?}"
packages=${PACKAGES:-}

mnt=$WORK/root
loop=
cleanup() {
	for m in boot/efi boot dev/pts dev proc sys run; do
		mountpoint -q "$mnt/$m" 2>/dev/null && umount -l "$mnt/$m"
	done
	mountpoint -q "$mnt" 2>/dev/null && umount -l "$mnt"
	[ -n "$loop" ] && losetup -d "$loop"
	rm -rf "$mnt" "$WORK/image" "$WORK/image.raw"
}
trap cleanup EXIT
# A signal ends it through its EXIT trap.
trap 'exit 143' TERM INT

# The cloud image, checked, made raw.
curl -fsSL --retry 3 -o "$WORK/image" "$URL"
echo "$SHA256  $WORK/image" | sha256sum -c --status || fail "$URL does not match its sha256"
qemu-img convert -O raw "$WORK/image" "$WORK/image.raw"
rm -f "$WORK/image"

# in_root runs a command chrooted into the image's root filesystem, with
# the host's resolver, so its package manager reaches its mirrors.
in_root() {
	chroot "$mnt" /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin DEBIAN_FRONTEND=noninteractive "$@"
}

if [ -n "$packages" ]; then
	# The root filesystem is the first partition, on Ubuntu's and Debian's
	# cloud images alike. Ubuntu's from 24.04 keep /boot on an extended
	# boot partition of its own (XBOOTLDR): 24.04's 16th, 26.04's 13th.
	loop=$(losetup --find --show --partscan "$WORK/image.raw")
	udevadm settle
	mkdir -p "$mnt"
	mount "${loop}p1" "$mnt"
	boot=$(lsblk -lnpo NAME,PARTTYPE "$loop" | awk 'tolower($2) == "bc13c2ff-59e6-4262-a352-b275fd6f7172" { print $1; exit }')
	[ -n "$boot" ] && mount "$boot" "$mnt/boot"
	for m in dev dev/pts proc sys run; do
		mount --bind "/$m" "$mnt/$m"
	done
	# The image's resolv.conf is a link into /run, to systemd-resolved's
	# files: the chroot uses the host's resolver through the bound /run
	# where the host runs systemd-resolved (Ubuntu). Where it does not
	# (Debian), the link leads nowhere, and the host's resolv.conf stands
	# in for it while the image is made.
	if [ ! -e "$mnt/etc/resolv.conf" ]; then
		mv "$mnt/etc/resolv.conf" "$mnt/etc/resolv.conf.tower-orig"
		cp /etc/resolv.conf "$mnt/etc/resolv.conf"
	fi

	# Fails rather than going on with stale lists: an install from them
	# says only that the package is not there.
	in_root apt-get update -q --error-on=any
	# shellcheck disable=SC2086 # one word a package
	in_root apt-get install -qy --no-install-recommends $packages
	in_root apt-get clean
	rm -rf "$mnt/var/lib/apt/lists/"*

	# The image's own resolv.conf back.
	if [ -e "$mnt/etc/resolv.conf.tower-orig" ] || [ -L "$mnt/etc/resolv.conf.tower-orig" ]; then
		rm -f "$mnt/etc/resolv.conf"
		mv "$mnt/etc/resolv.conf.tower-orig" "$mnt/etc/resolv.conf"
	fi

	for m in run sys proc dev/pts dev boot; do
		mountpoint -q "$mnt/$m" && umount "$mnt/$m"
	done
	umount "$mnt"
	losetup -d "$loop"
	loop=
fi
mv "$WORK/image.raw" "$OUT"
chmod 0644 "$OUT"
