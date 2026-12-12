#!/bin/sh
set -eu
# Docker-in-Docker may omit this kernel device even for a privileged node.
# Create the real device inside this node, never a fake log or a host mount.
if [ ! -e /dev/kmsg ]; then
    mknod /dev/kmsg c 1 11
fi
# This is an ephemeral test node. Keep its inner image store in RAM so
# Docker does not need disk space for a second unpacked copy of every image.
mkdir -p /var/lib/netpol-runtime
mount -t tmpfs -o size=3g,mode=0755 tmpfs /var/lib/netpol-runtime
cp -a /var/lib/containerd/. /var/lib/netpol-runtime/
mount --bind /var/lib/netpol-runtime /var/lib/containerd
exec /usr/local/bin/entrypoint "$@"
