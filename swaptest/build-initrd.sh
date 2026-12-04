#!/bin/sh
# Builds the throwaway guest for the swap test into $WORK (default /tmp/bigmem2-swap):
#   vmlinuz     copy of the host kernel;  initrd.img  base BusyBox initramfs + /exp/{init,bigmem2,memtouch,nbd.ko}
# Same approach as ../../experiment/build-initrd.sh (memtouch.c is reused from there).
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-/tmp/bigmem2-swap}
BASE=${BASE:-$HOME/src/big-memory-rootfs/out/initramfs.cpio.gz}
KVER=$(uname -r)
(cd "$HERE/.." && cargo build --release --target x86_64-unknown-linux-musl)
mkdir -p "$WORK/stage/exp"
sudo -n install -m 0644 -o "$(id -u)" "/boot/vmlinuz-$KVER" "$WORK/vmlinuz"
zstd -q -d -f -o "$WORK/stage/exp/nbd.ko" "/lib/modules/$KVER/kernel/drivers/block/nbd.ko.zst"
musl-gcc -O2 -static -Wall -o "$WORK/stage/exp/memtouch" "$HERE/../../experiment/guest/memtouch.c"
install -m 0755 "$HERE/../target/x86_64-unknown-linux-musl/release/bigmem2" "$WORK/stage/exp/bigmem2"
install -m 0755 "$HERE/init" "$WORK/stage/exp/init"
(cd "$WORK/stage" && find exp | cpio -o -H newc -R 0:0 --quiet | gzip -1) > "$WORK/exp.cpio.gz"
cat "$BASE" "$WORK/exp.cpio.gz" > "$WORK/initrd.img"
ls -l "$WORK/vmlinuz" "$WORK/initrd.img"
