#!/usr/bin/env bash
set -euo pipefail
base="${1:-/var/tmp/pgb}"
mkdir -p "$base/lists/partial" "$base/cache/archives/partial" "$base/root" "$base/bin"
opts=(-o "Dir::State::Lists=$base/lists" -o "Dir::Cache=$base/cache" -o APT::Sandbox::User=root -o Debug::NoLocking=1)
apt-get "${opts[@]}" update >&2
apt-get "${opts[@]}" install -y --download-only --no-install-recommends pgbouncer >&2
for deb in "$base"/cache/archives/*.deb; do dpkg -x "$deb" "$base/root"; done
cat > "$base/bin/pgbouncer-plain" <<PLAIN
#!/bin/sh
export LD_LIBRARY_PATH=$base/root/usr/lib/$(uname -m)-linux-gnu
exec $base/root/usr/sbin/pgbouncer "\$@"
PLAIN
cat > "$base/bin/pgbouncer" <<SHIM
#!/bin/sh
sed -i 's/^ignore_startup_parameters = .*/&,search_path/' "\$1"
chown -R postgres "\$(dirname "\$1")"
alive="\$(mktemp -u)"
mkfifo -m 666 "\$alive"
setpriv --reuid=postgres --regid=postgres --clear-groups sh -c \
  '$base/bin/pgbouncer-plain "\$1" & cat "\$2" > /dev/null; kill \$!; wait' sh "\$1" "\$alive" &
exec 9> "\$alive"
rm "\$alive"
wait
SHIM
chmod 755 "$base" "$base/root" "$base/bin" "$base/bin"/*
"$base/bin/pgbouncer-plain" --version >&2
echo "$base/bin"
