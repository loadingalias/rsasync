#!/usr/bin/env bash
# Build the checkout and both file wait controls on one ephemeral host.
set -euo pipefail
host=$1
shift
# The ephemeral host receives a source archive without Git history.
base=1d23ee9c3f4f1533d7945ce2bd285bb94e061717
for tree in rsasync bounded before; do
    if [ "$tree" != rsasync ]; then
        [[ " $* " == *" $tree "* || " $* " == *" ${tree}qos "* ]] || continue
        git archive "$base" | ~/dev-machines/ssh-bin/ssh "ubuntu@$host" "mkdir ~/$tree && tar -C ~/$tree -xf -"
    fi
    ~/dev-machines/ssh-bin/ssh "ubuntu@$host" "cd ~/$tree && PATH=\$HOME/.cargo/bin:\$PATH bash -s $tree" <<'EOF'
set -euo pipefail
if [ "$1" = before ]; then
    [ "$(grep -Fxc '        if self.resources.file_operations > 0' src/driver.rs)" = 1 ]
    sed -i 's/^        if self\.resources\.file_operations > 0$/        if false/' src/driver.rs
    [ "$(grep -Fxc '        if false' src/driver.rs)" = 1 ]
fi
RUSTUP_AUTO_INSTALL=0 cargo build --quiet --release --locked -p probe --target-dir ~/target-"$1"
EOF
done
