#!/usr/bin/env bash
# Prove the paired proto and wire gates reject a deliberately mismatched peer.
set -euo pipefail

client_repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
takler_repo="$(cd "${TAKLER_REPO:-${client_repo}/../takler}" && pwd)"
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT

mkdir -p "$work_dir/client/scripts" "$work_dir/client/takler_protocol" "$work_dir/takler/src/takler/protocol" "$work_dir/takler/tests/protocol/fixtures"
cp "$client_repo/scripts/proto.sh" "$work_dir/client/scripts/proto.sh"
cp "$client_repo/takler_protocol/takler.pb.go" "$client_repo/takler_protocol/takler_grpc.pb.go" "$work_dir/client/takler_protocol/"
cp "$client_repo/takler_protocol/takler.proto" "$work_dir/client/takler_protocol/takler.proto"
printf '\n// deliberate peer drift\n' >> "$work_dir/client/takler_protocol/takler.proto"
if TAKLER_REPO="$takler_repo" bash "$work_dir/client/scripts/proto.sh" check > "$work_dir/go-proto.log" 2>&1; then
    echo "Go proto drift gate accepted a mismatched peer" >&2
    exit 1
fi
if ! grep -q 'takler_protocol/takler.proto differs' "$work_dir/go-proto.log"; then
    cat "$work_dir/go-proto.log" >&2
    echo "Go proto gate failed for a reason other than peer drift" >&2
    exit 1
fi
if TAKLER_CLIENT_REPO="$work_dir/client" bash "$takler_repo/scripts/check_proto.sh" > "$work_dir/proto.log" 2>&1; then
    echo "proto drift gate accepted a mismatched peer" >&2
    exit 1
fi
if ! grep -q 'differs from takler-client' "$work_dir/proto.log"; then
    cat "$work_dir/proto.log" >&2
    echo "proto gate failed for a reason other than peer drift" >&2
    exit 1
fi

# Start with a complete, matching peer. A missing input must not count as drift.
peer="$work_dir/takler"
cp "$takler_repo/src/takler/protocol/"*.json "$peer/src/takler/protocol/"
cp "$takler_repo/tests/protocol/fixtures/"*.json "$peer/tests/protocol/fixtures/"
wire_check() {
    LC_ALL=C TAKLER_REPO="$peer" make -s -C "$client_repo" wire-check
}
wire_check
for file in "$peer/src/takler/protocol/"*.json "$peer/tests/protocol/fixtures/"*.json; do
    mv "$file" "$work_dir/original"
    printf '!\n' > "$file"
    if wire_check > "$work_dir/wire.log" 2>&1; then
        echo "wire drift gate accepted a mismatch in $file" >&2
        exit 1
    fi
    if ! grep -Fq -- "$file differ" "$work_dir/wire.log"; then
        cat "$work_dir/wire.log" >&2
        echo "wire gate failed for a reason other than drift in $file" >&2
        exit 1
    fi
    mv "$work_dir/original" "$file"
    echo "Rejected peer drift in $(basename "$file")"
done
wire_check
echo "Python proto, Go proto and wire drift negative checks: OK"
