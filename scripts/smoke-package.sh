#!/usr/bin/env bash
set -euo pipefail

package_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
temporary_root=$(mktemp -d "${TMPDIR:-/tmp}/refgraph-access-package-smoke.XXXXXX")
consumer_root="$temporary_root/consumer"
trap 'rm -rf -- "$temporary_root"' EXIT

mkdir "$consumer_root"
package_name=$(npm pack --silent --pack-destination "$temporary_root" --prefix "$package_root")
npm install \
  --prefix "$consumer_root" \
  --no-audit \
  --no-fund \
  "$temporary_root/$package_name"

cd "$consumer_root"
node --input-type=module <<'EOF'
import {
  AccessError,
  LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES,
  LocalNamespaceRepository,
  MemoryNamespaceRepository,
  NamespaceAccess,
  namespaceId,
  principalId,
} from '@mako10k/refgraph-access'

if (typeof AccessError !== 'function') throw new Error('AccessError runtime export is missing')
if (LOCAL_NAMESPACE_ABSOLUTE_MAX_STATE_BYTES !== 64 * 1024 * 1024) {
  throw new Error('Local repository absolute state limit export is invalid')
}
if (typeof LocalNamespaceRepository !== 'function') {
  throw new Error('LocalNamespaceRepository runtime export is missing')
}
if (typeof MemoryNamespaceRepository !== 'function') {
  throw new Error('MemoryNamespaceRepository runtime export is missing')
}
if (typeof NamespaceAccess !== 'function') throw new Error('NamespaceAccess runtime export is missing')
if (typeof namespaceId !== 'function') throw new Error('namespaceId runtime export is missing')
if (typeof principalId !== 'function') throw new Error('principalId runtime export is missing')

const access = new NamespaceAccess(new MemoryNamespaceRepository(), {
  createId: () => namespaceId('ns_package_smoke'),
})
const caller = principalId('package-smoke')
const root = await access.provisionUserRoot(caller)
if ((await access.alias(root.id)) !== 'user:/') throw new Error('installed package behavior failed')
EOF

installed_root="$consumer_root/node_modules/@mako10k/refgraph-access"
test -f "$installed_root/dist/index.js"
test -f "$installed_root/dist/index.d.ts"
unexpected=$(find "$installed_root" -type f \
  ! -path "$installed_root/LICENSE-MIT" \
  ! -path "$installed_root/README.md" \
  ! -path "$installed_root/package.json" \
  ! -path "$installed_root/dist/*" -print)
if [[ -n "$unexpected" ]]; then
  printf 'unexpected installed package files:\n%s\n' "$unexpected" >&2
  exit 1
fi

printf 'Package smoke passed for %s\n' "$package_name"
