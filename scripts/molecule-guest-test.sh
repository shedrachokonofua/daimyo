#!/usr/bin/env bash
# Exercise the published guest before running the checkout's ignored guest tests.
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

# The Rust image has no container client. Read the public GitLab manifest once,
# then fetch only by digest. Never consult Docker or Git credentials.
timeout 5m python3 - "$work" <<'PY'
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sys
import tarfile
import tempfile
from urllib.parse import urlencode
from urllib.request import Request, urlopen

root = Path(sys.argv[1])
image = os.environ['CI_REGISTRY_IMAGE'] + '/daimyo-molecule'
registry, repo = image.split('/', 1)
query = urlencode({'service': 'container_registry', 'scope': f'repository:{repo}:pull'})
with urlopen(f"{os.environ['CI_SERVER_URL']}/jwt/auth?{query}", timeout=30) as response:
    token = json.load(response)['token']


def fetch(path):
    request = Request(f'https://{registry}/v2/{repo}/{path}')
    request.add_unredirected_header('Authorization', f'Bearer {token}')
    request.add_header('Accept', 'application/vnd.oci.image.manifest.v1+json, '
                                 'application/vnd.docker.distribution.manifest.v2+json')
    return urlopen(request, timeout=60)


with fetch('manifests/main') as response:
    raw = response.read()
    digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
    if digest != response.headers['Docker-Content-Digest']:
        sys.exit('Molecule manifest digest mismatch')
    print(f'{image}@{digest}', flush=True)

# Only accept regular files from the runner and component COPY steps. Do not
# unpack the base filesystem, archive links, or the publication-time report.
runner = PurePosixPath('usr/local/bin/daimyo-molecule')
revision = PurePosixPath('opt/molecule/molecule-source.rev')
components = PurePosixPath('opt/molecule/components')
for layer in json.loads(raw)['layers']:
    digest = layer['digest']
    if not re.fullmatch('sha256:[a-f0-9]{64}', digest):
        sys.exit('Invalid Molecule layer digest')
    with tempfile.TemporaryFile() as blob:
        with fetch('blobs/' + digest) as response:
            shutil.copyfileobj(response, blob)
        blob.seek(0)
        if 'sha256:' + hashlib.file_digest(blob, 'sha256').hexdigest() != digest:
            sys.exit(f'Molecule layer digest mismatch: {digest}')
        blob.seek(0)
        with tarfile.open(fileobj=blob, mode='r|*') as archive:
            for member in archive:
                path = PurePosixPath(member.name)
                if path.name.startswith('.wh.') and path.parts[0] in ('opt', 'usr'):
                    sys.exit(f'Unexpected image deletion: {path}')
                if path not in (runner, revision) and components not in path.parents:
                    continue
                if member.isdir():
                    continue
                if not member.isfile() or '..' in path.parts:
                    sys.exit(f'Invalid Molecule file: {path}')
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as source, target.open('wb') as out:
                    shutil.copyfileobj(source, out)
(root / runner).chmod(0o700)
PY

components=$work/opt/molecule/components
for file in agents/molecule-agent.{wasm,sha256} {bash,coreutils,everystate,git,jq,js,python3,rg,sqlite3}.wasm; do
    if [[ ! -s $components/$file ]]; then
        echo "Missing Molecule component: $file" >&2
        exit 1
    fi
done

published=$(<"$work/opt/molecule/molecule-source.rev")
if [[ ! $published =~ ^[0-9a-f]{40}$ ]]; then
    echo 'Invalid published Molecule revision' >&2
    exit 1
fi
expected=$(bash scripts/prepare-molecule.sh --print-revision)
echo "Molecule revision: published=$published source=$expected"
if [[ $published != "$expected" ]]; then
    echo 'Published Molecule revision differs from source. Guest tests cannot verify this change.'
    exit 77
fi
if [[ ${MOLECULE_PATCHES_CHANGED:-0} == 1 ]]; then
    echo 'This merge request changes harness/molecule/patches. Published components cannot verify these patches.'
    exit 77
fi

# Use the matching runner for the precompiled caches. Never treat a runner
# or test failure as the source mismatch warning above.
"$work/usr/local/bin/daimyo-molecule" --verify-launch --components "$components" \
    --expect-agent-file "$components/agents/molecule-agent.sha256" \
    --orgs personal,seven30 --runs "$work/runs" --write-report "$work/report.json" || exit 1
cat "$work/report.json"
export MOLECULE_COMPONENTS_DIR="$components"
cargo test --locked -p daimyo-molecule guest_ -- --ignored || exit 1
