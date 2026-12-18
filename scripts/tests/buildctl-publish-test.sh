#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
export PATH="$fixture:$PATH" TMPDIR="$fixture"
cat > "$fixture/buildctl" <<'STUB'
#!/bin/sh
set -eu
[ "$#" -eq 2 ] && [ "$1" = build ] && [ "$2" = 'test argument' ] || exit 8
echo attempt >> "$TMPDIR/calls"
case "$MODE" in
    ok) exit 0 ;;
    compile) echo 'compile failed' >&2; exit 11 ;;
    recover) if [ "$(wc -l < "$TMPDIR/calls")" -eq 2 ]; then exit 0; fi ;;
esac
echo 'failed to push registry/image:tag: no active session for abc: context deadline exceeded' >&2
exit 13
STUB
chmod +x "$fixture/buildctl"
verify_publish() {
    : > "$fixture/calls"
    status=0
    MODE="$1" sh scripts/buildctl-publish.sh build 'test argument' || status=$?
    [ "$status" -eq "$2" ]
    [ "$(wc -l < "$fixture/calls")" -eq "$3" ]
}
verify_publish ok 0 1
verify_publish compile 11 1
verify_publish recover 0 2
verify_publish persistent 13 2
