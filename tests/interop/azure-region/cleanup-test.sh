#!/usr/bin/env bash
# Run without an Azure login. Fail if cleanup sends a delete for another run.
set -euo pipefail
scripts=$(cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
mkdir "$scratch/bin"
export STATE="$scratch/state" EVIDENCE_DIR="$scratch/evidence" SUBSCRIPTION=test-subscription
export PATH="$scratch/bin:$PATH"
cat > "$scratch/bin/az" <<'AZ'
#!/usr/bin/env bash
set -eu
printf '%s %s\n' "$1" "$2" >> "$STATE.calls"
[[ " $* " == *" --subscription $SUBSCRIPTION "* ]]
[[ " $* " == *" --name $EXPECTED_GROUP "* ]]
case "$1 $2" in
  'group exists') if [[ -f $STATE ]]; then echo true; else echo false; fi ;;
  'group show') cat "$STATE" ;;
  'group delete') rm "$STATE" ;;
  *) exit 12 ;;
esac
AZ
chmod +x "$scratch/bin/az"
# A failure before group creation must not even look up a caller's group.
if (unset SSH_PUBLIC_KEY; RG=kbr-existing "$scripts/run-funded.sh"); then exit 1; fi
[[ ! -e $STATE.calls ]]

run=0123456789abcdef0123456789abcdef
export EXPECTED_GROUP="kbr-fixture-$run"
jq -n --arg subscription "$SUBSCRIPTION" --arg group "$EXPECTED_GROUP" --arg run "$run" \
  '{subscription:$subscription,group:$group,run:$run}' > "$EVIDENCE_DIR/resource-group.json"
jq -n '{purpose:"kbr-disposable-benchmark",kbrRun:"other-run"}' > "$STATE"
if "$scripts/teardown.sh"; then exit 1; fi
[[ -f $STATE ]]
if grep -qx 'group delete' "$STATE.calls"; then exit 1; fi
if SUBSCRIPTION=other "$scripts/teardown.sh"; then exit 1; fi
[[ -f $STATE ]]

jq -n --arg run "$run" '{purpose:"kbr-disposable-benchmark",kbrRun:$run}' > "$STATE"
"$scripts/teardown.sh"
[[ ! -f $STATE ]]
"$scripts/teardown.sh"
[[ $(grep -cx 'group delete' "$STATE.calls") == 1 ]]
echo 'Passed early failure, foreign owner, wrong subscription, owned deletion and repeated cleanup'
