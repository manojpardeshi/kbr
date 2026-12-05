#!/usr/bin/env bash
# Run on the operator's machine. Azure commands in this script are read-only.
set -euo pipefail
: "${SUBSCRIPTION:?}" "${RG:?}" "${VM:?}" "${PG_SERVER:?}" "${ACCOUNT:?}" "${SYSTEM_CONTAINER:?}" "${USER_CONTAINER:?}" "${IDENTITY:?}" "${SSH_HOST:?}" "${BROKER_COMMIT:?}" "${BENCH_COMMIT:?}"
[[ $SYSTEM_CONTAINER != "$USER_CONTAINER" ]]
output=${1:?supply a new evidence directory}
umask 077
mkdir "$output"
azread() { az "$@" --subscription "$SUBSCRIPTION" --only-show-errors -o json; }
ssh_opts=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new)
if [[ -n ${SSH_PRIVATE_KEY:-} ]]; then
    ssh_opts+=(-i "$SSH_PRIVATE_KEY")
elif [[ -n ${SSH_PUBLIC_KEY:-} ]]; then
    ssh_opts+=(-i "${SSH_PUBLIC_KEY%.pub}")
fi

vm=$(azread vm show -g "$RG" -n "$VM")
pg=$(azread postgres flexible-server show -g "$RG" -n "$PG_SERVER")
identity=$(azread identity show -g "$RG" -n "$IDENTITY")
pg_host=$(jq -er .fullyQualifiedDomainName <<< "$pg")
region=$(jq -er '.location|ascii_downcase|gsub(" "; "")' <<< "$vm")
vm_id=$(jq -er .vmId <<< "$vm")
system_oid=$(jq -er .identity.principalId <<< "$vm")
user_oid=$(jq -er .principalId <<< "$identity")
user_client=$(jq -er .clientId <<< "$identity")
jq -e --arg cid "$user_client" 'any(.identity.userAssignedIdentities[]; .clientId==$cid)' <<< "$vm" >/dev/null
jq -e --arg r "$region" '(.location|ascii_downcase|gsub(" "; ""))==$r and (.version|tostring)=="17"' <<< "$pg" >/dev/null
store=$(azread storage account show -g "$RG" -n "$ACCOUNT")
jq -e --arg r "$region" '(.location|ascii_downcase|gsub(" "; ""))==$r' <<< "$store" >/dev/null
store_id=$(jq -er .id <<< "$store")
# Check each principal's own direct grant and absence of a cross-container or
# inherited grant. A broker that ignores the user client ID then fails in user mode.
for pair in "$system_oid:$SYSTEM_CONTAINER" "$user_oid:$USER_CONTAINER"; do
    principal=${pair%%:*}; container=${pair#*:}
    scope="$store_id/blobServices/default/containers/$container"
    roles=$(azread role assignment list --scope "$scope" --include-inherited)
    jq -e --arg p "$principal" --arg s "$scope" \
       'any(.[]; .principalId==$p and (.scope|ascii_downcase)==($s|ascii_downcase)
            and .roleDefinitionName=="Storage Blob Data Contributor")' <<< "$roles" >/dev/null
    other=$system_oid
    if [[ $principal == "$system_oid" ]]; then other=$user_oid; fi
    jq -e --arg p "$other" 'all(.[]; .principalId!=$p)' <<< "$roles" >/dev/null
done
parameter=$(azread postgres flexible-server parameter show -g "$RG" -s "$PG_SERVER" -n track_commit_timestamp)
jq -e '(.value|ascii_downcase)=="on"' <<< "$parameter" >/dev/null

{
    printf 'utc=%s\n' "$(date -u +%FT%TZ)"
    printf 'broker_commit=%s benchmark_commit=%s\n' "$BROKER_COMMIT" "$BENCH_COMMIT"
    jq -c '{location,zones,vmSize:.hardwareProfile.vmSize}' <<< "$vm"
    jq -c '{location,availabilityZone,version,sku,storage}' <<< "$pg"
    jq -c '{location,kind,sku,accessTier}' <<< "$store"
    jq -c '{name,value,defaultValue,isConfigPendingRestart}' <<< "$parameter"
} > "$output/resources.log"

run_phase() {
    local phase=$1 client=$2 command
    local shared
    shared=$(azread storage account show -g "$RG" -n "$ACCOUNT" --query allowSharedKeyAccess) || return 1
    if [[ $shared != false ]]; then
        echo "Expected allowSharedKeyAccess=false, saw ${shared:-missing}" >&2
        return 1
    fi
    printf 'phase=%s checked_utc=%s allowSharedKeyAccess=false identity=%s\n' \
        "$phase" "$(date -u +%FT%TZ)" "${client:-system-assigned}"
    local container=$SYSTEM_CONTAINER
    if [[ $phase == user ]]; then container=$USER_CONTAINER; fi
    printf -v command 'bash "$HOME/kbr-benchmark/tests/interop/azure-region/guest.sh" %q %q %q %q %q %q %q' \
        "$phase" "$client" "$vm_id" "$region" "$pg_host" "$ACCOUNT" "$container"
    ssh "${ssh_opts[@]}" "$SSH_HOST" "$command"
}

status=0
for phase in system user throughput fork; do
    client=''
    if [[ $phase == user ]]; then client=$user_client; fi
    if run_phase "$phase" "$client" 2>&1 | tee "$output/$phase.log"; then
        echo "$phase PASS" >> "$output/status"
    else
        echo "$phase FAIL" >> "$output/status"
        status=1
    fi
done
cat "$output/status"
exit "$status"
