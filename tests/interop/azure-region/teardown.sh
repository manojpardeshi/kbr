#!/usr/bin/env bash
set -euo pipefail
: "${SUBSCRIPTION:?}" "${EVIDENCE_DIR:?supply the run evidence directory}"
receipt="$EVIDENCE_DIR/resource-group.json"
group=$(jq -er --arg subscription "$SUBSCRIPTION" 'select(.subscription==$subscription) | .group' "$receipt")
run=$(jq -er '.run' "$receipt")
[[ $run =~ ^[a-f0-9]{32}$ && $group == kbr-*-"$run" ]] || {
  echo 'Invalid resource-group ownership receipt' >&2; exit 2;
}
for attempt in 1 2 3; do
  if exists=$(az group exists --subscription "$SUBSCRIPTION" --name "$group" -o tsv); then break; fi
  [[ $attempt != 3 ]] || exit 1
  sleep 5
done
if [[ $exists == false ]]; then echo "Resource group $group is absent"; exit 0; fi
[[ $exists == true ]] || exit 1
tags=$(az group show --subscription "$SUBSCRIPTION" --name "$group" --query tags -o json)
jq -e --arg run "$run" '.purpose=="kbr-disposable-benchmark" and .kbrRun==$run' <<< "$tags" >/dev/null || {
  echo "Refusing to delete $group because its tags do not match the run receipt" >&2; exit 1;
}
az group delete --subscription "$SUBSCRIPTION" --name "$group" --yes --only-show-errors
[[ $(az group exists --subscription "$SUBSCRIPTION" --name "$group" -o tsv) == false ]]
printf 'Deleted resource group %s\n' "$group"
