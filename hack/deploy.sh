#!/bin/bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


# Deploys a given CA image to all masters in a given cluster, updating component version
# and optionally also adding given flags to CA command line arguments.
#
# Doesn't snowflake the cluster that would prevent updates/upgrades/KCP scaling
# from overriding the changes.
#
# Usage:
# --cluster-hash: target cluster hash
# --env: environment of the target cluster
# --image: CA image URL to set in CA manifest's image
# --version: version to set in CA manifest's component-version
# --ca-flags (optional): flags to append to standard CA manifest's command, without '--', separate multiple flags with '|'.
# --ca-solver-flags (optional): flags to append to solver CA manifest's command, without '--', separate multiple flags with '|'.
# --sandbox-name (optional): a custom sandbox name to provide to kap when listing master vms in env=dev
# --run-ca-under-dlv: if CA should be run under Delve Go debugger control (false, true/standard, or solver)
#
# Example:
# ./deploy.sh --cluster-hash 143fe4e085cc4627bc411686191238709cee01c01ab349079d9da5423eb42c4f --env test \
#     --image gcr.io/gke-pbetkier-hosted-master/crp/cluster-autoscaler/test/cluster-autoscaler:tst \
#     --version tst-fa8b3ec53d-dirty --ca-flags "my-feature=true|flag-two=false" --run-ca-under-dlv true
#
# Limitations:
# - Doesn't handle CA flags with quotes – would strip quotes from the input

set -e

# load arguments
while [[ "$#" -gt 0 ]]; do
    case $1 in
        --cluster-hash) CLUSTER_HASH="$2"; shift ;;
        --env) ENV="$2"; shift ;;
        --image) IMAGE="$2"; shift ;;
        --ca-flags) CA_FLAGS="$2"; shift ;;
        --ca-solver-flags) CA_SOLVER_FLAGS="$2"; shift ;;
        --sandbox-name) SANDBOX_NAME="$2"; shift ;;
        --run-ca-under-dlv) RUN_CA_UNDER_DLV="$2"; shift ;;
        *) echo "Unknown parameter: '$1'"; exit 1 ;;
    esac
    shift
done

case "$RUN_CA_UNDER_DLV" in
    ""|false) DLV_TARGET="" ;;
    true|standard) DLV_TARGET="standard" ;;
    solver) DLV_TARGET="solver" ;;
    *) echo "Invalid --run-ca-under-dlv: '$RUN_CA_UNDER_DLV' (expected false, true, standard, or solver)" >&2; exit 1 ;;
esac

# Prepare command to run on each master.
# Both CA pods share hostNetwork, so only DLV_TARGET runs under /dlv on :40001.
# Any existing /dlv block is stripped before re-emitting the command so toggling Delve works in both directions.
REMOTE_CMD=$(cat <<-END
    set -e
    CA_MANIFESTS=\$(sudo find /etc/kubernetes/manifests -maxdepth 1 -type f ! -name ".*" \( -iname "*clusterautoscaler*.yaml" -o -iname "*clusterautoscaler*.manifest" \))
    [ -n "\$CA_MANIFESTS" ] || { echo "No CA manifests found in /etc/kubernetes/manifests" >&2; exit 1; }
    if { [ "$DLV_TARGET" = "solver" ] || [ -n "${CA_SOLVER_FLAGS//|/}" ]; } && ! sudo grep -qE '^ *name: "?cluster-autoscaler-solver"?\$' \$CA_MANIFESTS; then
        echo "Solver options were provided, but no cluster-autoscaler-solver manifest was found" >&2; exit 1
    fi
    for manifest in \$CA_MANIFESTS; do
        role="standard"; flags="$CA_FLAGS"
        if sudo grep -qE '^ *name: "?cluster-autoscaler-solver"?\$' "\$manifest"; then role="solver"; flags="$CA_SOLVER_FLAGS"; fi
        dlv=0
        if [ "$DLV_TARGET" = "\$role" ]; then dlv=1; fi
        stage=~/\$(basename "\$manifest")
        sudo cp "\$manifest" "\$stage"
        IMAGE="$IMAGE" FLAGS="\$flags" DLV="\$dlv" awk '
            function emit_cmd() {
                if (ENVIRON["DLV"] != "1") { print indent "- /cluster-autoscaler"; return }
                print indent "- /dlv"
                print indent "- exec"
                print indent "- /cluster-autoscaler"
                print indent "- --listen=127.0.0.1:40001"
                print indent "- --headless=true"
                print indent "- --api-version=2"
                print indent "- --accept-multiclient"
                print indent "- --only-same-user=false"
                print indent "- --"
            }
            /image: .*\/cluster-autoscaler/ { match(\$0, /image: .*\/cluster-autoscaler.*/); \$0 = substr(\$0, 1, RSTART - 1) "image: " ENVIRON["IMAGE"] }
            /^ *- \/dlv\$/ { in_dlv = 1; next }
            in_dlv && /^ *- --\$/ { in_dlv = 0; indent = substr(\$0, 1, index(\$0, "-") - 1); emit_cmd(); next }
            in_dlv { next }
            /^ *- \/cluster-autoscaler\$/ { indent = substr(\$0, 1, index(\$0, "-") - 1); emit_cmd(); next }
            !added && /^ *env:\$/ && ENVIRON["FLAGS"] != "" {
                n = split(ENVIRON["FLAGS"], f, "|")
                for (i = 1; i <= n; i++) if (f[i] != "") print indent "- --" f[i]
                added = 1
            }
            { print }
            END { if (indent == "") exit 1 }
        ' "\$stage" > "\$stage.tmp"
        mv "\$stage.tmp" "\$stage"
        sudo cp "\$stage" "\$manifest"
    done
    for addon in /etc/kubernetes/addons/gce-extras/clusterautoscaler.yaml /etc/kubernetes/addons/gce-extras/in-place/clusterautoscaler.yaml; do
        if sudo test -f "\$addon"; then
            addon_stage=~/clusterautoscaler-addon-\$(basename "\$(dirname "\$addon")").yaml
            sudo cp "\$addon" "\$addon_stage"
            sed -i "s|addonmanager.kubernetes.io/mode: Reconcile|addonmanager.kubernetes.io/mode: EnsureExists|g" "\$addon_stage"
            sudo cp "\$addon_stage" "\$addon"
        fi
    done
END
)
echo "Command to execute on masters:"
echo "$REMOTE_CMD"

# get cluster masters
MASTERS="$(kap cluster info get --hash "$CLUSTER_HASH" --env "$ENV" --sandbox_name "$SANDBOX_NAME" | grep "Master:" | awk '{print $3}')"
echo "Detected masters to update:"
echo "$MASTERS"

# execute deploy command on each master
for m in $MASTERS; do
    echo "Deploying to master $m"
    COMMAND=(
      kap
      cluster
      master
      ssh
      --hash "$CLUSTER_HASH"
      --env "$ENV"
      --master_name=$m
      --command="$REMOTE_CMD"
    )
    if [[ "$ENV" == "dev" ]]; then
      COMMAND+=( --sandbox_name "$SANDBOX_NAME" )
    fi

    "${COMMAND[@]}"

    if [[ $? != 0 ]]; then
        echo "Failed to deploy to master $m"
        exit 1
    fi
done

echo "Deploy successful."

