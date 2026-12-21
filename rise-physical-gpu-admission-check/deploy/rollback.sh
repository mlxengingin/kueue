#!/usr/bin/env bash
# Instant rollback: detach the physical-GPU admission check from ClusterQueue.
# Usage: KUBECONFIG=/path/to/admin.kubeconfig ./rollback.sh [--delete-controller]
set -euo pipefail
cd "$(dirname "$0")"
kubectl patch clusterqueue rise-training --type=merge --patch-file 04-clusterqueue-detach-patch.yaml
kubectl get clusterqueue rise-training -o jsonpath='{.spec.admissionChecksStrategy}'; echo
if [[ "${1:-}" == "--delete-controller" ]]; then
  kubectl delete -f 02-admissioncheck.yaml --ignore-not-found
  kubectl delete -f 01-controller.yaml --ignore-not-found
fi
