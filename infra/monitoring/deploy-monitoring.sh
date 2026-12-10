#!/usr/bin/env bash

set -euo pipefail

export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"

ENVIRONMENT="${ENVIRONMENT:-}"
DRY_RUN="${DRY_RUN:-false}"
NAMESPACE="monitoring"
CHART_REPO_NAME="prometheus-community"
CHART_REPO_URL="https://prometheus-community.github.io/helm-charts"

# Alloy scrapes these service names inherited from kube-prometheus-stack.
KSM_RELEASE="ksm"
KSM_CHART_VERSION="7.2.0"
KSM_FULLNAME="kube-prometheus-kube-state-metrics"
NODE_EXPORTER_RELEASE="node-exporter"
NODE_EXPORTER_CHART_VERSION="4.52.0"
NODE_EXPORTER_FULLNAME="kube-prometheus-prometheus-node-exporter"

if [ "${ENVIRONMENT}" != "production" ]; then
  echo "Refusing to run: set ENVIRONMENT=production (got '${ENVIRONMENT}')." >&2
  echo "Only production's Alloy scrapes kube-state-metrics and node-exporter." >&2
  exit 1
fi

install_release() {
  local release="$1" chart="$2" version="$3" fullname="$4"
  shift 4
  if [ "${DRY_RUN}" = "true" ]; then
    helm template "${release}" "${CHART_REPO_NAME}/${chart}" \
      --namespace "${NAMESPACE}" \
      --version "${version}" \
      --set fullnameOverride="${fullname}" "$@"
  else
    helm upgrade --install "${release}" "${CHART_REPO_NAME}/${chart}" \
      --namespace "${NAMESPACE}" \
      --create-namespace \
      --version "${version}" \
      --set fullnameOverride="${fullname}" "$@" \
      --atomic \
      --wait \
      --timeout 5m
  fi
}

echo "=== Deploying exporters for Alloy (env=${ENVIRONMENT}, dry_run=${DRY_RUN}) ===" >&2

echo "[1/3] Adding Prometheus community Helm repo..." >&2
helm repo add "${CHART_REPO_NAME}" "${CHART_REPO_URL}" >/dev/null 2>&1 || true
helm repo update "${CHART_REPO_NAME}" >&2

echo "[2/3] ${KSM_RELEASE}: kube-state-metrics ${KSM_CHART_VERSION} as ${KSM_FULLNAME}..." >&2
install_release "${KSM_RELEASE}" kube-state-metrics "${KSM_CHART_VERSION}" "${KSM_FULLNAME}" --set prometheusScrape=false

echo "[3/3] ${NODE_EXPORTER_RELEASE}: prometheus-node-exporter ${NODE_EXPORTER_CHART_VERSION} as ${NODE_EXPORTER_FULLNAME}..." >&2
install_release "${NODE_EXPORTER_RELEASE}" prometheus-node-exporter "${NODE_EXPORTER_CHART_VERSION}" "${NODE_EXPORTER_FULLNAME}"

if [ "${DRY_RUN}" != "true" ]; then
  echo "" >&2
  echo "=== Exporters deployed ===" >&2
  kubectl -n "${NAMESPACE}" get svc "${KSM_FULLNAME}" "${NODE_EXPORTER_FULLNAME}"
fi
