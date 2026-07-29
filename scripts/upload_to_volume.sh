#!/usr/bin/env bash
#
# Envia um snapshot local imutável para um Volume do Unity Catalog.

set -euo pipefail

readonly DEFAULT_SCHEMA="bcb_case"
readonly DEFAULT_VOLUME="landing"

catalog=""
profile=""
schema="${DEFAULT_SCHEMA}"
volume="${DEFAULT_VOLUME}"
snapshot_directory=""

usage() {
    cat <<'EOF'
Uso:
  scripts/upload_to_volume.sh \
    --catalog CATALOGO \
    --profile PERFIL \
    [--schema SCHEMA] \
    [--volume VOLUME] \
    SNAPSHOT_DIRECTORY

Exemplo:
  scripts/upload_to_volume.sh \
    --catalog meu_workspace \
    --profile bcb-case \
    data/raw/20260729T031750159737Z
EOF
}

fail() {
    echo "Erro: $*" >&2
    exit 1
}

while (($# > 0)); do
    case "$1" in
        --catalog)
            (($# >= 2)) || fail "--catalog requer um valor"
            catalog="$2"
            shift 2
            ;;
        --profile)
            (($# >= 2)) || fail "--profile requer um valor"
            profile="$2"
            shift 2
            ;;
        --schema)
            (($# >= 2)) || fail "--schema requer um valor"
            schema="$2"
            shift 2
            ;;
        --volume)
            (($# >= 2)) || fail "--volume requer um valor"
            volume="$2"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        -*)
            fail "opção desconhecida: $1"
            ;;
        *)
            [[ -z "${snapshot_directory}" ]] ||
                fail "informe somente um diretório de snapshot"
            snapshot_directory="$1"
            shift
            ;;
    esac
done

[[ -n "${catalog}" ]] || fail "informe --catalog"
[[ -n "${profile}" ]] || fail "informe --profile"
[[ -n "${snapshot_directory}" ]] || fail "informe o diretório do snapshot"
[[ -d "${snapshot_directory}" ]] ||
    fail "diretório não encontrado: ${snapshot_directory}"
[[ -f "${snapshot_directory}/selic.json" ]] ||
    fail "arquivo ausente: ${snapshot_directory}/selic.json"
[[ -f "${snapshot_directory}/ipca.json" ]] ||
    fail "arquivo ausente: ${snapshot_directory}/ipca.json"

execution_id="$(basename "$(realpath "${snapshot_directory}")")"
[[ "${execution_id}" =~ ^[0-9]{8}T[0-9]{12}Z$ ]] ||
    fail "execution_id inválido: ${execution_id}"

script_directory="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
project_directory="$(cd "${script_directory}/.." && pwd)"
local_cli="${project_directory}/.tools/bin/databricks"

if command -v databricks >/dev/null 2>&1; then
    databricks_cli="$(command -v databricks)"
elif [[ -x "${local_cli}" ]]; then
    databricks_cli="${local_cli}"
else
    fail "Databricks CLI não encontrada; consulte o README para instalar"
fi

readonly remote_root="dbfs:/Volumes/${catalog}/${schema}/${volume}"
readonly remote_snapshot="${remote_root}/${execution_id}"
readonly cli_args=(--profile "${profile}")

echo "Validando acesso a ${remote_root}..."
"${databricks_cli}" fs ls "${remote_root}" "${cli_args[@]}" >/dev/null

if "${databricks_cli}" fs ls "${remote_snapshot}" \
    "${cli_args[@]}" >/dev/null 2>&1; then
    fail "o snapshot remoto já existe e não será sobrescrito: ${remote_snapshot}"
fi

echo "Enviando ${snapshot_directory} para ${remote_snapshot}..."
"${databricks_cli}" fs cp \
    "${snapshot_directory}" \
    "${remote_snapshot}" \
    --recursive \
    "${cli_args[@]}"

echo "Arquivos publicados:"
"${databricks_cli}" fs ls "${remote_snapshot}" "${cli_args[@]}"
