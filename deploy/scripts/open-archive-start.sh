#!/usr/bin/env bash
# Fetch OpenArchive secrets from OCI Vault via Instance Principal into process
# memory (never written to disk), ensure the ADB mTLS wallet exists, apply any
# pending Oracle migrations, and exec `open_archive serve`.
set -euo pipefail

APP_DIR="${OA_APP_DIR:-/opt/open-archive}"
WALLET_DIR="${OA_ORACLE_WALLET_LOCATION:-${APP_DIR}/wallet}"
OCI_BIN="${OCI_CLI_BIN:-}"

if [[ -z "${OCI_BIN}" ]]; then
  for candidate in /home/openarchive/bin/oci /home/opc/bin/oci /home/phoenix/bin/oci /usr/local/bin/oci /usr/bin/oci; do
    if [[ -x "${candidate}" ]]; then
      OCI_BIN="${candidate}"
      break
    fi
  done
fi

if [[ -z "${OCI_BIN}" ]]; then
  echo "ERROR: oci CLI binary not found" >&2
  exit 1
fi

fetch_secret() {
  local secret_id="$1"
  local b64
  b64="$("${OCI_BIN}" secrets secret-bundle get \
    --secret-id "${secret_id}" \
    --auth instance_principal \
    --query 'data."secret-bundle-content".content' \
    --raw-output)"
  printf '%s' "${b64}" | base64 -d | tr -d '\r\n'
}

: "${OA_DB_PASSWORD_SECRET_ID:?missing OA_DB_PASSWORD_SECRET_ID}"
: "${OA_GEMINI_API_KEY_SECRET_ID:?missing OA_GEMINI_API_KEY_SECRET_ID}"
: "${OA_REMOTE_MCP_PASSPHRASE_SECRET_ID:?missing OA_REMOTE_MCP_PASSPHRASE_SECRET_ID}"
: "${OA_REMOTE_MCP_SIGNING_KEY_SECRET_ID:?missing OA_REMOTE_MCP_SIGNING_KEY_SECRET_ID}"
: "${OA_WALLET_PASSWORD_SECRET_ID:?missing OA_WALLET_PASSWORD_SECRET_ID}"
: "${OA_DATABASE_OCID:?missing OA_DATABASE_OCID}"

export OA_ORACLE_PASSWORD="$(fetch_secret "${OA_DB_PASSWORD_SECRET_ID}")"
export OA_GEMINI_API_KEY="$(fetch_secret "${OA_GEMINI_API_KEY_SECRET_ID}")"
export OA_REMOTE_MCP_OWNER_PASSPHRASE="$(fetch_secret "${OA_REMOTE_MCP_PASSPHRASE_SECRET_ID}")"
export OA_REMOTE_MCP_SIGNING_KEY="$(fetch_secret "${OA_REMOTE_MCP_SIGNING_KEY_SECRET_ID}")"
export OA_ORACLE_WALLET_PASSWORD="$(fetch_secret "${OA_WALLET_PASSWORD_SECRET_ID}")"
export OA_ORACLE_WALLET_LOCATION="${WALLET_DIR}"

if [[ ! -f "${WALLET_DIR}/ewallet.pem" || ! -f "${WALLET_DIR}/tnsnames.ora" ]]; then
  echo "Downloading Autonomous Database wallet to ${WALLET_DIR}..."
  mkdir -p "${WALLET_DIR}"
  chmod 700 "${WALLET_DIR}"
  TMP_ZIP="$(mktemp /tmp/oa-wallet.XXXXXX.zip)"
  trap 'rm -f "${TMP_ZIP}"' EXIT
  "${OCI_BIN}" db autonomous-database generate-wallet \
    --autonomous-database-id "${OA_DATABASE_OCID}" \
    --file "${TMP_ZIP}" \
    --password "${OA_ORACLE_WALLET_PASSWORD}" \
    --auth instance_principal >/dev/null
  unzip -oq "${TMP_ZIP}" -d "${WALLET_DIR}"
  rm -f "${TMP_ZIP}"
  trap - EXIT
  chmod 600 "${WALLET_DIR}"/*
fi

cd "${APP_DIR}"
OA_ORACLE_CALL_TIMEOUT_MS=600000 "${APP_DIR}/open_archive" migrate
exec "${APP_DIR}/open_archive" serve
