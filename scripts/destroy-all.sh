#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

docker compose -f infra/compose/docker-compose.yml down -v --remove-orphans || true

cd infra/terraform
terraform destroy -auto-approve || true
