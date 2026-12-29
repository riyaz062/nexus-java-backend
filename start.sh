#!/bin/sh
set -eu
cd "$(dirname "$0")"
docker info --format 'Docker {{.ServerVersion}}'
sh gradlew bootJar --max-workers=3
npm --prefix ui ci --no-audit
npm --prefix ui run build
docker compose up -d --wait --wait-timeout 180 postgres redis kafka prometheus grafana collector
docker compose up -d --force-recreate --no-deps gateway order inventory payment notification replay ui
node tests/ready.mjs
