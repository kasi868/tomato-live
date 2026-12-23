#!/bin/sh
# Create .env with fresh random secrets.   scripts/init-env.sh [--eval]
# --eval: assessment settings (test hook on, the evaluator's webhook secret)
set -eu
cd "$(dirname "$0")/.."
[ ! -e .env ] || { echo ".env already exists, leaving it alone" >&2; exit 1; }
random() { od -An -tx1 -N32 /dev/urandom | tr -d ' \n'; }
webhook=$(random); eval_enabled=false
if [ "${1:-}" = "--eval" ]; then webhook=whsec_aiopen_r2_test; eval_enabled=true; fi
umask 077
sed -e "s|^JWT_SECRET=.*|JWT_SECRET=$(random)|" \
    -e "s|^PAYMENT_WEBHOOK_SECRET=.*|PAYMENT_WEBHOOK_SECRET=$webhook|" \
    -e "s|^POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=$(random)|" \
    -e "s|^RABBITMQ_PASSWORD=.*|RABBITMQ_PASSWORD=$(random)|" \
    -e "s|^REDIS_PASSWORD=.*|REDIS_PASSWORD=$(random)|" \
    -e "s|^EVAL_ENABLED=.*|EVAL_ENABLED=$eval_enabled|" .env.example > .env
echo "wrote .env"
