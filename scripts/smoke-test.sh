#!/usr/bin/env bash
# End-to-end smoke test against the running Docker Compose stack.
# Requires: curl, jq. Usage: ./scripts/smoke-test.sh   (GATEWAY_URL, EUREKA_URL, MAILPIT_URL to override)
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
EUREKA_URL="${EUREKA_URL:-http://localhost:8761}"
MAILPIT_URL="${MAILPIT_URL:-http://localhost:8025}"

PAYING_CUSTOMER="11111111-1111-1111-1111-111111111111"
POOR_CUSTOMER="33333333-3333-3333-3333-333333333333"
KEYBOARD="22222222-2222-2222-2222-222222222222"
RUN_ID="$(date +%s)-$RANDOM"
EMAIL="smoke-${RUN_ID}@orderflow.test"

pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1"; printf '\nSMOKE TEST FAILED\n'; exit 1; }
step() { printf '\n== %s\n' "$1"; }

# wait_until <timeout-seconds> <description> <command...>: retries the command every 2s.
wait_until() {
  local timeout=$1 description=$2; shift 2
  local deadline=$((SECONDS + timeout))
  until "$@" > /dev/null 2>&1; do
    if (( SECONDS >= deadline )); then fail "$description (timed out after ${timeout}s)"; fi
    sleep 2
  done
  pass "$description"
}

gateway_up() { [[ "$(curl -fsS "$GATEWAY_URL/actuator/health" | jq -r .status)" == "UP" ]]; }
services_registered() {
  local apps
  apps=$(curl -fsS -H 'Accept: application/json' "$EUREKA_URL/eureka/apps" | jq -r '.applications.application[].name')
  for app in ORDER-SERVICE INVENTORY-SERVICE PAYMENT-SERVICE NOTIFICATION-SERVICE; do
    grep -qx "$app" <<< "$apps" || return 1
  done
}
# Eureka registration is not enough: the gateway's load balancer must also know each service.
routable_through_gateway() {
  curl -fsS "$GATEWAY_URL/api/orders?size=1" \
    && curl -fsS "$GATEWAY_URL/api/inventory/products/$KEYBOARD" \
    && curl -fsS "$GATEWAY_URL/api/payments/wallets/$PAYING_CUSTOMER" \
    && curl -fsS "$GATEWAY_URL/api/notifications?size=1"
}
reserved_quantity() { curl -fsS "$GATEWAY_URL/api/inventory/products/$KEYBOARD" | jq -r .reservedQuantity; }

# place_order <customerId>: prints the new order id. Retries while the gateway's registry cache warms up.
place_order() {
  local body
  body=$(jq -nc --arg c "$1" --arg e "$EMAIL" --arg p "$KEYBOARD" \
    '{customerId:$c, customerEmail:$e, currency:"EUR", lines:[{productId:$p, quantity:1, unitPrice:89.99}]}')
  for _ in $(seq 1 15); do
    if response=$(curl -fsS -X POST "$GATEWAY_URL/api/orders" -H 'Content-Type: application/json' -d "$body"); then
      jq -r .id <<< "$response"
      return 0
    fi
    sleep 2
  done
  return 1
}

order_is() { # order_is <id> <status> [cancelReason]
  local order
  order=$(curl -fsS "$GATEWAY_URL/api/orders/$1")
  [[ "$(jq -r .status <<< "$order")" == "$2" ]] && [[ -z "${3:-}" || "$(jq -r .cancelReason <<< "$order")" == "$3" ]]
}

emails_received() { # emails_received <count>
  [[ "$(curl -fsS "$MAILPIT_URL/api/v1/search?query=to:$EMAIL" | jq -r .messages_count)" == "$1" ]]
}

step "Waiting for the stack"
wait_until 180 "gateway health is UP" gateway_up
wait_until 180 "all 4 services are registered in Eureka" services_registered
wait_until 120 "all 4 services are reachable through the gateway" routable_through_gateway

step "Happy path"
reserved_before=$(reserved_quantity)
happy=$(place_order "$PAYING_CUSTOMER") || fail "could not place the happy-path order"
pass "order $happy accepted"
wait_until 30 "order $happy is CONFIRMED" order_is "$happy" CONFIRMED

step "Payment failure with compensation"
declined=$(place_order "$POOR_CUSTOMER") || fail "could not place the payment-failed order"
pass "order $declined accepted"
wait_until 30 "order $declined is CANCELLED (PAYMENT_FAILED)" order_is "$declined" CANCELLED PAYMENT_FAILED
reserved_after=$(reserved_quantity)
expected=$((reserved_before + 1)) # only the confirmed order still holds stock
[[ "$reserved_after" == "$expected" ]] \
  && pass "stock released by compensation (reserved $reserved_before -> $reserved_after)" \
  || fail "reserved quantity is $reserved_after, expected $expected"

step "Notifications"
wait_until 30 "2 emails delivered to Mailpit for $EMAIL" emails_received 2

printf '\nSMOKE TEST PASSED\n'
