# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### ANR-004 — issuance by canonical owner principal

- Node issuance (`upsertNode` and `ensureNode`) requires the local owner to
  be bound to a Registrar principal (`OWNER_PRINCIPAL_UNBOUND`). It asserts
  that principal to the Registrar (`owner_principal_id`; another owner's key
  is refused with `OWNER_SCOPE_MISMATCH`), verifies the issued principal
  (`OWNER_PRINCIPAL_MISMATCH`), and records it on the node row. No numeric
  owner id is sent to the Registrar.
- Optional `ANT_WORKER_OWNER_PRINCIPAL_ID`: must equal the binding
  (`OWNER_PRINCIPAL_CONFIG_MISMATCH`).
- `ensureNode` previously skipped the principal check; fixed.

### ANR-003 reconciliation — canonical owner identity

- Before writing a resolver node row for a newly issued node, the capsulizer
  checks the Registrar-reported `ownerPrincipalId` against the local owner's
  binding (`owners.registrar_owner_principal_id`, ant-resolver-public
  migration 014). On conflict it refuses with `OWNER_PRINCIPAL_MISMATCH` and
  writes nothing. Unbound owners and older databases behave as before.
  Contract: ant-registrar `docs/OWNER_IDENTITY_DECISION.md`.

## [0.1.0] - YYYY-MM-DD

- Initial placeholder release.
