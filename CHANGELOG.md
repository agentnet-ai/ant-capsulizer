# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### ANR-003 reconciliation — canonical owner identity

- Before writing a resolver node row for a newly issued node, the capsulizer
  checks the Registrar-reported `ownerPrincipalId` against the local owner's
  binding (`owners.registrar_owner_principal_id`, ant-resolver-public
  migration 014). On conflict it refuses with `OWNER_PRINCIPAL_MISMATCH` and
  writes nothing. Unbound owners and older databases behave as before.
  Contract: ant-registrar `docs/OWNER_IDENTITY_DECISION.md`.

## [0.1.0] - YYYY-MM-DD

- Initial placeholder release.
