// src/ownerPrincipal.js
// Canonical owner identity for node issuance (ANR-003 reconciliation; ANR-004).
//
// The Registrar-issued owner principal id is the canonical owner identity
// (ant-registrar docs/OWNER_IDENTITY_DECISION.md). The capsulizer's owner_id
// is the RESOLVER's local owners.owner_id (the database it writes node rows
// into). It is never sent to, or compared with, the Registrar.
//
// Issuance (ANR-004), all fail closed:
//   1. the local owner must be bound to a Registrar principal
//      (ant-resolver-public scripts/owner-principal.js --bind)
//                                                   else OWNER_PRINCIPAL_UNBOUND
//   2. if ANT_WORKER_OWNER_PRINCIPAL_ID is configured, the binding must
//      equal it                                     else OWNER_PRINCIPAL_CONFIG_MISMATCH
//   3. POST /nodes asserts that principal (owner_principal_id); the
//      Registrar refuses a key of another owner     (403 OWNER_SCOPE_MISMATCH)
//   4. the issued node must report that principal  else OWNER_PRINCIPAL_MISMATCH
// Only then is the node row written, carrying the principal.

const PRINCIPAL_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const norm = (v) => {
  if (v == null) return null;
  const s = String(v).trim().toLowerCase();
  return PRINCIPAL_RE.test(s) ? s : null;
};

const fail = (code, message) => Object.assign(new Error(message), { code });

/**
 * The principal a local owner is bound to; throws OWNER_PRINCIPAL_UNBOUND.
 * @param {(sql: string, params: any[]) => Promise<any>} queryFn mysql2 pool.query-compatible
 */
async function requireBoundPrincipal(queryFn, ownerId) {
  let rows;
  try {
    rows = await queryFn("SELECT registrar_owner_principal_id FROM owners WHERE owner_id = ? LIMIT 1", [ownerId]);
  } catch (err) {
    if (err && (err.code === "ER_BAD_FIELD_ERROR" || err.code === "ER_NO_SUCH_TABLE")) {
      throw fail("OWNER_PRINCIPAL_UNBOUND", "the resolver database has no owner principal bindings (apply ant-resolver-public migration 014)");
    }
    throw err;
  }
  const list = Array.isArray(rows) && Array.isArray(rows[0]) ? rows[0] : rows;
  const bound = list && list.length ? norm(list[0].registrar_owner_principal_id) : null;
  if (!bound) {
    throw fail(
      "OWNER_PRINCIPAL_UNBOUND",
      `owner_id ${ownerId} is not bound to a Registrar owner principal; bind it with ant-resolver-public scripts/owner-principal.js --bind`,
    );
  }
  return bound;
}

/**
 * Issue a node at the Registrar for a bound local owner and verify the result.
 * @param {(payload: object) => Promise<object>} issueNode registrarClient.issueNode
 * @returns {Promise<{ nodeId: string, ownerPrincipalId: string }>}
 */
async function issueBoundNode(queryFn, ownerId, issueNode, { expectedPrincipalId = process.env.ANT_WORKER_OWNER_PRINCIPAL_ID } = {}) {
  const bound = await requireBoundPrincipal(queryFn, ownerId);
  if (expectedPrincipalId != null && String(expectedPrincipalId).trim() !== "" && norm(expectedPrincipalId) !== bound) {
    throw fail(
      "OWNER_PRINCIPAL_CONFIG_MISMATCH",
      `owner_id ${ownerId} is bound to a different principal than ANT_WORKER_OWNER_PRINCIPAL_ID`,
    );
  }
  const result = await issueNode({ owner_principal_id: bound });
  if (!result || !result.nodeId) {
    throw fail("REGISTRAR_ISSUANCE_FAILED", `Registrar issueNode() did not return a nodeId. Response: ${JSON.stringify(result)}`);
  }
  if (norm(result.ownerPrincipalId) !== bound) {
    throw fail(
      "OWNER_PRINCIPAL_MISMATCH",
      `the Registrar issued the node to a different owner principal than owner_id ${ownerId} is bound to; refusing to write the node row`,
    );
  }
  return { nodeId: result.nodeId, ownerPrincipalId: bound };
}

module.exports = { requireBoundPrincipal, issueBoundNode, PRINCIPAL_RE };
