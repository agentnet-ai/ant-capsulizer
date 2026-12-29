// src/ownerPrincipal.js
// Canonical owner identity check (ANR-003 reconciliation).
//
// The Registrar-issued owner principal id is the canonical owner identity
// (ant-registrar docs/OWNER_IDENTITY_DECISION.md). The capsulizer still writes
// resolver rows under a numeric owner_id. When that local owner is bound to a
// Registrar principal (ant-resolver-public migration 014,
// scripts/owner-principal.js) and the Registrar issued the node to a
// different principal, writing the row would put the node in the wrong
// owner's namespace. Refuse instead (fail closed).
//
// An unbound owner, a database that predates migration 014, or a registrar
// that does not report a principal keeps the previous behavior.

const PRINCIPAL_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const norm = (v) => {
  if (v == null) return null;
  const s = String(v).trim().toLowerCase();
  return PRINCIPAL_RE.test(s) ? s : null;
};

/**
 * @param {(sql: string, params: any[]) => Promise<any>} queryFn mysql2 pool.query-compatible
 * @returns {Promise<{ checked: boolean }>} throws OWNER_PRINCIPAL_MISMATCH on conflict
 */
async function assertOwnerPrincipalConsistent(queryFn, ownerId, reportedPrincipalId) {
  const reported = norm(reportedPrincipalId);
  if (!reported) return { checked: false };
  let rows;
  try {
    rows = await queryFn("SELECT registrar_owner_principal_id FROM owners WHERE owner_id = ? LIMIT 1", [ownerId]);
  } catch (err) {
    if (err && (err.code === "ER_BAD_FIELD_ERROR" || err.code === "ER_NO_SUCH_TABLE")) return { checked: false };
    throw err;
  }
  const list = Array.isArray(rows) && Array.isArray(rows[0]) ? rows[0] : rows;
  const bound = list && list.length ? norm(list[0].registrar_owner_principal_id) : null;
  if (!bound) return { checked: false };
  if (bound !== reported) {
    const err = new Error(
      `owner_id ${ownerId} is bound to a different Registrar owner principal than the one the node was issued to; refusing to write the node row`,
    );
    err.code = "OWNER_PRINCIPAL_MISMATCH";
    throw err;
  }
  return { checked: true };
}

module.exports = { assertOwnerPrincipalConsistent };
