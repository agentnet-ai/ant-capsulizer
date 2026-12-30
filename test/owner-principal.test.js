// Canonical owner identity for issuance (ANR-003 reconciliation; ANR-004).
const test = require("node:test");
const assert = require("node:assert/strict");
const { requireBoundPrincipal, issueBoundNode } = require("../src/ownerPrincipal");

const P1 = "7b0e2f1a-3c4d-4e5f-8a6b-0c1d2e3f4a5b";
const P2 = "9c1f3a2b-4d5e-4f60-9b7c-1d2e3f4a5b6c";
const NODE = "0a0a0a0a-0000-4000-8000-000000000001";
const bound = (p) => async () => [[{ registrar_owner_principal_id: p }], []];
const registrar = (reportPrincipal) => {
  const calls = [];
  const issue = async (payload) => { calls.push(payload); return { nodeId: NODE, ownerId: 999, ownerPrincipalId: reportPrincipal ?? payload.owner_principal_id }; };
  return { calls, issue };
};

test("issuance asserts only the bound principal: no numeric owner id, no slug", async () => {
  const r = registrar();
  const out = await issueBoundNode(bound(P1.toUpperCase()), 1, r.issue, { expectedPrincipalId: undefined });
  assert.deepEqual(out, { nodeId: NODE, ownerPrincipalId: P1 });
  assert.deepEqual(r.calls, [{ owner_principal_id: P1 }]);
});

test("the Registrar's numeric owner id is irrelevant; a different principal is refused", async () => {
  const r = registrar(P2);
  await assert.rejects(issueBoundNode(bound(P1), 1, r.issue, { expectedPrincipalId: undefined }), (e) => e.code === "OWNER_PRINCIPAL_MISMATCH");
  const silent = registrar(null);
  silent.issue = async () => ({ nodeId: NODE });
  await assert.rejects(issueBoundNode(bound(P1), 1, silent.issue, { expectedPrincipalId: undefined }), (e) => e.code === "OWNER_PRINCIPAL_MISMATCH");
});

test("binding is mandatory: unbound, missing owner and pre-014 databases refuse before calling the Registrar", async () => {
  const r = registrar();
  const pre014 = async () => { throw Object.assign(new Error("Unknown column"), { code: "ER_BAD_FIELD_ERROR" }); };
  for (const q of [bound(null), async () => [[], []], bound("42"), pre014]) {
    await assert.rejects(issueBoundNode(q, 1, r.issue, { expectedPrincipalId: undefined }), (e) => e.code === "OWNER_PRINCIPAL_UNBOUND");
  }
  assert.equal(r.calls.length, 0);
});

test("ANT_WORKER_OWNER_PRINCIPAL_ID cross-checks the binding", async () => {
  const r = registrar();
  await assert.rejects(issueBoundNode(bound(P1), 1, r.issue, { expectedPrincipalId: P2 }), (e) => e.code === "OWNER_PRINCIPAL_CONFIG_MISMATCH");
  assert.equal(r.calls.length, 0);
  assert.equal((await issueBoundNode(bound(P1), 1, r.issue, { expectedPrincipalId: P1 })).ownerPrincipalId, P1);
});

test("other database errors propagate (no silent write)", async () => {
  const down = async () => { throw Object.assign(new Error("down"), { code: "ECONNREFUSED" }); };
  await assert.rejects(requireBoundPrincipal(down, 1), /down/);
});
