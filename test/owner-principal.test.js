const test = require("node:test");
const assert = require("node:assert/strict");
const { assertOwnerPrincipalConsistent } = require("../src/ownerPrincipal");

const P1 = "7b0e2f1a-3c4d-4e5f-8a6b-0c1d2e3f4a5b";
const P2 = "9c1f3a2b-4d5e-4f60-9b7c-1d2e3f4a5b6c";
const bound = (p) => async () => [[{ registrar_owner_principal_id: p }], []];

test("matching bound principal passes", async () => {
  assert.deepEqual(await assertOwnerPrincipalConsistent(bound(P1), 1, P1.toUpperCase()), { checked: true });
});

test("a node issued to a different principal than the local owner's binding is refused", async () => {
  await assert.rejects(assertOwnerPrincipalConsistent(bound(P1), 1, P2), (e) => e.code === "OWNER_PRINCIPAL_MISMATCH");
});

test("legacy cases keep previous behavior: unbound, no reported principal, pre-014 database", async () => {
  assert.deepEqual(await assertOwnerPrincipalConsistent(bound(null), 1, P2), { checked: false });
  assert.deepEqual(await assertOwnerPrincipalConsistent(async () => [[], []], 1, P2), { checked: false });
  assert.deepEqual(await assertOwnerPrincipalConsistent(bound(P1), 1, undefined), { checked: false });
  const pre014 = async () => { throw Object.assign(new Error("Unknown column"), { code: "ER_BAD_FIELD_ERROR" }); };
  assert.deepEqual(await assertOwnerPrincipalConsistent(pre014, 1, P2), { checked: false });
});

test("other database errors propagate (no silent write)", async () => {
  const down = async () => { throw Object.assign(new Error("down"), { code: "ECONNREFUSED" }); };
  await assert.rejects(assertOwnerPrincipalConsistent(down, 1, P1), /down/);
});
