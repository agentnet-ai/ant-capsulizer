// Live check of the registrar client against a RUNNING ant-registrar (opt-in).
//
//   REGISTRAR_IT_BASE_URL=http://127.0.0.1:4002 \
//   REGISTRAR_IT_API_KEY=<antrk_ key for owner A> \
//   REGISTRAR_IT_OWNER_ID=<owner A id> \
//   REGISTRAR_IT_OTHER_OWNER_ID=<an id of a different owner> \
//   node --test test/registrar-client-live.test.js
//
// Use a development registrar and throwaway keys only. Nothing is printed.
// Skipped unless REGISTRAR_IT_BASE_URL is set.
const test = require("node:test");
const assert = require("node:assert/strict");

const IT = {
  base: process.env.REGISTRAR_IT_BASE_URL,
  key: process.env.REGISTRAR_IT_API_KEY,
  owner: process.env.REGISTRAR_IT_OWNER_ID,
  other: process.env.REGISTRAR_IT_OTHER_OWNER_ID,
};
const skip = IT.base ? (IT.key && IT.owner && IT.other ? false : "set all REGISTRAR_IT_* variables") : "set REGISTRAR_IT_BASE_URL to run";

test("live registrar: authorized issuance, missing/invalid key, cross-owner rejection", { skip }, async (t) => {
  process.env.REGISTRAR_BASE_URL = IT.base;
  const client = require("../src/clients/registrarClient");

  await t.test("authorized issuance for the key's own owner", async () => {
    process.env.REGISTRAR_API_KEY = IT.key;
    const issued = await client.issueNode({ owner_id: Number(IT.owner) });
    assert.match(issued.nodeId, /^[0-9a-f-]{36}$/);
    assert.equal(Number(issued.ownerId), Number(IT.owner));
    const node = await client.getNode(issued.nodeId);
    assert.equal(node.state, "Active");
  });

  await t.test("missing key is refused locally", async () => {
    delete process.env.REGISTRAR_API_KEY;
    await assert.rejects(client.issueNode({ owner_id: Number(IT.owner) }), /REGISTRAR_API_KEY is not set/);
  });

  await t.test("well-formed but unknown key is rejected by the registrar (401)", async () => {
    process.env.REGISTRAR_API_KEY = `antrk_${"0".repeat(24)}_${"A".repeat(43)}`;
    await assert.rejects(client.issueNode({ owner_id: Number(IT.owner) }), (e) => e.status === 401 && e.code === "REGISTRAR_AUTH_REQUIRED");
  });

  await t.test("cross-owner issuance is rejected (403)", async () => {
    process.env.REGISTRAR_API_KEY = IT.key;
    await assert.rejects(client.issueNode({ owner_id: Number(IT.other) }), (e) => e.status === 403 && e.code === "OWNER_SCOPE_MISMATCH");
  });
});
