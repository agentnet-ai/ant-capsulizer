// Registrar client: node issuance sends the configured owner-bound key as a
// Bearer credential; it never leaks the key and fails fast when it is absent.
const test = require("node:test");
const assert = require("node:assert/strict");
const http = require("node:http");

const P = "7b0e2f1a-3c4d-4e5f-8a6b-0c1d2e3f4a5b"; // canonical owner principal (ANR-004)
const VALID_KEY = `antrk_${"a1".repeat(12)}_${"S".repeat(43)}`;
const seen = [];
let reply = { status: 201, body: { nodeId: "7a710000-0000-4000-8000-0000000000aa", ownerId: 7, state: "Active" } };

const server = http.createServer((req, res) => {
  let raw = "";
  req.on("data", (c) => { raw += c; });
  req.on("end", () => {
    seen.push({ method: req.method, url: req.url, authorization: req.headers.authorization, body: raw ? JSON.parse(raw) : null });
    res.statusCode = reply.status;
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify(reply.body));
  });
});

let client;
test.before(async () => {
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  process.env.REGISTRAR_BASE_URL = `http://127.0.0.1:${server.address().port}`;
  client = require("../src/clients/registrarClient");
});
test.after(() => new Promise((r) => server.close(r)));
test.beforeEach(() => {
  seen.length = 0;
  process.env.REGISTRAR_API_KEY = VALID_KEY;
  reply = { status: 201, body: { nodeId: "7a710000-0000-4000-8000-0000000000aa", ownerId: 7, state: "Active" } };
});

test("authorized issuance sends the configured key as a Bearer credential", async () => {
  const result = await client.issueNode({ owner_principal_id: P });
  assert.equal(result.nodeId, "7a710000-0000-4000-8000-0000000000aa");
  assert.equal(seen.length, 1);
  assert.equal(seen[0].method, "POST");
  assert.equal(seen[0].url, "/nodes");
  assert.equal(seen[0].authorization, `Bearer ${VALID_KEY}`);
  assert.deepEqual(seen[0].body, { owner_principal_id: P });
});

test("issuance without a payload still authenticates (owner comes from the key)", async () => {
  await client.issueNode();
  assert.equal(seen[0].authorization, `Bearer ${VALID_KEY}`);
});

test("missing key fails before any request and names the setting, not a secret", async () => {
  for (const value of [undefined, "", "   "]) {
    if (value === undefined) delete process.env.REGISTRAR_API_KEY;
    else process.env.REGISTRAR_API_KEY = value;
    await assert.rejects(client.issueNode({ owner_principal_id: P }), /REGISTRAR_API_KEY is not set/);
  }
  assert.equal(seen.length, 0);
});

test("malformed or wrong-type keys fail before any request and are not echoed", async () => {
  for (const bad of ["not-a-key", VALID_KEY.replace("antrk_", "antpk_"), `${VALID_KEY}x`, `Bearer ${VALID_KEY}`]) {
    process.env.REGISTRAR_API_KEY = bad;
    await assert.rejects(client.issueNode(), (err) => {
      assert.match(err.message, /REGISTRAR_API_KEY is malformed/);
      assert.ok(!err.message.includes(bad), "key value is not echoed");
      return true;
    });
  }
  assert.equal(seen.length, 0);
});

test("a key the registrar rejects surfaces 401 with its code and no key material", async () => {
  reply = { status: 401, body: { error: "A valid owner-bound registrar key is required", code: "REGISTRAR_AUTH_REQUIRED" } };
  await assert.rejects(client.issueNode({ owner_principal_id: P }), (err) => {
    assert.equal(err.status, 401);
    assert.equal(err.code, "REGISTRAR_AUTH_REQUIRED");
    assert.ok(!err.message.includes(VALID_KEY));
    return true;
  });
});

test("cross-owner issuance (payload owner differs from the key) surfaces 403 OWNER_SCOPE_MISMATCH", async () => {
  reply = { status: 403, body: { error: "request owner does not match the authenticated registrar key", code: "OWNER_SCOPE_MISMATCH" } };
  await assert.rejects(client.issueNode({ owner_principal_id: P }), (err) => {
    assert.equal(err.status, 403);
    assert.equal(err.code, "OWNER_SCOPE_MISMATCH");
    return true;
  });
});

test("node reads are public and never carry the key", async () => {
  reply = { status: 200, body: { nodeId: "x" } };
  await client.getNode("x");
  assert.equal(seen[0].authorization, undefined);
});
