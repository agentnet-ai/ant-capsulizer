// src/clients/registrarClient.js
//
// Node issuance (POST /nodes) requires an owner-bound registrar key
// (ant-registrar ANR-002). The key is read from REGISTRAR_API_KEY in the
// environment (.env, which is git-ignored) and sent as
// `Authorization: Bearer antrk_<key_id>_<secret>`. The key decides which owner
// a node is issued for. The payload asserts that owner's canonical principal
// (owner_principal_id, ANR-004); a mismatch is rejected with 403
// OWNER_SCOPE_MISMATCH. No numeric owner id is sent.
//
// The key is never logged or included in error messages. Read endpoints are
// public and are called without it.
const REGISTRAR_BASE_URL = process.env.REGISTRAR_BASE_URL || "http://localhost:4002";
const TIMEOUT_MS = 8000;

// Shape only (antrk_ + 24 hex key id + 43-char secret); the registrar verifies it.
const REGISTRAR_KEY_RE = /^antrk_[0-9a-f]{24}_[A-Za-z0-9_-]{43}$/;

function registrarAuthHeader() {
  const key = String(process.env.REGISTRAR_API_KEY || "").trim();
  if (!key) {
    throw new Error(
      "REGISTRAR_API_KEY is not set: node issuance requires an owner-bound registrar key " +
        "(issue one with `npm run key:issue -- --owner-slug <owner>` in ant-registrar)"
    );
  }
  if (!REGISTRAR_KEY_RE.test(key)) {
    throw new Error("REGISTRAR_API_KEY is malformed: expected an antrk_ registrar key");
  }
  return { Authorization: `Bearer ${key}` };
}

async function registrarFetch(urlPath, options = {}) {
  const url = `${REGISTRAR_BASE_URL}${urlPath}`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), TIMEOUT_MS);

  try {
    const res = await fetch(url, { ...options, signal: controller.signal });
    const body = await res.text();
    if (!res.ok) {
      const err = new Error(
        `Registrar ${options.method || "GET"} ${url} returned HTTP ${res.status}: ${body.slice(0, 500)}`
      );
      err.status = res.status;
      try {
        err.code = JSON.parse(body).code;
      } catch {
        /* non-JSON error body */
      }
      throw err;
    }
    return JSON.parse(body);
  } catch (err) {
    if (err.name === "AbortError") {
      throw new Error(`Registrar request timed out after ${TIMEOUT_MS}ms: ${url}`);
    }
    const msg = String(err?.cause?.code || err?.message || "");
    if (msg.includes("ECONNREFUSED") || msg.includes("fetch failed")) {
      throw new Error(
        `Start ant-registrar at ${REGISTRAR_BASE_URL}`
      );
    }
    throw err;
  } finally {
    clearTimeout(timer);
  }
}

async function issueNode(payload = {}) {
  return registrarFetch("/nodes", {
    method: "POST",
    headers: { "Content-Type": "application/json", ...registrarAuthHeader() },
    body: JSON.stringify(payload),
  });
}

async function getNode(nodeId) {
  return registrarFetch(`/nodes/${encodeURIComponent(nodeId)}`);
}

module.exports = { issueNode, getNode };
