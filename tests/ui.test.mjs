import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const html = readFileSync(new URL("../web/index.html", import.meta.url), "utf8");
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];

function element() {
  return {
    value: "", textContent: "", disabled: false,
    addEventListener(name, listener) { this["on" + name] = listener; },
    replaceChildren() {}, append() {}
  };
}

async function start(fetch) {
  const nodes = new Map();
  const document = {
    getElementById(id) {
      if (!nodes.has(id)) nodes.set(id, element());
      return nodes.get(id);
    },
    createElement: element
  };
  vm.runInNewContext(script, { document, fetch });
  // Deixe a atualização inicial de /api/jobs terminar.
  await new Promise(resolve => setImmediate(resolve));
  return document.getElementById;
}

const response = (data, status = 200) => ({
  ok: status >= 200 && status < 300, status, json: async () => data
});

const reservation = { id: "job1", title: "Tarefa", attempts: 1, max_attempts: 3,
  status: "leased", lease_token: "token", lease_until: 300, worker: "demo-worker" };

test("dois cliques rápidos reservam apenas uma tarefa", async () => {
  let claims = 0;
  let resolveClaim;
  const pending = new Promise(resolve => { resolveClaim = resolve; });
  const el = await start(async path => {
    if (path === "/api/claim") { claims++; return pending; }
    return response([reservation]);
  });
  const first = el("claim").onclick();
  const second = el("claim").onclick();
  resolveClaim(response({job: reservation}));
  await Promise.all([first, second]);
  assert.equal(claims, 1);
  assert.equal(el("claim").disabled, true);
});

test("a atualização libera a interface de uma reserva vencida", async () => {
  let jobs = [reservation];
  const el = await start(async path => path === "/api/claim"
    ? response({job: reservation}) : response(jobs));
  await el("claim").onclick();
  jobs = [{ ...reservation, status: "queued", worker: null, lease_until: null }];
  await el("refresh").onclick();
  assert.equal(el("claim").disabled, false);
  assert.equal(el("success").disabled, true);
});

test("falha temporária de rede não descarta a reserva local", async () => {
  const el = await start(async path => {
    if (path === "/api/claim") return response({ job: reservation });
    if (path.endsWith("/finish")) throw new Error("network unavailable");
    return response([reservation]);
  });
  await el("claim").onclick();
  await el("success").onclick();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(el("success").disabled, false);
  assert.equal(el("claim").disabled, true);
  assert.equal(el("feedback").textContent, "network unavailable");
});

test("conflito por reserva encerrada libera o worker", async () => {
  const el = await start(async path => {
    if (path === "/api/claim") return response({ job: reservation });
    if (path.endsWith("/finish")) return response({detail: "Lease expired"}, 409);
    return response([reservation]);
  });
  await el("claim").onclick();
  await el("success").onclick();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(el("success").disabled, true);
  assert.equal(el("claim").disabled, false);
  assert.equal(el("feedback").textContent, "Lease expired");
});
