import assert from "node:assert/strict";
import { createServer as createHTTPServer } from "node:http";
import { after, before, describe, it } from "node:test";
import { createFrontendServer } from "./server.mjs";

let backend;
let frontend;
let backendURL;
let frontendURL;
const requests = [];

describe("separate frontend server", () => {
before(async () => {
  backend = createHTTPServer((request, response) => {
    requests.push({ method: request.method, url: request.url, authorization: request.headers.authorization });
    let body = "";
    request.on("data", (chunk) => { body += chunk; });
    request.on("end", () => {
      response.writeHead(200, { "Content-Type": "application/json" });
      response.end(JSON.stringify({ method: request.method, url: request.url, authorization: request.headers.authorization, body }));
    });
  });
  backendURL = await listen(backend);
  frontend = createFrontendServer({ backendURL: new URL(backendURL) });
  frontendURL = await listen(frontend);
});

after(async () => {
  await close(frontend);
  await close(backend);
});

it("serves a separate dashboard with restrictive security headers", async () => {
  const response = await fetch(frontendURL);
  const html = await response.text();
  assert.equal(response.status, 200);
  assert.match(html, /Geofences and tariffs/);
  assert.match(response.headers.get("content-security-policy"), /default-src 'self'/);
  assert.equal(response.headers.get("x-frame-options"), "DENY");
});

it("proxies allowlisted APIs while preserving auth, query and request body", async () => {
  const response = await fetch(`${frontendURL}/api/toll-zones?limit=20`, {
    method: "POST",
    headers: { Authorization: "Bearer tenant-sample", "Content-Type": "application/json" },
    body: JSON.stringify({ name: "zone" }),
  });
  const result = await response.json();
  assert.equal(response.status, 200);
  assert.equal(result.url, "/toll-zones?limit=20");
  assert.equal(result.authorization, "Bearer tenant-sample");
  assert.deepEqual(JSON.parse(result.body), { name: "zone" });
});

it("proxies bodyless GET requests without manufacturing invalid headers", async () => {
  const response = await fetch(`${frontendURL}/api/toll-zones?limit=20`, {
    headers: { Authorization: "Bearer tenant-sample" },
  });
  const result = await response.json();
  assert.equal(response.status, 200);
  assert.equal(result.method, "GET");
  assert.equal(result.url, "/toll-zones?limit=20");
  assert.equal(result.authorization, "Bearer tenant-sample");
});

it("keeps telemetry on its dedicated backend proxy and rejects unlisted APIs", async () => {
  const telemetry = await fetch(`${frontendURL}/api/telemetry`, {
    method: "POST",
    headers: { Authorization: "Bearer device-sample", "Content-Type": "application/json" },
    body: "{}",
  });
  assert.equal(telemetry.status, 200);
  assert.equal((await telemetry.json()).url, "/api/telemetry");

  const unknown = await fetch(`${frontendURL}/api/admin`);
  assert.equal(unknown.status, 404);
  const wrongMethod = await fetch(`${frontendURL}/api/toll-assessments`, { method: "POST" });
  assert.equal(wrongMethod.status, 405);
});

it("exposes each tenant-facing backend operation through the UI proxy", async () => {
  const operations = [
    ["GET", "/api/invoice?obu=12", "/invoice?obu=12"],
    ["GET", "/api/invoice/events?obu=12", "/invoice/events?obu=12"],
    ["GET", "/api/trips?obu=12", "/trips?obu=12"],
    ["GET", "/api/vehicles", "/vehicles"],
    ["POST", "/api/vehicles", "/vehicles"],
    ["DELETE", "/api/vehicles?obu=12", "/vehicles?obu=12"],
    ["GET", "/api/toll-zones", "/toll-zones"],
    ["POST", "/api/toll-zones", "/toll-zones"],
    ["POST", "/api/toll-tariffs", "/toll-tariffs"],
    ["GET", "/api/toll-assessments?obu=12", "/toll-assessments?obu=12"],
  ];

  for (const [method, path, expectedURL] of operations) {
    const response = await fetch(`${frontendURL}${path}`, {
      method,
      headers: { Authorization: "Bearer tenant-sample", ...(method === "POST" ? { "Content-Type": "application/json" } : {}) },
      ...(method === "POST" ? { body: "{}" } : {}),
    });
    const result = await response.json();
    assert.equal(response.status, 200, `${method} ${path} should be proxied`);
    assert.equal(result.method, method);
    assert.equal(result.url, expectedURL);
    assert.equal(result.authorization, "Bearer tenant-sample");
  }
});

it("rejects path traversal and does not expose non-frontend files", async () => {
  const traversal = await fetch(`${frontendURL}/%2e%2e/README.md`);
  assert.ok(traversal.status === 400 || traversal.status === 404);
  assert.equal(requests.some((request) => request.url.includes("README.md")), false);
});

async function listen(server) {
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  return `http://127.0.0.1:${server.address().port}`;
}

async function close(server) {
  if (!server?.listening) return;
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}
});
