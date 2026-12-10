import { createServer, request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { readFile } from "node:fs/promises";
import { extname, resolve, sep } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const frontendRoot = fileURLToPath(new URL(".", import.meta.url));
const listenHost = process.env.FRONTEND_HOST || "127.0.0.1";
const listenPort = Number(process.env.FRONTEND_PORT || 5173);
const backend = new URL(process.env.FLEETTOLL_API_TARGET || "http://127.0.0.1:3000");

const apiRoutes = new Map([
  ["/api/telemetry", new Set(["POST"])],
  ["/api/invoice", new Set(["GET"])],
  ["/api/invoice/events", new Set(["GET"])],
  ["/api/trips", new Set(["GET"])],
  ["/api/vehicles", new Set(["GET", "POST", "DELETE"])],
  ["/api/toll-zones", new Set(["GET", "POST"])],
  ["/api/toll-tariffs", new Set(["POST"])],
  ["/api/toll-assessments", new Set(["GET"])],
]);

const contentTypes = new Map([
  [".css", "text/css; charset=utf-8"],
  [".html", "text/html; charset=utf-8"],
  [".js", "text/javascript; charset=utf-8"],
]);

function sendError(response, status, message) {
  response.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  response.end(JSON.stringify({ error: message }));
}

function proxyAPI(request, response, url, frontendRoute, backendURL) {
  const methods = apiRoutes.get(frontendRoute);
  if (!methods) return sendError(response, 404, "API route not found");
  if (!methods.has(request.method)) {
    response.setHeader("Allow", [...methods].join(", "));
    return sendError(response, 405, "method not allowed");
  }

  const backendPath = frontendRoute === "/api/telemetry"
    ? "/api/telemetry"
    : frontendRoute.slice("/api".length);
  const transport = backendURL.protocol === "https:" ? httpsRequest : httpRequest;
  const headers = {
    authorization: request.headers.authorization || "",
    "content-type": request.headers["content-type"] || "",
    accept: request.headers.accept || "application/json",
    connection: "close",
  };
  if (request.headers["content-length"]) headers["content-length"] = request.headers["content-length"];
  const upstream = transport(new URL(`${backendPath}${url.search}`, backendURL), {
    method: request.method,
    headers,
    timeout: 15000,
  }, (upstreamResponse) => {
    response.writeHead(upstreamResponse.statusCode || 502, {
      "Content-Type": upstreamResponse.headers["content-type"] || "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
    });
    upstreamResponse.pipe(response);
  });

  upstream.on("timeout", () => upstream.destroy(new Error("backend request timed out")));
  upstream.on("error", () => {
    if (!response.headersSent) sendError(response, 502, "FleetToll backend is unavailable");
    else response.destroy();
  });
  request.pipe(upstream);
}

async function serveStatic(request, response, url, root) {
  if (request.method !== "GET" && request.method !== "HEAD") {
    response.setHeader("Allow", "GET, HEAD");
    return sendError(response, 405, "method not allowed");
  }
  let decodedPath;
  try {
    decodedPath = decodeURIComponent(url.pathname);
  } catch {
    return sendError(response, 400, "invalid path");
  }
  if (decodedPath.includes("\\") || decodedPath.includes("\0")) return sendError(response, 400, "invalid path");
  const relativePath = decodedPath === "/" ? "index.html" : decodedPath.slice(1);
  const filePath = resolve(root, relativePath);
  if (!filePath.startsWith(root + sep)) return sendError(response, 404, "not found");

  try {
    const body = await readFile(filePath);
    response.writeHead(200, {
      "Content-Type": contentTypes.get(extname(filePath)) || "application/octet-stream",
      "Cache-Control": decodedPath === "/" ? "no-cache" : "public, max-age=300",
      "Content-Security-Policy": "default-src 'self'; style-src 'self'; script-src 'self'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
      "Referrer-Policy": "same-origin",
      "X-Content-Type-Options": "nosniff",
      "X-Frame-Options": "DENY",
    });
    if (request.method === "HEAD") response.end();
    else response.end(body);
  } catch (error) {
    if (error.code === "ENOENT" || error.code === "EISDIR") return sendError(response, 404, "not found");
    return sendError(response, 500, "could not read frontend asset");
  }
}

export function createFrontendServer({ root = frontendRoot, backendURL = backend } = {}) {
  const contentRoot = resolve(root);
  return createServer((request, response) => {
    const url = new URL(request.url || "/", `http://${request.headers.host || "localhost"}`);
    if (url.pathname.startsWith("/api/")) return proxyAPI(request, response, url, url.pathname, backendURL);
    void serveStatic(request, response, url, contentRoot);
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const server = createFrontendServer();
  server.listen(listenPort, listenHost, () => {
    process.stdout.write(`FleetToll frontend listening at http://${listenHost}:${listenPort} (backend ${backend.origin})\n`);
  });

  for (const signal of ["SIGINT", "SIGTERM"]) {
    process.on(signal, () => server.close(() => process.exit(0)));
  }
}
