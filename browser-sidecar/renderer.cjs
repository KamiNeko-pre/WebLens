const fs = require("node:fs");
const http = require("node:http");
const { chromium } = require("playwright-core");

const socketPath = "/run/gorelay-browser/render.sock";
const maxHTMLBytes = 5 * 1024 * 1024;
const maxTransferBytes = 32 * 1024 * 1024;
const maxRendersBeforeRecycle = 50;
const maxRSSBytes = 450 * 1024 * 1024;
const maxBufferedAPIs = 64;
const maxReturnedAPIs = 16;
const maxCapturedReqBodyBytes = 2048;
const maxCapturedRespJSONBytes = 512 * 1024;
const safeDiagnosticHeaders = new Set([
  "content-type",
  "accept",
  "x-requested-with",
  "origin",
  "referer",
]);
const sensitiveKeyPattern = /(pass(word|wd)?|secret|token|auth(orization)?|cookie|credential|api[_-]?key)/i;
const cacheBusterParams = new Set(["_", "t", "ts", "timestamp", "_t", "rand", "nonce"]);

function webURL(value) {
  const target = new URL(value);
  if (!["http:", "https:"].includes(target.protocol) || target.username || target.password ||
      target.port || target.href.length > 4096) {
    throw new Error("invalid HTTP(S) target");
  }
  return target;
}

function reply(res, status, body) {
  if (res.destroyed) return;
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(body));
}

async function readInput(req) {
  const chunks = [];
  let bytes = 0;
  for await (const chunk of req) {
    bytes += chunk.length;
    if (bytes > 8192) throw new Error("request too large");
    chunks.push(chunk);
  }
  const input = JSON.parse(Buffer.concat(chunks));
  if (typeof input.url !== "string") throw new Error("missing target");
  const waitSelector = typeof input.wait_selector === "string" ? input.wait_selector.trim() : "";
  if (waitSelector.length > 256) throw new Error("wait selector too long");
  const rawWait = Number(input.wait_ms);
  const waitMS = Number.isFinite(rawWait) && rawWait > 0 ? Math.min(5000, Math.max(200, rawWait)) : 1500;
  return { target: webURL(input.url), waitSelector, waitMS };
}

function canonicalEndpointKey(method, rawURL, reqBody) {
  try {
    const u = new URL(rawURL);
    const kept = [];
    for (const [k, v] of u.searchParams.entries()) {
      if (!cacheBusterParams.has(k.toLowerCase())) {
        kept.push(`${k}=${v}`);
      }
    }
    kept.sort();
    return `${method}|${u.origin}${u.pathname}?${kept.join("&")}|${reqBody || ""}`;
  } catch {
    return `${method}|${rawURL}|${reqBody || ""}`;
  }
}

function pickDiagnosticHeaders(rawHeaders) {
  const out = {};
  for (const [k, v] of Object.entries(rawHeaders || {})) {
    const lk = String(k).toLowerCase();
    if (safeDiagnosticHeaders.has(lk) && typeof v === "string" && v.length > 0 && v.length <= 512) {
      out[lk] = v;
    }
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

function redactJSONValue(val, depth = 0) {
  if (depth > 6 || val === null || typeof val !== "object") return val;
  if (Array.isArray(val)) return val.slice(0, 10).map((item) => redactJSONValue(item, depth + 1));
  const out = {};
  for (const [k, v] of Object.entries(val)) {
    out[k] = sensitiveKeyPattern.test(k) ? "[REDACTED]" : redactJSONValue(v, depth + 1);
  }
  return out;
}

function sanitizePostData(raw) {
  if (typeof raw !== "string" || raw.length === 0) return "";
  const trimmed = raw.trim();
  if (!trimmed) return "";
  if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
    try {
      const parsed = JSON.parse(trimmed);
      const safe = JSON.stringify(redactJSONValue(parsed));
      return safe.length > maxCapturedReqBodyBytes ? safe.slice(0, maxCapturedReqBodyBytes) : safe;
    } catch {
      // fall through to generic form/text sanitization
    }
  }
  const redacted = trimmed.replace(/([?&^]|^)([^=&\s]+)=([^&\s]*)/g, (full, sep, key, val) => {
    return sensitiveKeyPattern.test(key) ? `${sep}${key}=[REDACTED]` : `${sep}${key}=${val}`;
  });
  return redacted.length > maxCapturedReqBodyBytes ? redacted.slice(0, maxCapturedReqBodyBytes) : redacted;
}

function inferJSONKind(v) {
  if (v === null) return "null";
  if (Array.isArray(v)) return `array(${v.length})`;
  if (typeof v === "number") return Number.isInteger(v) ? "integer" : "number";
  return typeof v;
}

function findBestObjectArray(node, prefix = "", depth = 0) {
  if (depth > 5 || node === null || typeof node !== "object") return null;
  if (Array.isArray(node)) {
    const firstObj = node.find((x) => x && typeof x === "object" && !Array.isArray(x));
    return firstObj ? { path: prefix || "/", arr: node, sample: firstObj } : null;
  }
  let best = null;
  for (const key of Object.keys(node).sort()) {
    const val = node[key];
    const ptr = `${prefix}/${key.replace(/~/g, "~0").replace(/\//g, "~1")}`;
    if (Array.isArray(val)) {
      const firstObj = val.find((x) => x && typeof x === "object" && !Array.isArray(x));
      if (firstObj && (!best || val.length > best.arr.length)) {
        best = { path: ptr, arr: val, sample: firstObj };
      }
    } else if (val && typeof val === "object") {
      const sub = findBestObjectArray(val, ptr, depth + 1);
      if (sub && (!best || sub.arr.length > best.arr.length)) {
        best = sub;
      }
    }
  }
  return best;
}

function summarizeJSONSchema(parsed) {
  const schema = {};
  const sampleRow = {};
  let count = 0;
  let sampleCount = 0;
  const maxSchemaKeys = 48;
  const maxSampleKeys = 16;
  const add = (k, v) => {
    if (count >= maxSchemaKeys) return;
    schema[k] = v;
    count++;
  };
  const addSample = (k, v) => {
    if (sampleCount >= maxSampleKeys || v === null || v === undefined) return;
    if (sensitiveKeyPattern.test(k)) return;
    if (typeof v === "string") {
      const trimmed = v.trim();
      if (!trimmed) return;
      sampleRow[k] = trimmed.length > 120 ? `${trimmed.slice(0, 120)}...` : trimmed;
      sampleCount++;
    } else if (typeof v === "number" || typeof v === "boolean") {
      sampleRow[k] = v;
      sampleCount++;
    }
  };
  const walkObject = (obj, basePrefix, relPrefix, depth) => {
    if (!obj || typeof obj !== "object" || Array.isArray(obj) || depth > 3) return;
    const keys = Object.keys(obj);
    const nonNull = keys.filter((k) => obj[k] !== null && obj[k] !== "").sort();
    const rest = keys.filter((k) => obj[k] === null || obj[k] === "").sort();
    for (const k of [...nonNull, ...rest]) {
      if (count >= maxSchemaKeys) break;
      const val = obj[k];
      const fullKey = `${basePrefix}.${k}`;
      const relKey = relPrefix ? `${relPrefix}/${k}` : `/${k}`;
      if (val && typeof val === "object" && !Array.isArray(val) && depth < 3) {
        const subKeys = Object.keys(val);
        if (subKeys.length === 0) {
          add(fullKey, "object");
        } else {
          walkObject(val, fullKey, relKey, depth + 1);
        }
      } else {
        add(fullKey, inferJSONKind(val));
        addSample(relKey, val);
      }
    }
  };
  const best = findBestObjectArray(parsed);
  if (best) {
    add(best.path, `array(${best.arr.length})`);
    walkObject(best.sample, `${best.path}[]`, "", 0);
    return {
      schema,
      sampleRow: sampleCount > 0 ? sampleRow : undefined,
      arrayLen: best.arr.length,
      fieldCount: Math.max(0, count - 1),
    };
  }
  if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
    for (const k of Object.keys(parsed).sort()) {
      add(`/${k}`, inferJSONKind(parsed[k]));
    }
  }
  return { schema, sampleRow: undefined, arrayLen: 0, fieldCount: 0 };
}

function richnessScore(entry) {
  const arr = Math.min(entry._arrayLen || 0, 30);
  const fields = Math.min(entry._fieldCount || 0, 40);
  if (arr === 0) return entry.method === "POST" ? 5 : 0;
  return arr * Math.max(1, fields) + (entry.method === "POST" ? 50 : 0);
}

// 与真实桌面 Chrome 对齐的指纹基线。headless shell 默认 UA 会带 HeadlessChrome，
// 且 navigator.webdriver / plugins / chrome 对象为空，是最容易被挑战页识别的特征。
const STEALTH_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

function STEALTH_INIT() {
  Object.defineProperty(navigator, "webdriver", { get: () => undefined });
  Object.defineProperty(navigator, "languages", { get: () => ["en-US", "en"] });
  Object.defineProperty(navigator, "plugins", {
    get: () => [
      { name: "PDF Viewer", filename: "internal-pdf-viewer" },
      { name: "Chrome PDF Viewer", filename: "internal-pdf-viewer" },
      { name: "Chromium PDF Viewer", filename: "internal-pdf-viewer" },
      { name: "Microsoft Edge PDF Viewer", filename: "internal-pdf-viewer" },
      { name: "WebKit built-in PDF", filename: "internal-pdf-viewer" },
    ],
  });
  if (!window.chrome) window.chrome = {};
  if (!window.chrome.runtime) window.chrome.runtime = {};
  try {
    const perms = window.navigator.permissions;
    const origQuery = perms && perms.query;
    if (origQuery) {
      perms.query = (p) =>
        p && p.name === "notifications"
          ? Promise.resolve({ state: Notification.permission })
          : origQuery.call(perms, p);
    }
  } catch (_) {}
  try {
    const getParam = WebGLRenderingContext.prototype.getParameter;
    WebGLRenderingContext.prototype.getParameter = function (p) {
      if (p === 37445) return "Intel Inc.";
      if (p === 37446) return "Intel Iris OpenGL Engine";
      return getParam.call(this, p);
    };
  } catch (_) {}
}

async function launchBrowser() {
  const b = await chromium.launch({
    chromiumSandbox: true,
    timeout: 10000,
    proxy: { server: "http://egress-proxy:3128", bypass: "<-loopback>" },
    args: [
      "--disable-dev-shm-usage",
      "--disable-quic",
      "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
      // 反自动化指纹：去掉 navigator.webdriver 与 --enable-automation 痕迹
      "--disable-blink-features=AutomationControlled",
      "--no-first-run",
      "--no-default-browser-check",
      "--disable-infobars",
      "--disable-features=IsolateOrigins,site-per-process",
    ],
  });
  return b;
}

async function main() {
  let browser = await launchBrowser();
  let shuttingDown = false;
  let recycling = null;
  let completedRenders = 0;
  let inflight = 0;

  const attachDisconnectHandler = (instance) => {
    instance.on("disconnected", () => {
      if (!shuttingDown && browser === instance) process.exit(1);
    });
  };
  attachDisconnectHandler(browser);

  const maybeRecycleBrowser = () => {
    if (shuttingDown || recycling || inflight > 0) return;
    if (completedRenders < maxRendersBeforeRecycle && process.memoryUsage().rss < maxRSSBytes) return;
    const oldBrowser = browser;
    completedRenders = 0;
    recycling = (async () => {
      try {
        const fresh = await launchBrowser();
        attachDisconnectHandler(fresh);
        browser = fresh;
        await oldBrowser.close().catch(() => {});
      } catch {
        process.exit(1);
      } finally {
        recycling = null;
      }
    })();
  };

  const server = http.createServer({ requestTimeout: 36000, headersTimeout: 5000 }, async (req, res) => {
    if (req.method === "GET" && req.url === "/healthz") {
      return reply(res, 200, { ready: true });
    }
    if (req.method !== "POST" || req.url !== "/render") {
      return reply(res, 404, { error: "unknown route" });
    }
    if (recycling) {
      await recycling;
    }
    if (inflight >= 2) return reply(res, 429, { error: "renderer busy" });
    inflight++;
    let context;
    let transferExceeded = false;
    const close = () => { if (context) context.close().catch(() => {}); };
    const timeout = setTimeout(close, 34000);
    res.once("close", close);
    try {
      const { target, waitSelector, waitMS } = await readInput(req);
      if (res.destroyed) return;
      context = await browser.newContext({
        acceptDownloads: false,
        serviceWorkers: "block",
        userAgent: STEALTH_UA,
        locale: "en-US",
        timezoneId: "America/New_York",
        viewport: { width: 1920, height: 1080 },
        deviceScaleFactor: 1,
        isMobile: false,
        hasTouch: false,
        colorScheme: "light",
      });
      await context.addInitScript(STEALTH_INIT);
      if (res.destroyed) return;
      await context.route("**/*", async (route) => {
        if (transferExceeded) {
          await route.abort();
          return;
        }
        try {
          webURL(route.request().url());
        } catch {
          await route.abort();
          return;
        }
        await route.continue();
      });
      const page = await context.newPage();
      const cdp = await context.newCDPSession(page);
      await cdp.send("Network.enable");
      let transferBytes = 0;
      cdp.on("Network.loadingFinished", (evt) => {
        transferBytes += Number(evt.encodedDataLength) || 0;
        if (transferBytes > maxTransferBytes) {
          transferExceeded = true;
          close();
        }
      });
      const apisByKey = new Map();
      const pendingCaptures = [];
      page.on("response", (response) => {
        const respHeaders = response.headers();
        const cl = Number(respHeaders["content-length"]) || 0;
        if (cl > maxTransferBytes || transferBytes + cl > maxTransferBytes) {
          transferExceeded = true;
          close();
          return;
        }
        const request = response.request();
        const mime = respHeaders["content-type"] || "";
        if (apisByKey.size >= maxBufferedAPIs || !["xhr", "fetch"].includes(request.resourceType()) ||
            response.status() < 200 || response.status() >= 300 || !mime.includes("json")) return;
        const reqHeaders = request.headers();
        const reqBody = sanitizePostData(request.postData() || "");
        const key = canonicalEndpointKey(request.method(), response.url(), reqBody);
        if (apisByKey.has(key)) return;
        const entry = {
          url: response.url(),
          method: request.method(),
          status: response.status(),
          content_type: mime,
          request_headers: pickDiagnosticHeaders(reqHeaders),
          sent_cookies: Boolean(reqHeaders["cookie"]),
          sets_cookie: Boolean(respHeaders["set-cookie"]),
          request_body: reqBody,
          _arrayLen: 0,
          _fieldCount: 0,
        };
        apisByKey.set(key, entry);
        const task = (async () => {
          try {
            if (cl > maxCapturedRespJSONBytes) return;
            const text = await response.text();
            if (!text || Buffer.byteLength(text) > maxCapturedRespJSONBytes) return;
            const parsed = JSON.parse(text);
            const { schema, sampleRow, arrayLen, fieldCount } = summarizeJSONSchema(parsed);
            if (Object.keys(schema).length > 0) {
              entry.response_json_paths = schema;
              if (sampleRow) entry.sample_row = sampleRow;
              entry._arrayLen = arrayLen;
              entry._fieldCount = fieldCount;
            }
          } catch {
            // ignore non-JSON or aborted response body reads
          }
        })();
        pendingCaptures.push(task);
      });
      const topResponse = await page.goto(target.href, { waitUntil: "domcontentloaded", timeout: 20000 });
      if (transferExceeded) {
        return reply(res, 413, { error: "page transfer budget exceeded" });
      }
      if (!topResponse || topResponse.status() < 200 || topResponse.status() >= 300) {
        const st = topResponse ? topResponse.status() : 0;
        return reply(res, 502, { error: `browser navigation failed (HTTP ${st})` });
      }
      if (waitSelector) {
        // Google 这类重 JS 站点在 domcontentloaded 之后仍会替换成 enablejs 降级页，
        // 2.5s 窗口不足以等到真实结果容器，放宽到 7s。
        await page.locator(waitSelector).first().waitFor({ state: "attached", timeout: 7000 }).catch(() => {});
      }
      await page.waitForLoadState("networkidle", { timeout: Math.max(2500, waitMS) }).catch(() => {});
      if (apisByKey.size === 0) {
        await page.waitForTimeout(Math.min(500, waitMS));
      }
      await Promise.allSettled(pendingCaptures);
      if (transferExceeded) {
        return reply(res, 413, { error: "page transfer budget exceeded" });
      }
      const html = await page.content();
      if (Buffer.byteLength(html) > maxHTMLBytes) {
        return reply(res, 413, { error: "rendered document exceeds size limit" });
      }
      const finalURL = webURL(page.url());
      const ranked = Array.from(apisByKey.values())
        .sort((a, b) => richnessScore(b) - richnessScore(a))
        .slice(0, maxReturnedAPIs);
      const cleanAPIs = ranked.map(({ _arrayLen, _fieldCount, ...rest }) => {
        if (!rest.request_body) delete rest.request_body;
        if (!rest.request_headers) delete rest.request_headers;
        if (!rest.sent_cookies) delete rest.sent_cookies;
        if (!rest.sets_cookie) delete rest.sets_cookie;
        return rest;
      });
      reply(res, 200, { final_url: finalURL.href, html, network_apis: cleanAPIs });
    } catch (err) {
      if (transferExceeded) {
        reply(res, 413, { error: "page transfer budget exceeded" });
      } else {
        const reason = err && err.name ? err.name : "render_error";
        const firstLine = err && err.message ? String(err.message).split(/\r?\n/)[0].trim().slice(0, 160) : "";
        const detail = firstLine ? `${reason}: ${firstLine}` : reason;
        reply(res, 502, { error: `browser could not render the target (${detail})` });
      }
    } finally {
      clearTimeout(timeout);
      if (context) await context.close().catch(() => {});
      inflight--;
      completedRenders++;
      maybeRecycleBrowser();
    }
  });
  try {
    fs.unlinkSync(socketPath);
  } catch (err) {
    if (err.code !== "ENOENT") throw err;
  }
  server.listen(socketPath, () => fs.chmodSync(socketPath, 0o666));
  for (const signal of ["SIGINT", "SIGTERM"]) {
    process.on(signal, () => {
      shuttingDown = true;
      server.close();
      browser.close().finally(() => process.exit(0));
    });
  }
}

main().catch((err) => {
  console.error(err.message);
  process.exitCode = 1;
});
