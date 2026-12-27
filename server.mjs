#!/usr/bin/env node
// ============================================================
//  PI/COGMIND CONSOLE — web-интерфейс для pi coding agent
//  Pure Node.js (no dependencies). SSE for streaming.
// ============================================================
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

// --- locate global pi package --------------------------------
const PI_PKG = "/home/admin/.nvm/versions/node/v22.24.0/lib/node_modules/@mariozechner/pi-coding-agent";
const pi = await import(pathToFileURL(path.join(PI_PKG, "dist", "index.js")).href);

const {
  createAgentSession,
  AuthStorage,
  ModelRegistry,
  SessionManager,
  getAgentDir,
} = pi;

const PORT = 4114;
const HOST = "0.0.0.0";
const CWD = process.cwd();
const PUB = path.join(path.dirname(fileURLToPath(import.meta.url)), "public");

// --- state ----------------------------------------------------
const authStorage = AuthStorage.create();
const modelRegistry = ModelRegistry.create(authStorage);

let session = null;
const sseClients = new Set();

function broadcast(obj) {
  const line = `data: ${JSON.stringify(obj)}\n\n`;
  for (const res of sseClients) {
    try { res.write(line); } catch { sseClients.delete(res); }
  }
}

// --- session lifecycle -----------------------------------------
async function startSession(mode, file) {
  if (session) {
    try { session.dispose(); } catch {}
    session = null;
  }
  let sm;
  if (mode === "open" && file) {
    sm = SessionManager.open(file);
  } else {
    sm = SessionManager.create(CWD);
  }
  const { session: s } = await createAgentSession({
    sessionManager: sm,
    authStorage,
    modelRegistry,
    cwd: CWD,
  });
  session = s;
  session.subscribe(onAgentEvent);
  return s;
}

// --- agent events -> SSE ---------------------------------------
function onAgentEvent(event) {
  switch (event.type) {
    case "message_update": {
      const e = event.assistantMessageEvent;
      if (e.type === "text_delta") broadcast({ type: "delta", delta: e.delta });
      else if (e.type === "thinking_delta") broadcast({ type: "thinking_delta", delta: e.delta });
      break;
    }
    case "tool_execution_start":
      broadcast({ type: "tool", phase: "start", name: event.toolName });
      break;
    case "tool_execution_end":
      broadcast({ type: "tool", phase: "end", name: event.toolName, isError: !!event.isError });
      break;
    case "agent_start":
      broadcast({ type: "status", status: "busy" });
      break;
    case "agent_end":
      broadcast({ type: "status", status: "idle" });
      broadcast({ type: "agent_done" });
      break;
    case "message_end":
      if (event.message?.role === "assistant" && event.message.usage) {
        broadcast({ type: "usage", usage: event.message.usage });
      }
      break;
    case "queue_update":
      broadcast({ type: "notice", text: `QUEUE: steer=${event.steering?.length ?? 0} followUp=${event.followUp?.length ?? 0}` });
      break;
    case "auto_retry_start":
      broadcast({ type: "notice", text: "AUTO-RETRY INITIATED", warn: true });
      break;
    case "compaction_start":
      broadcast({ type: "notice", text: "MEMORY COMPACTION RUNNING..." });
      break;
    case "compaction_end":
      broadcast({ type: "notice", text: "MEMORY COMPACTION COMPLETE" });
      break;
    default:
      break;
  }
}

// --- transcript for client --------------------------------------
function textOf(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  return content.filter(c => c.type === "text").map(c => c.text).join("");
}

function renderMessages() {
  const out = [];
  for (const m of session.messages) {
    if (m.role === "user") {
      const t = textOf(m.content).trim();
      if (t) out.push({ role: "user", text: t });
    } else if (m.role === "assistant") {
      const parts = [];
      if (Array.isArray(m.content)) {
        for (const c of m.content) {
          if (c.type === "text" && c.text?.trim()) parts.push({ kind: "text", text: c.text });
          else if (c.type === "toolCall") parts.push({ kind: "toolCall", name: c.name });
        }
      }
      if (parts.length) out.push({ role: "assistant", parts, usage: m.usage ?? null });
    } else if (m.role === "toolResult") {
      const t = textOf(m.content).trim();
      out.push({
        role: "toolResult",
        name: m.toolName ?? "?",
        isError: !!m.isError,
        text: t.length > 300 ? t.slice(0, 300) + "…" : t,
      });
    }
  }
  return out;
}

async function sessionState() {
  const list = await SessionManager.list(CWD);
  const sessions = list.slice(0, 30).map(s => ({
    path: s.path,
    name: s.name ?? null,
    firstMessage: (s.firstMessage ?? "").slice(0, 70),
    messageCount: s.messageCount,
    modified: s.modified,
  }));
  sessions.sort((a, b) => new Date(b.modified) - new Date(a.modified));

  const models = (await modelRegistry.getAvailable()).map(m => ({
    provider: m.provider,
    id: m.id,
    name: m.name ?? m.id,
  }));

  const cur = session.model;
  return {
    cwd: CWD,
    sessionId: session.sessionId,
    sessionFile: session.sessionFile ?? null,
    model: cur ? { provider: cur.provider, id: cur.id, name: cur.name ?? cur.id } : null,
    thinkingLevel: session.thinkingLevel,
    isStreaming: session.isStreaming,
    messages: renderMessages(),
    sessions,
    models,
  };
}

// --- HTTP --------------------------------------------------------
const MIME = { ".html": "text/html", ".js": "text/javascript", ".css": "text/css", ".png": "image/png", ".svg": "image/svg+xml" };

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // SSE stream
  if (url.pathname === "/events") {
    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
      "Access-Control-Allow-Origin": "*",
    });
    res.write(`data: ${JSON.stringify({ type: "hello" })}\n\n`);
    sseClients.add(res);
    req.on("close", () => sseClients.delete(res));
    return;
  }

  // API
  if (url.pathname.startsWith("/api/")) {
    res.setHeader("Access-Control-Allow-Origin", "*");
    try {
      const body = await readBody(req);

      switch (url.pathname) {
        case "/api/state": {
          sendJson(res, await sessionState());
          return;
        }
        case "/api/prompt": {
          const text = String(body.text ?? "").trim();
          if (!text) throw new Error("empty prompt");
          broadcast({ type: "user_echo", text });
          if (session.isStreaming) {
            session.prompt(text, { streamingBehavior: "followUp" }).catch(e => broadcast({ type: "error", text: String(e.message ?? e) }));
          } else {
            session.prompt(text).catch(e => broadcast({ type: "error", text: String(e.message ?? e) }));
          }
          sendJson(res, { ok: true });
          return;
        }
        case "/api/abort": {
          await session.abort();
          broadcast({ type: "notice", text: "AGENT ABORTED BY OPERATOR", warn: true });
          sendJson(res, { ok: true });
          return;
        }
        case "/api/model": {
          const models = await modelRegistry.getAvailable();
          const m = models.find(x => x.provider === body.provider && x.id === body.id);
          if (!m) throw new Error("model not available");
          await session.setModel(m);
          broadcast({ type: "notice", text: `MODEL SWAPPED → ${m.provider}/${m.id}` });
          sendJson(res, { ok: true, model: { provider: m.provider, id: m.id } });
          return;
        }
        case "/api/thinking": {
          session.setThinkingLevel(body.level);
          broadcast({ type: "notice", text: `THINKING LEVEL → ${body.level}` });
          sendJson(res, { ok: true, thinkingLevel: session.thinkingLevel });
          return;
        }
        case "/api/session": {
          if (session?.isStreaming) await session.abort();
          const s = await startSession(body.action, body.file);
          broadcast({ type: "notice", text: body.action === "open" ? `SESSION LOADED: ${path.basename(body.file)}` : "NEW SESSION ALLOCATED" });
          sendJson(res, { ok: true, sessionId: s.sessionId });
          return;
        }
        default:
          res.writeHead(404); res.end();
      }
    } catch (e) {
      sendJson(res, { ok: false, error: String(e.message ?? e) }, 500);
    }
    return;
  }

  // static files
  let file = url.pathname === "/" ? "/index.html" : url.pathname;
  file = path.normalize(file).replace(/^(\.\.[/\\])+/, "");
  const full = path.join(PUB, file);
  if (!full.startsWith(PUB)) { res.writeHead(403); res.end(); return; }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404); res.end("404"); return; }
    res.writeHead(200, { "Content-Type": MIME[path.extname(full)] ?? "application/octet-stream" });
    res.end(data);
  });
});

function readBody(req) {
  return new Promise((resolve) => {
    let data = "";
    req.on("data", c => (data += c));
    req.on("end", () => {
      try { resolve(data ? JSON.parse(data) : {}); } catch { resolve({}); }
    });
  });
}
function sendJson(res, obj, code = 200) {
  res.writeHead(code, { "Content-Type": "application/json" });
  res.end(JSON.stringify(obj));
}

// --- boot ---------------------------------------------------------
console.log(`
╔══════════════════════════════════════════╗
║   PI/COGMIND CONSOLE — AGENT KERNEL      ║
║   http://localhost:${PORT} (из Windows)  ║
║   cwd: ${CWD}
╚══════════════════════════════════════════╝`);

await startSession("continue-recent-or-new").catch(async () => {
  await startSession("new");
});
// session above: prefer continue recent for MVP simplicity use new:
// (initial session is new; use SESSIONS panel to load old ones)

server.listen(PORT, HOST, () => {
  console.log(`[OK] UPLINK ESTABLISHED ON ${HOST}:${PORT}`);
});
