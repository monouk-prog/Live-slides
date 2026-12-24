import { DurableObject } from "cloudflare:workers";

const MAX_PIN_ATTEMPTS = 5;
const LOCKOUT_MS = 5 * 60 * 1000;
const MAX_SLIDE_INDEX = 999;
const MAX_ANNOTATIONS_PER_SLIDE = 250;
const MAX_PEN_POINTS = 1500;
const VALID_KINDS = new Set(["pen", "line", "arrow", "rect", "ellipse"]);
const VALID_ANCHORS = new Set(["d-svg", "d", "f", "q", "code-wrap", "tabs", "h", "a", "badge", "main"]);

function cleanAnchor(v) {
  return typeof v === "string" && VALID_ANCHORS.has(v) ? v : "main";
}

function clamp01(n) {
  const v = Number(n);
  if (!Number.isFinite(v)) return 0;
  return Math.max(0, Math.min(1, v));
}

function sanitizeAnnotation(raw) {
  if (!raw || typeof raw !== "object" || !VALID_KINDS.has(raw.kind)) return null;
  const color = typeof raw.color === "string" && /^#[0-9a-fA-F]{3,8}$/.test(raw.color)
    ? raw.color
    : "#dc2626";
  const width = Number.isFinite(Number(raw.width))
    ? Math.max(1, Math.min(16, Number(raw.width)))
    : 3;
  const id = typeof raw.id === "string" ? raw.id.slice(0, 64) : crypto.randomUUID();
  const anchor = cleanAnchor(raw.anchor);
  if (raw.kind === "pen") {
    if (!Array.isArray(raw.points) || raw.points.length < 1) return null;
    const points = raw.points
      .slice(0, MAX_PEN_POINTS)
      .filter(p => Array.isArray(p) && p.length >= 2)
      .map(p => [clamp01(p[0]), clamp01(p[1])]);
    if (!points.length) return null;
    return { id, kind: "pen", color, width, anchor, points };
  }
  return {
    id,
    kind: raw.kind,
    color,
    width,
    anchor,
    x1: clamp01(raw.x1),
    y1: clamp01(raw.y1),
    x2: clamp01(raw.x2),
    y2: clamp01(raw.y2),
  };
}

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
    },
  });
}

async function safeEqual(a, b) {
  const enc = new TextEncoder();
  const [ha, hb] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(String(a))),
    crypto.subtle.digest("SHA-256", enc.encode(String(b))),
  ]);
  const ba = new Uint8Array(ha);
  const bb = new Uint8Array(hb);
  let diff = 0;
  for (let i = 0; i < ba.length; i++) {
    diff |= ba[i] ^ bb[i];
  }
  return diff === 0;
}

function sendSafe(ws, payload) {
  try {
    ws.send(JSON.stringify(payload));
  } catch {
    // Socket may already be closing.
  }
}

export class LiveSession extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;
    this._tokenLoaded = false;
    this._cachedToken = null;
  }

  async getSlide() {
    const val = await this.ctx.storage.get("slide");
    return Number.isInteger(val) && val >= 0 ? val : 0;
  }

  async getLecturerToken() {
    if (!this._tokenLoaded) {
      this._cachedToken = (await this.ctx.storage.get("lecturerToken")) || null;
      this._tokenLoaded = true;
    }
    return this._cachedToken;
  }

  async setLecturerToken(token) {
    this._cachedToken = token || null;
    this._tokenLoaded = true;
    if (token) {
      await this.ctx.storage.put("lecturerToken", token);
    } else {
      await this.ctx.storage.delete("lecturerToken");
    }
  }

  async getAllAnnotations() {
    return (await this.ctx.storage.get("annotations")) || {};
  }

  async getSlideAnnotations(slide) {
    const all = await this.getAllAnnotations();
    const list = all[String(slide)];
    return Array.isArray(list) ? list : [];
  }

  broadcast(payload, excludeWs = null) {
    const msg = JSON.stringify(payload);
    for (const ws of this.ctx.getWebSockets()) {
      if (excludeWs && ws === excludeWs) continue;
      try {
        ws.send(msg);
      } catch {
        // Socket may already be closing.
      }
    }
  }

  getRoomStats(activeToken) {
    let lecturerActive = false;
    let viewers = 0;
    for (const ws of this.ctx.getWebSockets()) {
      const att = ws.deserializeAttachment() || {};
      if (att.role === "lecturer" && activeToken && att.token === activeToken) {
        lecturerActive = true;
      } else {
        viewers++;
      }
    }
    return { lecturerActive, viewers };
  }

  async broadcastState() {
    const [slide, activeToken] = await Promise.all([
      this.getSlide(),
      this.getLecturerToken(),
    ]);
    const { lecturerActive, viewers } = this.getRoomStats(activeToken);
    const msg = JSON.stringify({
      type: "state",
      slide,
      lecturerActive,
      viewers,
    });
    for (const ws of this.ctx.getWebSockets()) {
      try {
        ws.send(msg);
      } catch {
        // Socket may already be closing.
      }
    }
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected WebSocket upgrade", { status: 426 });
      }
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);

      const activeToken = await this.getLecturerToken();
      const providedToken = url.searchParams.get("token");
      const isLecturer = Boolean(
        activeToken && providedToken && (await safeEqual(providedToken, activeToken))
      );

      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({
        role: isLecturer ? "lecturer" : "student",
        token: isLecturer ? activeToken : null,
      });

      const slide = await this.getSlide();
      const items = await this.getSlideAnnotations(slide);
      sendSafe(server, {
        type: "role",
        role: isLecturer ? "lecturer" : "student",
        slide,
        tokenInvalid: Boolean(providedToken && !isLecturer),
      });
      sendSafe(server, { type: "annotations_sync", slide, items });

      await this.broadcastState();
      return new Response(null, { status: 101, webSocket: client });
    }

    if (url.pathname === "/api/status" && request.method === "GET") {
      const [slide, activeToken] = await Promise.all([
        this.getSlide(),
        this.getLecturerToken(),
      ]);
      const { lecturerActive, viewers } = this.getRoomStats(activeToken);
      return json({ slide, lecturerActive, viewers });
    }

    if (url.pathname === "/api/auth" && request.method === "POST") {
      if (!this.env.LECTURER_PIN) {
        return json(
          { error: "LECTURER_PIN secret is not configured on this Worker." },
          503
        );
      }

      const ip = request.headers.get("CF-Connecting-IP") || "unknown";
      const rlKey = `rl:${ip}`;
      const now = Date.now();
      const rl = (await this.ctx.storage.get(rlKey)) || {
        attempts: 0,
        lockUntil: 0,
      };

      if (rl.lockUntil > now) {
        const retryAfterSec = Math.ceil((rl.lockUntil - now) / 1000);
        return json(
          {
            error: `Too many failed attempts. Try again in ${retryAfterSec}s.`,
            retryAfterSec,
          },
          429
        );
      }

      let body;
      try {
        body = await request.json();
      } catch {
        return json({ error: "Invalid request body." }, 400);
      }

      const pin = typeof body?.pin === "string" ? body.pin.trim() : "";
      if (!pin) {
        return json({ error: "Please enter the lecturer PIN." }, 400);
      }

      const matches = await safeEqual(pin, this.env.LECTURER_PIN);
      if (!matches) {
        const nextAttempts = rl.lockUntil ? 1 : rl.attempts + 1;
        if (nextAttempts >= MAX_PIN_ATTEMPTS) {
          const lockUntil = now + LOCKOUT_MS;
          await this.ctx.storage.put(rlKey, {
            attempts: nextAttempts,
            lockUntil,
          });
          const retryAfterSec = Math.ceil(LOCKOUT_MS / 1000);
          return json(
            {
              error: `Too many failed attempts. Locked for ${Math.ceil(
                LOCKOUT_MS / 60000
              )} minutes.`,
              retryAfterSec,
            },
            429
          );
        }
        await this.ctx.storage.put(rlKey, {
          attempts: nextAttempts,
          lockUntil: 0,
        });
        const remaining = MAX_PIN_ATTEMPTS - nextAttempts;
        return json(
          {
            error: `Incorrect PIN. ${remaining} attempt${
              remaining === 1 ? "" : "s"
            } left before cooldown.`,
          },
          401
        );
      }

      // Valid PIN: clear rate limit and issue a new lecturer token (taking over any previous session).
      await this.ctx.storage.delete(rlKey);
      const newToken = crypto.randomUUID();
      await this.setLecturerToken(newToken);

      const slide = await this.getSlide();
      for (const ws of this.ctx.getWebSockets()) {
        const att = ws.deserializeAttachment() || {};
        if (att.role === "lecturer") {
          ws.serializeAttachment({ role: "student", token: null });
          sendSafe(ws, { type: "taken_over", slide });
        }
      }

      await this.broadcastState();
      return json({ token: newToken, slide });
    }

    if (url.pathname === "/api/logout" && request.method === "POST") {
      let body;
      try {
        body = await request.json();
      } catch {
        return json({ ok: true });
      }
      const token = typeof body?.token === "string" ? body.token : "";
      const activeToken = await this.getLecturerToken();
      if (token && activeToken && (await safeEqual(token, activeToken))) {
        await this.setLecturerToken(null);
        const slide = await this.getSlide();
        for (const ws of this.ctx.getWebSockets()) {
          const att = ws.deserializeAttachment() || {};
          if (att.role === "lecturer") {
            ws.serializeAttachment({ role: "student", token: null });
            sendSafe(ws, { type: "role", role: "student", slide });
          }
        }
        await this.broadcastState();
      }
      return json({ ok: true });
    }

    return new Response("Not found", { status: 404 });
  }

  async webSocketMessage(ws, message) {
    let data;
    try {
      data = JSON.parse(typeof message === "string" ? message : "");
    } catch {
      return;
    }

    const att = ws.deserializeAttachment() || { role: "student", token: null };

    if (data.type === "ping") {
      sendSafe(ws, { type: "pong", t: data.t });
      return;
    }

    // Fast path for live pointer frames (compact "p" or full "pointer") — zero storage/crypto on cached token
    if (data.type === "p" || data.type === "pointer") {
      const activeToken = await this.getLecturerToken();
      if (att.role !== "lecturer" || !activeToken || att.token !== activeToken) {
        return;
      }
      const isCompact = data.type === "p";
      const slide = Number.isInteger(Number(isCompact ? data.s : data.slide))
        ? Math.max(0, Math.min(MAX_SLIDE_INDEX, Number(isCompact ? data.s : data.slide)))
        : 0;
      const active = Boolean(isCompact ? data.a : data.active);
      const el = cleanAnchor(data.el);
      this.broadcast(
        isCompact
          ? { type: "p", s: slide, el, x: clamp01(data.x), y: clamp01(data.y), a: active ? 1 : 0 }
          : { type: "pointer", slide, el, x: clamp01(data.x), y: clamp01(data.y), active },
        ws
      );
      return;
    }

    if (data.type === "auth" && typeof data.token === "string") {
      const activeToken = await this.getLecturerToken();
      const valid = Boolean(
        activeToken && (await safeEqual(data.token, activeToken))
      );
      const slide = await this.getSlide();
      if (!valid) {
        ws.serializeAttachment({ role: "student", token: null });
        sendSafe(ws, {
          type: "role",
          role: "student",
          slide,
          tokenInvalid: true,
        });
        await this.broadcastState();
        return;
      }

      // Demote any other socket currently marked as lecturer.
      for (const other of this.ctx.getWebSockets()) {
        if (other === ws) continue;
        const otherAtt = other.deserializeAttachment() || {};
        if (otherAtt.role === "lecturer") {
          other.serializeAttachment({ role: "student", token: null });
          sendSafe(other, { type: "taken_over", slide });
        }
      }

      ws.serializeAttachment({ role: "lecturer", token: activeToken });
      sendSafe(ws, { type: "role", role: "lecturer", slide });
      await this.broadcastState();
      return;
    }

    if (data.type === "set_slide") {
      const activeToken = await this.getLecturerToken();
      if (
        att.role !== "lecturer" ||
        !activeToken ||
        !att.token ||
        !(await safeEqual(att.token, activeToken))
      ) {
        return;
      }
      const next = Number(data.slide);
      if (!Number.isInteger(next) || next < 0 || next > MAX_SLIDE_INDEX) {
        return;
      }
      await this.ctx.storage.put("slide", next);
      await this.broadcastState();
      const items = await this.getSlideAnnotations(next);
      this.broadcast({ type: "annotations_sync", slide: next, items });
      this.broadcast({ type: "pointer", slide: next, active: false });
      return;
    }

    if (
      data.type === "draw_delta" ||
      data.type === "draw_preview" ||
      data.type === "draw_add" ||
      data.type === "draw_undo" ||
      data.type === "draw_clear"
    ) {
      const activeToken = await this.getLecturerToken();
      if (att.role !== "lecturer" || !activeToken || att.token !== activeToken) {
        return;
      }
      const slide = Number.isInteger(Number(data.slide))
        ? Math.max(0, Math.min(MAX_SLIDE_INDEX, Number(data.slide)))
        : await this.getSlide();

      if (data.type === "draw_delta") {
        if (!Array.isArray(data.points) || !data.points.length) return;
        const color = typeof data.color === "string" && /^#[0-9a-fA-F]{3,8}$/.test(data.color)
          ? data.color
          : "#dc2626";
        const width = Number.isFinite(Number(data.width))
          ? Math.max(1, Math.min(16, Number(data.width)))
          : 3.5;
        const points = data.points
          .slice(0, 64)
          .filter(p => Array.isArray(p) && p.length >= 2)
          .map(p => [clamp01(p[0]), clamp01(p[1])]);
        if (!points.length) return;
        this.broadcast(
          {
            type: "draw_delta",
            slide,
            id: typeof data.id === "string" ? data.id.slice(0, 64) : "",
            anchor: cleanAnchor(data.anchor),
            color,
            width,
            reset: Boolean(data.reset),
            points,
          },
          ws
        );
        return;
      }

      if (data.type === "draw_preview") {
        const item = sanitizeAnnotation(data.item);
        if (!item) return;
        this.broadcast({ type: "draw_preview", slide, item }, ws);
        return;
      }

      if (data.type === "draw_add") {
        const item = sanitizeAnnotation(data.item);
        if (!item) return;
        const all = await this.getAllAnnotations();
        const key = String(slide);
        const list = Array.isArray(all[key]) ? all[key] : [];
        list.push(item);
        if (list.length > MAX_ANNOTATIONS_PER_SLIDE) {
          list.splice(0, list.length - MAX_ANNOTATIONS_PER_SLIDE);
        }
        all[key] = list;
        await this.ctx.storage.put("annotations", all);
        this.broadcast({ type: "draw_add", slide, item }, ws);
        return;
      }

      if (data.type === "draw_undo") {
        const all = await this.getAllAnnotations();
        const key = String(slide);
        const list = Array.isArray(all[key]) ? all[key] : [];
        if (list.length) {
          list.pop();
          all[key] = list;
          await this.ctx.storage.put("annotations", all);
        }
        this.broadcast({ type: "annotations_sync", slide, items: list });
        return;
      }

      if (data.type === "draw_clear") {
        const all = await this.getAllAnnotations();
        all[String(slide)] = [];
        await this.ctx.storage.put("annotations", all);
        this.broadcast({ type: "annotations_sync", slide, items: [] });
        return;
      }
    }

    if (data.type === "logout") {
      const activeToken = await this.getLecturerToken();
      if (
        att.role === "lecturer" &&
        activeToken &&
        att.token &&
        (await safeEqual(att.token, activeToken))
      ) {
        await this.setLecturerToken(null);
      }
      const slide = await this.getSlide();
      ws.serializeAttachment({ role: "student", token: null });
      sendSafe(ws, { type: "role", role: "student", slide });
      this.broadcast({ type: "pointer", slide, active: false });
      await this.broadcastState();
    }
  }

  async webSocketClose(ws) {
    try {
      ws.close();
    } catch {
      // Already closed.
    }
    await this.broadcastState();
  }

  async webSocketError() {
    await this.broadcastState();
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (
      url.pathname === "/ws" ||
      url.pathname === "/api/status" ||
      url.pathname === "/api/auth" ||
      url.pathname === "/api/logout"
    ) {
      const id = env.LIVE_SESSION.idFromName("default");
      const stub = env.LIVE_SESSION.get(id);
      return stub.fetch(request);
    }
    return env.ASSETS.fetch(request);
  },
};
