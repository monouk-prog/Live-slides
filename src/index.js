import { DurableObject } from "cloudflare:workers";

const MAX_PIN_ATTEMPTS = 5;
const LOCKOUT_MS = 5 * 60 * 1000;
const MAX_SLIDE_INDEX = 999;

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
  }

  async getSlide() {
    const val = await this.ctx.storage.get("slide");
    return Number.isInteger(val) && val >= 0 ? val : 0;
  }

  async getLecturerToken() {
    return (await this.ctx.storage.get("lecturerToken")) || null;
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
      sendSafe(server, {
        type: "role",
        role: isLecturer ? "lecturer" : "student",
        slide,
        tokenInvalid: Boolean(providedToken && !isLecturer),
      });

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
      await this.ctx.storage.put("lecturerToken", newToken);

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
        await this.ctx.storage.delete("lecturerToken");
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
      sendSafe(ws, { type: "pong" });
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
      return;
    }

    if (data.type === "logout") {
      const activeToken = await this.getLecturerToken();
      if (
        att.role === "lecturer" &&
        activeToken &&
        att.token &&
        (await safeEqual(att.token, activeToken))
      ) {
        await this.ctx.storage.delete("lecturerToken");
      }
      const slide = await this.getSlide();
      ws.serializeAttachment({ role: "student", token: null });
      sendSafe(ws, { type: "role", role: "student", slide });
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
