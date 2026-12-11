// Snow Man central relay for Cloudflare Workers + Durable Objects.
// Protocol-compatible with relay_server.py and the Snow Man 6.0 client:
//   {"t":"create","mode":"fight"|"coop","name":"...","id":"..."}
//   {"t":"join","code":"123456","name":"...","id":"..."}
//   {"t":"msg","name":"net_sync","args":[...]}
//   {"t":"leave"}
// One hibernatable Durable Object ("snowman-lobby") coordinates all rooms.
// That is deliberately simple: traffic is tiny (2 players per room) and it
// lets a room code be assigned after the WebSocket is already connected.
import { DurableObject } from "cloudflare:workers";

const MAX_MSG = 65536;
const MAX_ROOMS = 500;
const RATE_LIMIT = 90; // messages per second per client
const ALLOWED_MSGS = new Set([
  "net_register", "net_chat", "net_friend_request", "net_friend_accept",
  "net_invite", "net_start_match", "net_revive", "net_coop_counts",
  "net_i_died", "net_round_reset", "net_match_result", "net_rematch_request",
  "net_hit_host", "net_apply_damage", "net_sync", "net_shoot_visual",
  "net_zombie_hit", "net_zombie_state", "net_zombies_snapshot",
]);

function cleanText(value, max = 24) {
  return String(value ?? "").slice(0, max);
}

export class SnowManLobby extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.rate = new Map(); // WebSocket -> number[] (reset on hibernation; fine)
  }

  sessions() {
    return this.ctx.getWebSockets().map((ws) => ({
      ws,
      data: ws.deserializeAttachment() || {},
    }));
  }

  setData(ws, data) {
    ws.serializeAttachment(data);
  }

  send(ws, obj) {
    try {
      ws.send(JSON.stringify(obj));
    } catch {
      // Peer disappeared; webSocketClose will clean up.
    }
  }

  peerOf(ws) {
    const me = ws.deserializeAttachment() || {};
    if (!me.code || !me.role) return null;
    const otherRole = me.role === "host" ? "guest" : "host";
    return (
      this.sessions().find(
        (s) => s.ws !== ws && s.data.code === me.code && s.data.role === otherRole,
      ) || null
    );
  }

  leave(ws, notify = true) {
    const me = ws.deserializeAttachment() || {};
    if (!me.code) return;
    const peer = this.peerOf(ws);
    this.setData(ws, {});
    if (peer) {
      // If the host leaves, the room is gone. If the guest leaves, the host
      // may wait for a new guest in the same room.
      if (me.role === "host") this.setData(peer.ws, {});
      if (notify) this.send(peer.ws, { t: "peer_left" });
    }
  }

  async fetch(request) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("Snow Man relay", { status: 200 });
    }
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    this.setData(server, {});
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    const text =
      typeof message === "string" ? message : new TextDecoder().decode(message);
    if (text.length > MAX_MSG) return;

    const now = Date.now();
    const times = (this.rate.get(ws) || []).filter((t) => now - t < 1000);
    times.push(now);
    this.rate.set(ws, times);
    if (times.length > RATE_LIMIT) return;

    let msg;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }
    if (!msg || typeof msg !== "object") return;

    if (msg.t === "create") {
      const existing = ws.deserializeAttachment() || {};
      if (existing.code) {
        this.send(ws, { t: "error", msg: "Already in a room" });
        return;
      }
      const sessions = this.sessions();
      const used = new Set(
        sessions.filter((s) => s.data.role === "host").map((s) => s.data.code),
      );
      if (used.size >= MAX_ROOMS) {
        this.send(ws, { t: "error", msg: "Server busy, try again" });
        return;
      }
      let code = "";
      for (let i = 0; i < 100; i++) {
        const n = 100000 + (crypto.getRandomValues(new Uint32Array(1))[0] % 900000);
        code = String(n);
        if (!used.has(code)) break;
      }
      const mode = msg.mode === "coop" ? "coop" : "fight";
      this.setData(ws, {
        code,
        role: "host",
        mode,
        name: cleanText(msg.name),
        id: cleanText(msg.id),
      });
      this.send(ws, { t: "created", code, mode });
      return;
    }

    if (msg.t === "join") {
      const existing = ws.deserializeAttachment() || {};
      if (existing.code) {
        this.send(ws, { t: "error", msg: "Already in a room" });
        return;
      }
      const code = String(msg.code ?? "").trim();
      if (!/^\d{6}$/.test(code)) {
        this.send(ws, { t: "error", msg: "Write the 6-digit room code" });
        return;
      }
      const sessions = this.sessions();
      const host = sessions.find(
        (s) => s.data.code === code && s.data.role === "host",
      );
      if (!host) {
        this.send(ws, { t: "error", msg: "Room not found - check code" });
        return;
      }
      if (sessions.some((s) => s.data.code === code && s.data.role === "guest")) {
        this.send(ws, { t: "error", msg: "Room is full" });
        return;
      }
      const guest = {
        code,
        role: "guest",
        mode: host.data.mode || "fight",
        name: cleanText(msg.name),
        id: cleanText(msg.id),
      };
      this.setData(ws, guest);
      this.send(ws, { t: "joined", code, mode: guest.mode });
      this.send(host.ws, { t: "peer_joined", name: guest.name, id: guest.id });
      this.send(ws, {
        t: "peer_joined",
        name: host.data.name || "",
        id: host.data.id || "",
      });
      return;
    }

    if (msg.t === "msg") {
      if (!ALLOWED_MSGS.has(msg.name)) return;
      if (!Array.isArray(msg.args) || msg.args.length > 8) return;
      const me = ws.deserializeAttachment() || {};
      const peer = this.peerOf(ws);
      if (peer) {
        this.send(peer.ws, {
          t: "msg",
          name: msg.name,
          args: msg.args,
          from: me.role === "host" ? 1 : 2,
        });
      }
      return;
    }

    if (msg.t === "leave") this.leave(ws);
  }

  async webSocketClose(ws) {
    this.rate.delete(ws);
    this.leave(ws);
    try {
      ws.close();
    } catch {}
  }

  async webSocketError(ws) {
    this.rate.delete(ws);
    this.leave(ws);
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") {
      return new Response("ok", {
        headers: { "content-type": "text/plain" },
      });
    }
    if (request.headers.get("Upgrade")?.toLowerCase() === "websocket") {
      const stub = env.SNOWMAN_LOBBY.getByName("snowman-lobby");
      return stub.fetch(request);
    }
    return new Response("Snow Man relay", {
      headers: { "content-type": "text/plain" },
    });
  },
};
