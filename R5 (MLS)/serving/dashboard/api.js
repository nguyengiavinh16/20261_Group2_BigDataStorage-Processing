// Network layer: REST calls and the live alert socket. Switches to demo data with ?demo=1.

import { createDemo } from "./demo.js";

export const DEMO = new URLSearchParams(location.search).has("demo");
const demo = DEMO ? createDemo(20261208, 18, Date.now() * 1000) : null;

export class ApiError extends Error {
  constructor(status, detail) {
    super(detail || `HTTP ${status}`);
    this.status = status;
  }
}

export async function getJSON(path) {
  if (DEMO) {
    await new Promise((r) => setTimeout(r, 120 + Math.random() * 180)); // feel real, not instant
    try {
      return demo.route(path);
    } catch (err) {
      throw new ApiError(err.status ?? 500, err.message);
    }
  }
  const res = await fetch(path, { headers: { Accept: "application/json" } });
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new ApiError(res.status, typeof body.detail === "string" ? body.detail : res.statusText);
  }
  return res.json();
}

/**
 * Subscribe to live alerts. `onState` gets "connecting" | "live" | "reconnecting" | "demo".
 * Returns a function that stops the subscription.
 */
export function connectLive({ onAlert, onState }) {
  if (DEMO) {
    onState("demo");
    const timer = setInterval(() => onAlert(demo.tick(Date.now() * 1000)), 4000 + Math.random() * 3000);
    return () => clearInterval(timer);
  }

  let socket = null;
  let stopped = false;
  let attempt = 0;
  let retryTimer = null;

  const open = () => {
    onState(attempt === 0 ? "connecting" : "reconnecting");
    const scheme = location.protocol === "https:" ? "wss" : "ws";
    socket = new WebSocket(`${scheme}://${location.host}/ws/alerts`);
    socket.onopen = () => {
      attempt = 0;
      onState("live");
    };
    socket.onmessage = (ev) => {
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch {
        return; // ignore malformed frames
      }
      if (msg.type === "alert" && msg.data) onAlert(msg.data);
    };
    socket.onclose = () => {
      if (stopped) return;
      onState("reconnecting");
      attempt += 1;
      const delay = Math.min(10_000, 500 * 2 ** Math.min(attempt, 5));
      retryTimer = setTimeout(open, delay);
    };
  };

  open();
  return () => {
    stopped = true;
    clearTimeout(retryTimer);
    if (socket) socket.close();
  };
}
