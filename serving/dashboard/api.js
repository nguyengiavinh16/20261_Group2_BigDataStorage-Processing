// Shared REST/WebSocket transport. Replay selection stays explicit across every request.
import { createDemo } from "./demo.js";

const search = new URLSearchParams(globalThis.location?.search ?? "");
export const DEMO = search.get("demo") === "1";
const demo = DEMO ? createDemo(20261208, 18, Date.now() * 1000, 200) : null;

export class ApiError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

export function scopedURL(path, base = globalThis.location?.origin ?? "http://localhost", params = search) {
  const url = new URL(path, base);
  for (const key of ["mode", "replay_run_id"]) {
    if (params.has(key)) url.searchParams.set(key, params.get(key));
  }
  return url;
}

export async function getJSON(path) {
  if (demo) {
    try { return demo.route(path); }
    catch (err) { throw new ApiError(err.status ?? 500, err.message); }
  }
  let response;
  try { response = await fetch(scopedURL(path), { signal: AbortSignal.timeout(10000) }); }
  catch { throw new ApiError(0, "Cannot connect to the API"); }
  const body = await response.json();
  if (!response.ok) throw new ApiError(response.status, body.detail ?? response.statusText);
  return body;
}

export function connectLive({ onState, onAlert }) {
  if (demo) {
    onState("demo");
    const timer = setInterval(() => onAlert(demo.tick(Date.now() * 1000)), 3000);
    return () => clearInterval(timer);
  }
  let socket, timer, stopped = false, delay = 500;
  function connect() {
    if (stopped) return;
    const url = scopedURL("/ws/alerts");
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    socket = new WebSocket(url);
    socket.onopen = () => { delay = 500; onState(search.get("mode") === "replay" ? "replay" : "live"); };
    socket.onmessage = (event) => {
      try { onAlert(JSON.parse(event.data)); } catch (err) { console.warn("Invalid alert", err); }
    };
    socket.onclose = () => {
      if (stopped) return;
      onState("reconnecting");
      timer = setTimeout(connect, delay);
      delay = Math.min(delay * 2, 10000);
    };
    socket.onerror = () => socket.close();
  }
  connect();
  return () => { stopped = true; clearTimeout(timer); socket?.close(); };
}
