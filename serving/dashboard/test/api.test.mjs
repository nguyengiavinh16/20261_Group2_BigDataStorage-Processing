import test from "node:test";
import assert from "node:assert/strict";
import { scopedURL, ApiError } from "../api.js";

test("replay mode and run survive REST pagination and WS selection", () => {
  const params = new URLSearchParams("mode=replay&replay_run_id=run-42");
  const url = scopedURL("/alerts?cursor=abc&limit=10", "http://localhost:8000", params);
  assert.equal(url.searchParams.get("cursor"), "abc");
  assert.equal(url.searchParams.get("mode"), "replay");
  assert.equal(url.searchParams.get("replay_run_id"), "run-42");
  assert.equal(scopedURL("/ws/alerts", url.origin, params).searchParams.get("replay_run_id"), "run-42");
  assert.equal(new ApiError(404, "missing").status, 404);
});
