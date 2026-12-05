/*
=============================================================================
FILE: serving/dashboard/app.js
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Logic tương tác Dashboard `/ui`)

NÓ LÀM GÌ:
  Bộ não điều khiển trang giao diện giám sát bằng JavaScript thuần (vanilla JS):
    1. Tải danh sách cảnh báo (`/alerts`), danh sách hồ sơ (`/cases`) và trạng thái
       hệ thống (`/health`) ngay khi mở trang.
    2. Mở đường dây WebSocket `/ws/alerts` để nhận cảnh báo mới theo thời gian thực,
       tự động kết nối lại (auto-reconnect) với thời gian chờ tăng dần nếu rớt mạng.
    3. Khi người dùng bấm vào một cảnh báo hoặc case: gọi `/cases/{case_id}` (hoặc
       dự phòng `/symbols/{symbol}/features`), dựng bảng lý do (`reasons`) và vẽ
       biểu đồ đường giá + cột khối lượng + vạch đỏ thời điểm cảnh báo lên thẻ
       HTML5 `<canvas>`.
    4. Xử lý tra cứu rủi ro ví Ethereum (`/wallets/{address}/risk`) và vẽ sơ đồ
       mắt xích chuyển tiền (hop path) từ nguồn bẩn tới ví đích.
    5. Hiển thị bảng kiểm định chất lượng dữ liệu (`/dq/reports`).

VÌ SAO CẦN:
  Kết nối người điều tra với toàn bộ dữ liệu tầng Serving mà không cần cài Node.js
  hay công cụ đóng gói phức tạp — chỉ cần FastAPI chạy là giao diện chạy.

ĐẦU VÀO / ĐẦU RA:
  - Đầu vào : JSON từ các API REST và luồng tin nhắn WebSocket `/ws/alerts`.
  - Đầu ra  : cập nhật trực tiếp cây DOM và hình vẽ trên `<canvas>`.

CÁCH CHẠY:
  Được trình duyệt tự nạp từ thẻ `<script src="/ui/app.js"></script>`.

THUẬT NGỮ:
  - Auto-reconnect (tự kết nối lại): khi mạng chập chờn làm đứt WebSocket, trình
    duyệt tự hẹn giờ nối lại sau 1.5s, 3s, 6s... để màn hình trực ban không bị "đơ".
  - REST vs WebSocket: REST dùng để lấy lịch sử quá khứ và tra cứu theo yêu cầu;
    WebSocket dùng để nhận sự kiện mới vừa nổ ra mà không cần hỏi đi hỏi lại.
=============================================================================
*/

(function () {
  "use strict";

  const state = {
    alerts: [],
    cases: [],
    ws: null,
    reconnectDelayMs: 1500,
    pingTimer: null,
  };

  // -------------------- Tiện ích định dạng --------------------
  function escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function formatTs(iso) {
    if (!iso) return "—";
    try {
      const d = new Date(iso);
      if (Number.isNaN(d.getTime())) return String(iso);
      return d.toISOString().replace("T", " ").slice(0, 19) + " UTC";
    } catch (_e) {
      return String(iso);
    }
  }

  function shortAddr(addr) {
    const s = String(addr || "");
    if (s.length <= 14) return s;
    return s.slice(0, 8) + "…" + s.slice(-6);
  }

  function severityClass(sev, score) {
    const s = (sev || "").toLowerCase();
    if (s === "high" || Number(score) >= 0.8) return "sev-high";
    if (s === "medium" || Number(score) >= 0.5) return "sev-medium";
    return "sev-low";
  }

  // -------------------- Chuyển Tab --------------------
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const targetId = btn.getAttribute("data-tab");
      document.querySelectorAll(".tab-btn").forEach((b) => {
        b.classList.toggle("active", b === btn);
        b.setAttribute("aria-selected", b === btn ? "true" : "false");
      });
      document.querySelectorAll(".tab-panel").forEach((panel) => {
        panel.classList.toggle("active", panel.id === targetId);
      });
      if (targetId === "dq-tab") {
        loadDqReports();
      } else if (targetId === "market-tab") {
        loadMarketOverview();
      } else if (targetId === "eval-tab") {
        loadEvaluationReport();
      }
    });
  });

  // -------------------- Kiểm tra /health --------------------
  async function refreshHealth() {
    const healthBadge = document.getElementById("health-badge");
    const modelBadge = document.getElementById("model-badge");
    try {
      const res = await fetch("/health");
      const data = await res.json();
      if (data.status === "ok") {
        healthBadge.className = "pill pill-ok";
        healthBadge.textContent = "API: Sẵn sàng (Mongo + Redis OK)";
      } else {
        healthBadge.className = "pill pill-warn";
        healthBadge.textContent = `API: Chế độ dự phòng (${data.ws_mode || "degraded"})`;
      }
      modelBadge.textContent = data.current_model
        ? `Model: ${data.current_model}`
        : "Model: Rule-based MVP";
    } catch (_err) {
      healthBadge.className = "pill pill-bad";
      healthBadge.textContent = "API: Mất kết nối";
    }
  }

  // -------------------- Bảng Cảnh báo & Bộ lọc --------------------
  function getActiveFilters() {
    const symbol = document.getElementById("filter-symbol").value.trim().toUpperCase();
    const type = document.getElementById("filter-type").value.trim();
    const minRisk = parseFloat(document.getElementById("filter-risk").value || "0");
    return { symbol, type, minRisk };
  }

  function matchesFilter(alert) {
    const { symbol, type, minRisk } = getActiveFilters();
    if (symbol && !String(alert.symbol || "").toUpperCase().includes(symbol)) {
      return false;
    }
    if (type && alert.alert_type !== type) {
      return false;
    }
    if (Number(alert.risk_score || 0) < minRisk) {
      return false;
    }
    return true;
  }

  function renderKpis(visibleAlerts) {
    document.getElementById("kpi-total-alerts").textContent = String(visibleAlerts.length);
    const highCount = visibleAlerts.filter((a) => Number(a.risk_score) >= 0.8).length;
    document.getElementById("kpi-high-alerts").textContent = String(highCount);
    const openCasesCount = state.cases.filter((c) => String(c.status || "open").toLowerCase() === "open").length;
    document.getElementById("kpi-open-cases").textContent = String(openCasesCount);
    const latestWithLag = visibleAlerts.find((a) => a.event_to_alert_ms != null);
    document.getElementById("kpi-last-latency").textContent = latestWithLag
      ? `${(Number(latestWithLag.event_to_alert_ms) / 1000).toFixed(2)}s`
      : "—";
  }

  function renderAlerts(flashAlertId) {
    const tbody = document.getElementById("alerts-tbody");
    const filtered = state.alerts.filter(matchesFilter);
    renderKpis(filtered);

    if (!filtered.length) {
      tbody.innerHTML =
        '<tr><td colspan="6" class="empty-cell">Không có cảnh báo nào khớp bộ lọc hiện tại.</td></tr>';
      return;
    }

    tbody.innerHTML = filtered
      .map((a) => {
        const sevCls = severityClass(a.severity, a.risk_score);
        const topReason =
          Array.isArray(a.reasons) && a.reasons.length
            ? a.reasons[0].text || a.reasons[0].code
            : "—";
        const detectorLabel = a.model_version || a.detector_version || "rules-1.0";
        const flashCls = a.alert_id === flashAlertId ? "flash-new" : "";
        return `
          <tr class="clickable-row ${flashCls}" data-alert-id="${escapeHtml(a.alert_id)}" data-case-id="${escapeHtml(a.case_id || "")}">
            <td class="mono-small">${escapeHtml(formatTs(a.detected_at))}</td>
            <td><strong>${escapeHtml(a.symbol)}</strong><br><span class="muted">${escapeHtml(a.exchange)}</span></td>
            <td><code>${escapeHtml(a.alert_type)}</code></td>
            <td><span class="severity-badge ${sevCls}">${Number(a.risk_score).toFixed(2)}</span></td>
            <td>${escapeHtml(topReason)}</td>
            <td class="mono-small">${escapeHtml(detectorLabel)}</td>
          </tr>
        `;
      })
      .join("");

    tbody.querySelectorAll("tr.clickable-row").forEach((row) => {
      row.addEventListener("click", () => {
        const caseId = row.getAttribute("data-case-id");
        const alertId = row.getAttribute("data-alert-id");
        openInvestigation(caseId, alertId);
      });
    });
  }

  async function loadAlerts() {
    const { symbol, type, minRisk } = getActiveFilters();
    const params = new URLSearchParams({ limit: "100" });
    if (symbol) params.set("symbol", symbol);
    if (type) params.set("type", type);
    if (minRisk > 0) params.set("min_risk", String(minRisk));

    try {
      const res = await fetch(`/alerts?${params.toString()}`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      state.alerts = Array.isArray(data.items) ? data.items : [];
      renderAlerts(null);
    } catch (err) {
      document.getElementById("alerts-tbody").innerHTML =
        `<tr><td colspan="6" class="empty-cell">Chưa tải được danh sách cảnh báo (${escapeHtml(err.message)}).</td></tr>`;
    }
  }

  async function loadCases() {
    const container = document.getElementById("cases-list");
    try {
      const res = await fetch("/cases?limit=40");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      state.cases = Array.isArray(data.items) ? data.items : [];
      const openCount = state.cases.filter((c) => String(c.status || "open").toLowerCase() === "open").length;
      document.getElementById("kpi-open-cases").textContent = String(openCount);

      if (!state.cases.length) {
        container.innerHTML = '<p class="empty-cell">Chưa có hồ sơ vụ việc nào.</p>';
        return;
      }

      container.innerHTML = state.cases
        .map((c) => {
          const sevCls = severityClass(null, c.max_risk);
          const types = (c.types || []).join(" → ");
          return `
            <div class="case-item" data-case-id="${escapeHtml(c.case_id)}">
              <div class="case-item-top">
                <strong>${escapeHtml(c.symbol)} <span class="muted">(${escapeHtml(c.exchange)})</span></strong>
                <span class="severity-badge ${sevCls}">${Number(c.max_risk).toFixed(2)}</span>
              </div>
              <div class="mono-small muted">${escapeHtml(types)}</div>
              <div class="muted" style="font-size:11.5px;margin-top:4px">
                ${escapeHtml((c.alert_ids || []).length)} cảnh báo · ${escapeHtml(formatTs(c.last_alert_at))}
              </div>
            </div>
          `;
        })
        .join("");

      container.querySelectorAll(".case-item").forEach((el) => {
        el.addEventListener("click", () => {
          openInvestigation(el.getAttribute("data-case-id"), null);
        });
      });
    } catch (_err) {
      container.innerHTML = '<p class="empty-cell">Kho Cases tạm thời chưa phản hồi.</p>';
    }
  }

  // -------------------- WebSocket Auto-Reconnect --------------------
  function connectWebSocket() {
    const wsBadge = document.getElementById("ws-badge");
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/ws/alerts`;

    try {
      const ws = new WebSocket(wsUrl);
      state.ws = ws;

      ws.onopen = () => {
        state.reconnectDelayMs = 1500;
        wsBadge.className = "pill pill-ok";
        wsBadge.textContent = "WS: Đang nhận trực tiếp";
        if (state.pingTimer) clearInterval(state.pingTimer);
        state.pingTimer = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send("ping");
          }
        }, 20000);
      };

      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data);
          if (!msg || msg.type === "pong" || !msg.alert_id) return;
          const exists = state.alerts.some((a) => a.alert_id === msg.alert_id);
          if (!exists) {
            state.alerts.unshift(msg);
            if (state.alerts.length > 250) state.alerts.pop();
            renderAlerts(msg.alert_id);
            loadCases();
          }
        } catch (_e) {
          // Bỏ qua gói tin không phải JSON cảnh báo.
        }
      };

      ws.onclose = () => {
        if (state.pingTimer) clearInterval(state.pingTimer);
        wsBadge.className = "pill pill-warn";
        const waitSec = (state.reconnectDelayMs / 1000).toFixed(1);
        wsBadge.textContent = `WS: Mất kết nối (thử lại sau ${waitSec}s)`;
        setTimeout(connectWebSocket, state.reconnectDelayMs);
        state.reconnectDelayMs = Math.min(state.reconnectDelayMs * 1.8, 15000);
      };

      ws.onerror = () => {
        ws.close();
      };
    } catch (_err) {
      setTimeout(connectWebSocket, state.reconnectDelayMs);
    }
  }

  // -------------------- Modal Điều tra Case & Biểu đồ Canvas --------------------
  function drawCaseCanvas(features, alerts) {
    const canvas = document.getElementById("case-chart");
    const ctx = canvas.getContext("2d");
    const dpr = window.devicePixelRatio || 1;
    const cssW = canvas.clientWidth || 800;
    const cssH = canvas.clientHeight || 250;
    canvas.width = Math.floor(cssW * dpr);
    canvas.height = Math.floor(cssH * dpr);
    ctx.scale(dpr, dpr);

    ctx.clearRect(0, 0, cssW, cssH);
    const pad = { left: 58, right: 54, top: 20, bottom: 32 };
    const plotW = cssW - pad.left - pad.right;
    const plotH = cssH - pad.top - pad.bottom;

    if (!features || !features.length) {
      ctx.fillStyle = "#94a3b8";
      ctx.font = "13px system-ui, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(
        "Chưa có dữ liệu chuỗi nến quanh thời điểm này để vẽ biểu đồ.",
        cssW / 2,
        cssH / 2
      );
      return;
    }

    const prices = features.map((f) => Number(f.close ?? f.vwap ?? 0));
    const vols = features.map((f) => Number(f.volume_usd ?? 0));
    const minP = Math.min(...prices);
    const maxP = Math.max(...prices);
    const spanP = maxP - minP || Math.max(maxP * 0.05, 1e-8);
    const maxV = Math.max(...vols, 1);

    const xOf = (idx) =>
      features.length === 1
        ? pad.left + plotW / 2
        : pad.left + (idx / (features.length - 1)) * plotW;
    const yPrice = (p) => pad.top + plotH - ((p - minP) / spanP) * (plotH * 0.82) - plotH * 0.08;

    // Lưới ngang nhẹ
    ctx.strokeStyle = "rgba(148, 163, 184, 0.14)";
    ctx.lineWidth = 1;
    for (let i = 0; i <= 4; i++) {
      const y = pad.top + (i / 4) * plotH;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(pad.left + plotW, y);
      ctx.stroke();
    }

    // Cột khối lượng USD (chiếm tối đa 42% chiều cao đáy biểu đồ)
    const barW = Math.max(4, Math.min(22, plotW / Math.max(features.length * 1.6, 2)));
    ctx.fillStyle = "rgba(148, 163, 184, 0.35)";
    features.forEach((f, i) => {
      const h = (Number(f.volume_usd || 0) / maxV) * (plotH * 0.42);
      const x = xOf(i) - barW / 2;
      const y = pad.top + plotH - h;
      ctx.fillRect(x, y, barW, h);
    });

    // Vạch dọc đánh dấu các thời điểm phát cảnh báo trong case
    const alertTimes = (alerts || [])
      .map((a) => Date.parse(a.window_start || a.detected_at || ""))
      .filter((t) => !Number.isNaN(t));
    const featTimes = features.map((f) => Date.parse(f.window_start || ""));

    ctx.strokeStyle = "rgba(239, 68, 68, 0.85)";
    ctx.setLineDash([4, 4]);
    alertTimes.forEach((at) => {
      let bestIdx = 0;
      let bestDiff = Infinity;
      featTimes.forEach((ft, idx) => {
        const diff = Math.abs(ft - at);
        if (diff < bestDiff) {
          bestDiff = diff;
          bestIdx = idx;
        }
      });
      const ax = xOf(bestIdx);
      ctx.beginPath();
      ctx.moveTo(ax, pad.top);
      ctx.lineTo(ax, pad.top + plotH);
      ctx.stroke();
    });
    ctx.setLineDash([]);

    // Đường giá đóng cửa (Close)
    ctx.strokeStyle = "#38bdf8";
    ctx.lineWidth = 2.2;
    ctx.beginPath();
    prices.forEach((p, i) => {
      const x = xOf(i);
      const y = yPrice(p);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();

    // Chấm tròn trên đường giá
    ctx.fillStyle = "#38bdf8";
    prices.forEach((p, i) => {
      ctx.beginPath();
      ctx.arc(xOf(i), yPrice(p), 3, 0, Math.PI * 2);
      ctx.fill();
    });

    // Nhãn trục giá (trái) và trục thời gian (dưới)
    ctx.fillStyle = "#94a3b8";
    ctx.font = "11px Consolas, monospace";
    ctx.textAlign = "right";
    ctx.fillText(maxP.toPrecision(5), pad.left - 6, pad.top + 10);
    ctx.fillText(minP.toPrecision(5), pad.left - 6, pad.top + plotH);

    ctx.textAlign = "left";
    ctx.fillText(`Vol đỉnh: $${Math.round(maxV).toLocaleString()}`, pad.left + plotW + 4, pad.top + plotH);

    ctx.textAlign = "center";
    const firstLabel = String(features[0].window_start || "").slice(11, 16);
    const lastLabel = String(features[features.length - 1].window_start || "").slice(11, 16);
    ctx.fillText(firstLabel, xOf(0), cssH - 8);
    if (features.length > 1) {
      ctx.fillText(lastLabel, xOf(features.length - 1), cssH - 8);
    }
  }

  async function openInvestigation(caseId, fallbackAlertId) {
    const modal = document.getElementById("case-modal");
    modal.classList.remove("hidden");

    let caseObj = null;
    let caseAlerts = [];
    let features = [];

    try {
      if (caseId) {
        const res = await fetch(`/cases/${encodeURIComponent(caseId)}`);
        if (res.ok) {
          const detail = await res.json();
          caseObj = detail.case;
          caseAlerts = detail.alerts || [];
          features = detail.features || [];
        }
      }

      if (!caseObj && fallbackAlertId) {
        const aRes = await fetch(`/alerts/${encodeURIComponent(fallbackAlertId)}`);
        if (aRes.ok) {
          const single = await aRes.json();
          caseObj = {
            case_id: single.case_id || single.alert_id,
            exchange: single.exchange,
            symbol: single.symbol,
            status: "open",
            max_risk: single.risk_score,
            first_alert_at: single.detected_at,
            last_alert_at: single.detected_at,
            types: [single.alert_type],
          };
          caseAlerts = [single];
          const fRes = await fetch(
            `/symbols/${encodeURIComponent(single.symbol)}/features?exchange=${encodeURIComponent(single.exchange)}&limit=30`
          );
          if (fRes.ok) {
            const fData = await fRes.json();
            features = fData.items || [];
          }
        }
      }
    } catch (_err) {
      // Hiển thị thông báo lỗi nhẹ bên trong modal.
    }

    if (!caseObj) {
      document.getElementById("modal-title").textContent = "Không tải được chi tiết hồ sơ";
      return;
    }

    document.getElementById("modal-title").textContent =
      `${caseObj.symbol} (${caseObj.exchange}) · Mã Case: ${caseObj.case_id}`;

    const sevCls = severityClass(null, caseObj.max_risk);
    document.getElementById("modal-meta").innerHTML = `
      <span class="severity-badge ${sevCls}">Rủi ro đỉnh: ${Number(caseObj.max_risk).toFixed(2)}</span>
      <span class="pill pill-info">Trạng thái: ${escapeHtml(caseObj.status)}</span>
      <span class="pill pill-muted">Bắt đầu: ${escapeHtml(formatTs(caseObj.first_alert_at))}</span>
      <span class="pill pill-muted">Cập nhật: ${escapeHtml(formatTs(caseObj.last_alert_at))}</span>
    `;

    const actionsEl = document.getElementById("modal-actions");
    if (actionsEl) {
      actionsEl.innerHTML = `
        <button class="btn btn-ghost" data-case-status="investigating" type="button">Đánh dấu Đang điều tra</button>
        <button class="btn btn-ghost" data-case-status="closed" type="button">Đóng hồ sơ (Closed)</button>
      `;
      actionsEl.querySelectorAll("button[data-case-status]").forEach((btn) => {
        btn.addEventListener("click", async () => {
          const nextStatus = btn.getAttribute("data-case-status");
          try {
            const pRes = await fetch(`/cases/${encodeURIComponent(caseObj.case_id)}`, {
              method: "PATCH",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ status: nextStatus }),
            });
            if (pRes.ok) {
              caseObj.status = nextStatus;
              loadCases();
              openInvestigation(caseObj.case_id, fallbackAlertId);
            }
          } catch (_err) {
            // Bỏ qua nếu đang mở từ fallback alert chưa lưu case
          }
        });
      });
    }

    const featTbody = document.getElementById("modal-features-tbody");
    if (featTbody) {
      if (!features.length) {
        featTbody.innerHTML =
          '<tr><td colspan="7" class="empty-cell">Chưa có bảng chỉ số phút nào quanh vụ việc.</td></tr>';
      } else {
        featTbody.innerHTML = features
          .slice(-20)
          .map(
            (f) => `
            <tr>
              <td class="mono-small">${escapeHtml(formatTs(f.window_start))}</td>
              <td class="mono-small">$${Number(f.volume_usd || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })}</td>
              <td class="mono-small">${f.volume_z != null ? Number(f.volume_z).toFixed(2) : "—"}</td>
              <td class="mono-small">${f.price_change_pct != null ? Number(f.price_change_pct).toFixed(2) + "%" : "—"}</td>
              <td class="mono-small">${f.taker_buy_ratio != null ? (Number(f.taker_buy_ratio) * 100).toFixed(1) + "%" : "—"}</td>
              <td class="mono-small">${f.trade_count ?? "—"}</td>
              <td class="mono-small">${f.vwap != null ? Number(f.vwap).toPrecision(6) : "—"}</td>
            </tr>
          `
          )
          .join("");
      }
    }

    // Gộp tất cả reasons của các cảnh báo trong case
    const allReasons = [];
    caseAlerts.forEach((a) => {
      (a.reasons || []).forEach((r) => {
        allReasons.push({ ...r, alertType: a.alert_type });
      });
    });

    const reasonsTbody = document.getElementById("modal-reasons-tbody");
    if (!allReasons.length) {
      reasonsTbody.innerHTML =
        '<tr><td colspan="4" class="empty-cell">Không có lý do chi tiết.</td></tr>';
    } else {
      reasonsTbody.innerHTML = allReasons
        .map(
          (r) => `
          <tr>
            <td><code>${escapeHtml(r.code)}</code></td>
            <td class="mono-small">${escapeHtml(r.value ?? "—")}</td>
            <td class="mono-small">${escapeHtml(r.threshold ?? "—")}</td>
            <td>${escapeHtml(r.text)}</td>
          </tr>
        `
        )
        .join("");
    }

    const timeline = document.getElementById("modal-timeline");
    timeline.innerHTML = caseAlerts
      .map(
        (a) => `
        <div class="timeline-card">
          <div><strong>${escapeHtml(a.alert_type)}</strong> · Điểm <strong>${Number(a.risk_score).toFixed(2)}</strong></div>
          <div class="muted mono-small">${escapeHtml(formatTs(a.detected_at))}</div>
          <div class="muted">Nguồn: ${escapeHtml(a.model_version || a.detector_version || "rules-1.0")}</div>
        </div>
      `
      )
      .join("");

    requestAnimationFrame(() => drawCaseCanvas(features, caseAlerts));
  }

  document.getElementById("modal-close").addEventListener("click", () => {
    document.getElementById("case-modal").classList.add("hidden");
  });
  document.getElementById("case-modal").addEventListener("click", (ev) => {
    if (ev.target.id === "case-modal") {
      document.getElementById("case-modal").classList.add("hidden");
    }
  });

  // -------------------- Tab Tra cứu Ví Ethereum (O3) --------------------
  function renderHopPath(walletData) {
    const container = document.getElementById("wallet-hop-chain");
    const path = Array.isArray(walletData.path) ? walletData.path : [];

    if (walletData.status === "unknown" || (!path.length && !walletData.nearest_bad)) {
      container.innerHTML =
        '<span class="muted">Không phát hiện đường đi nào nối tới ví danh sách đen (OFAC / darklist) trong phạm vi đồ thị đã quét.</span>';
      return;
    }

    const nodes = path.length
      ? path
      : walletData.nearest_bad && walletData.nearest_bad !== walletData.address
        ? [walletData.nearest_bad, walletData.address]
        : [walletData.address];

    container.innerHTML = nodes
      .map((addr, idx) => {
        const isFirst = idx === 0;
        const isLast = idx === nodes.length - 1;
        let roleCls = "";
        let roleLabel = `Ví trung gian (Hop ${idx})`;
        if (isFirst && nodes.length > 1) {
          roleCls = "bad-origin";
          roleLabel = "Nguồn danh sách đen (OFAC/Darklist)";
        } else if (isFirst && nodes.length === 1) {
          roleCls = "bad-origin";
          roleLabel = "Trực tiếp nằm trong danh sách đen (Hop 0)";
        } else if (isLast) {
          roleCls = "target-wallet";
          roleLabel = `Ví đang tra cứu (Hop ${walletData.hops ?? idx})`;
        }
        const arrow = !isLast ? '<span class="hop-arrow">──▶</span>' : "";
        return `
          <div class="hop-node ${roleCls}" title="${escapeHtml(addr)}">
            <small>${escapeHtml(roleLabel)}</small>
            ${escapeHtml(shortAddr(addr))}
          </div>
          ${arrow}
        `;
      })
      .join("");
  }

  document.getElementById("wallet-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const rawAddr = document.getElementById("wallet-input").value.trim();
    const errBox = document.getElementById("wallet-error");
    const resBox = document.getElementById("wallet-result");
    errBox.classList.add("hidden");

    if (!rawAddr) return;
    try {
      const res = await fetch(`/wallets/${encodeURIComponent(rawAddr)}/risk`);
      const body = await res.json();
      if (!res.ok) {
        errBox.textContent = body.detail || `Lỗi kiểm tra ví (HTTP ${res.status})`;
        errBox.classList.remove("hidden");
        resBox.classList.add("hidden");
        return;
      }

      resBox.classList.remove("hidden");
      document.getElementById("wallet-addr-display").textContent = body.address;
      const scoreBadge = document.getElementById("wallet-score-badge");
      scoreBadge.className = `severity-badge ${severityClass(body.severity, body.score)}`;
      scoreBadge.textContent = `Điểm rủi ro: ${Number(body.score).toFixed(2)}`;

      const statusBadge = document.getElementById("wallet-status-badge");
      statusBadge.className = body.status === "unknown" ? "pill pill-muted" : "pill pill-info";
      statusBadge.textContent =
        body.status === "unknown" ? "Chưa có tiền án (unknown)" : `Đã chấm điểm (${body.severity})`;

      document.getElementById("wallet-hops").textContent =
        body.hops != null ? `${body.hops} bước chuyển` : "—";
      document.getElementById("wallet-nearest").textContent = body.nearest_bad || "—";
      document.getElementById("wallet-sources").textContent =
        Array.isArray(body.sources) && body.sources.length ? body.sources.join(", ") : "—";
      document.getElementById("wallet-updated").textContent = formatTs(body.updated_at);

      renderHopPath(body);
      loadWalletSubgraph(body.address);
    } catch (err) {
      errBox.textContent = `Không gọi được API tra cứu ví: ${err.message}`;
      errBox.classList.remove("hidden");
    }
  });

  // -------------------- Đồ thị điều tra ví (Output O4) --------------------
  let currentGraphNodes = [];

  async function loadWalletSubgraph(address) {
    const canvas = document.getElementById("wallet-graph-canvas");
    if (!canvas) return;
    try {
      const res = await fetch(`/wallets/${encodeURIComponent(address)}/subgraph?max_hops=2`);
      if (!res.ok) return;
      const sg = await res.json();
      drawWalletSubgraph(canvas, sg);
    } catch (_err) {
      // Bỏ qua nếu subgraph chưa sẵn sàng
    }
  }

  function drawWalletSubgraph(canvas, sg) {
    const ctx = canvas.getContext("2d");
    const w = canvas.width;
    const h = canvas.height;
    ctx.clearRect(0, 0, w, h);

    const nodes = Array.isArray(sg.nodes) ? sg.nodes : [];
    const edges = Array.isArray(sg.edges) ? sg.edges : [];
    if (!nodes.length) {
      ctx.fillStyle = "#94a3b8";
      ctx.font = "14px system-ui";
      ctx.fillText("Chưa có dữ liệu đồ thị quanh ví này.", 24, 48);
      currentGraphNodes = [];
      return;
    }

    const pos = {};
    const cx = w / 2;
    const cy = h / 2;
    const ring1 = nodes.filter((n) => n.hop_from_center === 1);
    const ring2 = nodes.filter((n) => n.hop_from_center >= 2);
    nodes.forEach((n) => {
      if (n.hop_from_center === 0 || n.address === sg.center) {
        pos[n.address] = { x: cx, y: cy };
      }
    });
    ring1.forEach((n, idx) => {
      const ang = (2 * Math.PI * idx) / Math.max(1, ring1.length);
      pos[n.address] = { x: cx + Math.cos(ang) * 145, y: cy + Math.sin(ang) * 95 };
    });
    ring2.forEach((n, idx) => {
      const ang = (2 * Math.PI * idx) / Math.max(1, ring2.length) + 0.35;
      pos[n.address] = { x: cx + Math.cos(ang) * 280, y: cy + Math.sin(ang) * 130 };
    });

    const maxUsd = Math.max(...edges.map((e) => Number(e.total_usd || 1)), 1);
    edges.forEach((e) => {
      const p1 = pos[e.src];
      const p2 = pos[e.dst];
      if (!p1 || !p2) return;
      const lw = 1.2 + 3.5 * (Number(e.total_usd || 0) / maxUsd);
      ctx.strokeStyle = "rgba(148, 163, 184, 0.55)";
      ctx.lineWidth = lw;
      ctx.beginPath();
      ctx.moveTo(p1.x, p1.y);
      ctx.lineTo(p2.x, p2.y);
      ctx.stroke();

      const mx = (p1.x + p2.x) / 2;
      const my = (p1.y + p2.y) / 2;
      ctx.fillStyle = "#cbd5e1";
      ctx.font = "10.5px Consolas, monospace";
      ctx.fillText(`$${Math.round(Number(e.total_usd || 0)).toLocaleString()}`, mx + 4, my - 4);
    });

    const roleColor = {
      bad_seed: "#ef4444",
      risky_hop: "#f59e0b",
      target: "#38bdf8",
      exchange: "#22c55e",
      neighbor: "#64748b",
    };

    currentGraphNodes = [];
    nodes.forEach((n) => {
      const p = pos[n.address];
      if (!p) return;
      const r = n.address === sg.center ? 20 : 14;
      ctx.fillStyle = roleColor[n.role] || "#64748b";
      ctx.beginPath();
      ctx.arc(p.x, p.y, r, 0, 2 * Math.PI);
      ctx.fill();
      ctx.strokeStyle = "#0f172a";
      ctx.lineWidth = 2;
      ctx.stroke();

      ctx.fillStyle = "#f1f5f9";
      ctx.font = "11px Consolas, monospace";
      ctx.textAlign = "center";
      ctx.fillText(shortAddr(n.address), p.x, p.y + r + 13);
      ctx.textAlign = "left";
      currentGraphNodes.push({ ...n, x: p.x, y: p.y, r });
    });
  }

  const walletGraphCanvas = document.getElementById("wallet-graph-canvas");
  if (walletGraphCanvas) {
    walletGraphCanvas.addEventListener("click", (ev) => {
      const rect = walletGraphCanvas.getBoundingClientRect();
      const sx = (ev.clientX - rect.left) * (walletGraphCanvas.width / rect.width);
      const sy = (ev.clientY - rect.top) * (walletGraphCanvas.height / rect.height);
      const hit = currentGraphNodes.find((n) => Math.hypot(n.x - sx, n.y - sy) <= n.r + 4);
      if (hit && hit.address) {
        document.getElementById("wallet-input").value = hit.address;
        document.getElementById("wallet-form").dispatchEvent(new Event("submit"));
      }
    });
  }

  // -------------------- Tab Thị trường & Liên sàn (O5) --------------------
  async function loadMarketOverview() {
    const heatEl = document.getElementById("market-heatmap");
    const anomTbody = document.getElementById("market-anomalies-tbody");
    const cvTbody = document.getElementById("cross-venue-tbody");
    try {
      const [mRes, cvRes] = await Promise.all([fetch("/market/overview"), fetch("/market/cross-venue")]);
      const mData = mRes.ok ? await mRes.json() : { top_anomalies: [] };
      const cvData = cvRes.ok ? await cvRes.json() : { items: [] };
      const anomalies = Array.isArray(mData.top_anomalies) ? mData.top_anomalies : [];

      if (heatEl) {
        heatEl.innerHTML = anomalies.length
          ? anomalies
              .slice(0, 12)
              .map((f) => {
                const vz = Number(f.volume_z || 0);
                const bg = vz >= 5 ? "var(--high-bg)" : vz >= 2 ? "var(--med-bg)" : "var(--low-bg)";
                return `
                  <div class="heatmap-cell" style="background:${bg}">
                    <strong>${escapeHtml(f.symbol)} (${escapeHtml(f.exchange)})</strong>
                    <span class="mono-small">Z=${vz.toFixed(2)} · $${Number(f.volume_usd || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })}</span>
                  </div>
                `;
              })
              .join("")
          : '<span class="muted">Chưa có dữ liệu heatmap gần đây.</span>';
      }

      if (anomTbody) {
        anomTbody.innerHTML = anomalies.length
          ? anomalies
              .map(
                (f) => `
                <tr>
                  <td>${escapeHtml(f.exchange)}</td>
                  <td><strong>${escapeHtml(f.symbol)}</strong></td>
                  <td class="mono-small">${escapeHtml(formatTs(f.window_start))}</td>
                  <td class="mono-small">$${Number(f.volume_usd || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })}</td>
                  <td class="mono-small">${Number(f.volume_z || 0).toFixed(2)}</td>
                  <td class="mono-small">${Number(f.price_change_pct || 0).toFixed(2)}%</td>
                  <td class="mono-small">${(Number(f.taker_buy_ratio || 0) * 100).toFixed(1)}%</td>
                </tr>
              `
              )
              .join("")
          : '<tr><td colspan="7" class="empty-cell">Chưa có bản ghi feature nào.</td></tr>';
      }

      const cvItems = Array.isArray(cvData.items) ? cvData.items : [];
      if (cvTbody) {
        cvTbody.innerHTML = cvItems.length
          ? cvItems
              .map((item) => {
                const chips = (item.venues || [])
                  .map(
                    (v) =>
                      `<span class="venue-chip">${escapeHtml(v.exchange)}: ${(Number(v.volume_share) * 100).toFixed(0)}% (${Number(v.price_change_pct).toFixed(1)}%)</span>`
                  )
                  .join("");
                return `
                  <tr>
                    <td><strong>${escapeHtml(item.base)}</strong></td>
                    <td class="mono-small">$${Number(item.total_volume_usd || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })}</td>
                    <td class="mono-small">${Number(item.price_change_spread_pct || 0).toFixed(2)} điểm %</td>
                    <td>${chips}</td>
                  </tr>
                `;
              })
              .join("")
          : '<tr><td colspan="4" class="empty-cell">Chưa có dữ liệu so sánh liên sàn.</td></tr>';
      }
    } catch (_err) {
      if (anomTbody) {
        anomTbody.innerHTML = '<tr><td colspan="7" class="empty-cell">Lỗi tải tổng quan thị trường.</td></tr>';
      }
    }
  }

  // -------------------- Tab Đánh giá Mô hình (O6) --------------------
  async function loadEvaluationReport() {
    const metaEl = document.getElementById("eval-meta");
    const tbody = document.getElementById("eval-tbody");
    try {
      const res = await fetch("/evaluation/report");
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const rep = await res.json();
      const rows = Array.isArray(rep.detectors) ? rep.detectors : [];
      if (metaEl) {
        metaEl.textContent = rows.length
          ? `Chế độ: ${rep.mode} · Số ngày đối chứng: ${rep.total_days} · Số vụ pump thật: ${rep.total_pumps} · Cập nhật: ${formatTs(rep.evaluated_at)}`
          : "Chưa có báo cáo đánh giá. Chạy `python -m ml.evaluation.evaluate_alerts --demo` để tạo.";
      }
      if (tbody) {
        tbody.innerHTML = rows.length
          ? rows
              .map(
                (r) => `
                <tr>
                  <td><strong>${escapeHtml(r.name)}</strong></td>
                  <td class="mono-small">${Number(r.recall || 0).toFixed(4)}</td>
                  <td class="mono-small">${Number(r.precision || 0).toFixed(4)}</td>
                  <td class="mono-small">${Number(r.f1 || 0).toFixed(4)}</td>
                  <td class="mono-small">${Number(r.precision_at_5 || 0).toFixed(4)}</td>
                  <td class="mono-small">${Number(r.precision_at_10 || 0).toFixed(4)}</td>
                  <td class="mono-small">${Number(r.detection_delay_median_s || 0).toFixed(1)}s</td>
                  <td class="mono-small">${Number(r.detection_delay_p95_s || 0).toFixed(1)}s</td>
                  <td class="mono-small">${Number(r.false_alerts_per_day || 0).toFixed(2)}</td>
                </tr>
              `
              )
              .join("")
          : '<tr><td colspan="9" class="empty-cell">Chưa có dữ liệu đánh giá.</td></tr>';
      }
    } catch (_err) {
      if (tbody) {
        tbody.innerHTML = '<tr><td colspan="9" class="empty-cell">Không tải được báo cáo đánh giá O6.</td></tr>';
      }
    }
  }

  // -------------------- Tab Chất lượng Dữ liệu (O7) --------------------
  async function loadDqReports() {
    const source = document.getElementById("dq-source").value.trim();
    const date = document.getElementById("dq-date").value.trim();
    const params = new URLSearchParams();
    if (source) params.set("source", source);
    if (date) params.set("date", date);

    const tbody = document.getElementById("dq-tbody");
    try {
      const res = await fetch(`/dq/reports?${params.toString()}`);
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      const items = Array.isArray(data.items) ? data.items : [];

      if (!items.length) {
        tbody.innerHTML =
          '<tr><td colspan="8" class="empty-cell">Chưa có báo cáo chất lượng dữ liệu nào trong MongoDB.</td></tr>';
        return;
      }

      tbody.innerHTML = items
        .map((r) => {
          const errWarn = Number(r.schema_error_pct) > 1.0 ? "sev-high" : "sev-low";
          return `
            <tr>
              <td class="mono-small">${escapeHtml(r.date)}</td>
              <td><strong>${escapeHtml(r.source)}</strong></td>
              <td class="mono-small">${Number(r.records || 0).toLocaleString()}</td>
              <td class="mono-small">${Number(r.dup_pct || 0).toFixed(2)}%</td>
              <td><span class="severity-badge ${errWarn}">${Number(r.schema_error_pct || 0).toFixed(2)}%</span></td>
              <td class="mono-small">${Number(r.gaps || 0)}</td>
              <td class="mono-small">${r.p95_lag_ms != null ? Number(r.p95_lag_ms).toFixed(0) : "—"}</td>
              <td class="mono-small">${Number(r.dlq_count || 0)}</td>
            </tr>
          `;
        })
        .join("");
    } catch (err) {
      tbody.innerHTML =
        `<tr><td colspan="8" class="empty-cell">Không tải được báo cáo DQ (${escapeHtml(err.message)}).</td></tr>`;
    }
  }

  // -------------------- Gắn sự kiện bộ lọc & Khởi động --------------------
  const riskSlider = document.getElementById("filter-risk");
  riskSlider.addEventListener("input", () => {
    document.getElementById("filter-risk-val").textContent = Number(riskSlider.value).toFixed(2);
    renderAlerts(null);
  });
  document.getElementById("filter-symbol").addEventListener("input", () => renderAlerts(null));
  document.getElementById("filter-type").addEventListener("change", () => loadAlerts());
  document.getElementById("btn-refresh-alerts").addEventListener("click", () => {
    loadAlerts();
    loadCases();
  });
  document.getElementById("btn-reset-filters").addEventListener("click", () => {
    document.getElementById("filter-symbol").value = "";
    document.getElementById("filter-type").value = "";
    riskSlider.value = "0";
    document.getElementById("filter-risk-val").textContent = "0.00";
    loadAlerts();
  });
  document.getElementById("btn-refresh-dq").addEventListener("click", loadDqReports);
  const btnRefreshMarket = document.getElementById("btn-refresh-market");
  if (btnRefreshMarket) btnRefreshMarket.addEventListener("click", loadMarketOverview);
  const btnRefreshEval = document.getElementById("btn-refresh-eval");
  if (btnRefreshEval) btnRefreshEval.addEventListener("click", loadEvaluationReport);

  // Khởi chạy lần đầu
  refreshHealth();
  setInterval(refreshHealth, 15000);
  loadAlerts();
  loadCases();
  connectWebSocket();
})();
