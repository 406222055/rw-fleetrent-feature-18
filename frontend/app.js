const state = {
  requests: [],
  vehicles: [],
  logs: [],
  overview: {},
  notifications: [],
  unreadCount: 0,
  status: "",
  currentUser: "",
  notifPollTimer: null,
  fullPollTimer: null,
  ws: null,
  wsReconnectTimer: null,
  wsBackoff: 1000,
  lastServerTime: 0,
  isRefreshing: false,
  selectedIDs: new Set(),
};

const statusText = {
  pending: "待审批",
  approved: "已审批",
  dispatched: "已派车",
  completed: "已完成",
  rejected: "已驳回",
};

const actionText = {
  created: "提交",
  approved: "审批通过",
  rejected: "驳回",
  dispatched: "派车",
  completed: "归还",
};

const changeTypeLabels = {
  approved: "已通过",
  rejected: "已驳回",
  dispatched: "已派车",
  completed: "已完成",
};

const metricsConfig = [
  ["totalRequests", "申请总数"],
  ["pending", "待审批"],
  ["approved", "待派车"],
  ["dispatched", "已派车"],
  ["completed", "已完成"],
  ["availableCars", "可用车辆"],
];

const requestForm = document.querySelector("#requestForm");
const requestList = document.querySelector("#requestList");
const vehicleList = document.querySelector("#vehicleList");
const auditList = document.querySelector("#auditList");
const metrics = document.querySelector("#metrics");
const statusFilter = document.querySelector("#statusFilter");
const toast = document.querySelector("#toast");
const notifBtn = document.querySelector("#notifBtn");
const notifBadge = document.querySelector("#notifBadge");
const notifPanel = document.querySelector("#notifPanel");
const notifListEl = document.querySelector("#notifList");
const markAllReadBtn = document.querySelector("#markAllRead");
const currentUserInput = document.querySelector("#currentUser");
const batchToolbar = document.querySelector("#batchToolbar");
const selectAllCheckbox = document.querySelector("#selectAll");
const selectedCountEl = document.querySelector("#selectedCount");
const clearSelectionBtn = document.querySelector("#clearSelection");

initDefaults();
bindEvents();
loadAll();

function initDefaults() {
  const start = new Date(Date.now() + 24 * 60 * 60 * 1000);
  start.setMinutes(0, 0, 0);
  const end = new Date(start.getTime() + 4 * 60 * 60 * 1000);
  requestForm.elements.startAt.value = toInputTime(start);
  requestForm.elements.endAt.value = toInputTime(end);

  const saved = localStorage.getItem("fleetrent.user");
  state.currentUser = saved || currentUserInput.value;
  currentUserInput.value = state.currentUser;
  requestForm.elements.requester.value = state.currentUser;

  startNotificationPolling();
  startAutoSync();
}

function bindEvents() {
  document.querySelector("#refreshBtn").addEventListener("click", loadAll);
  statusFilter.addEventListener("change", () => {
    state.status = statusFilter.value;
    loadRequests();
  });
  requestForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    const payload = Object.fromEntries(new FormData(requestForm).entries());
    await api("/api/requests", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    showToast("申请已提交");
    requestForm.reset();
    initDefaults();
    requestForm.elements.requester.value = state.currentUser;
    await loadAll();
  });

  currentUserInput.addEventListener("change", () => {
    const name = currentUserInput.value.trim();
    if (!name) {
      currentUserInput.value = state.currentUser;
      return;
    }
    state.currentUser = name;
    localStorage.setItem("fleetrent.user", name);
    requestForm.elements.requester.value = name;
    loadNotifications();
  });

  notifBtn.addEventListener("click", (e) => {
    e.stopPropagation();
    const isHidden = notifPanel.hasAttribute("hidden");
    if (isHidden) {
      notifPanel.removeAttribute("hidden");
      loadNotifications();
    } else {
      notifPanel.setAttribute("hidden", "");
    }
  });

  document.addEventListener("click", (e) => {
    if (!notifPanel.contains(e.target) && e.target !== notifBtn && !notifBtn.contains(e.target)) {
      notifPanel.setAttribute("hidden", "");
    }
  });

  markAllReadBtn.addEventListener("click", async () => {
    const unread = state.notifications.filter((n) => !n.read);
    for (const n of unread) {
      try {
        await api(`/api/notifications/${n.id}/read`, { method: "POST" });
      } catch (_) {}
    }
    await loadNotifications();
  });

  selectAllCheckbox.addEventListener("change", () => {
    if (selectAllCheckbox.checked) {
      state.requests.forEach((req) => state.selectedIDs.add(req.id));
    } else {
      state.selectedIDs.clear();
    }
    renderRequests();
    updateBatchToolbar();
  });

  clearSelectionBtn.addEventListener("click", () => {
    state.selectedIDs.clear();
    renderRequests();
    updateBatchToolbar();
  });

  document.querySelectorAll(".batch-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const action = btn.dataset.batchAction;
      runBatchAction(action);
    });
  });
}

async function loadAll() {
  await Promise.all([loadOverview(), loadRequests(), loadVehicles(), loadNotifications()]);
}

async function loadOverview() {
  state.overview = await api("/api/overview");
  renderMetrics();
}

async function loadRequests() {
  const suffix = state.status ? `?status=${encodeURIComponent(state.status)}` : "";
  const data = await api(`/api/requests${suffix}`);
  state.requests = data.requests;
  state.logs = data.logs;
  renderRequests();
  renderAudit();
}

async function loadVehicles() {
  const data = await api("/api/vehicles");
  state.vehicles = data.vehicles;
  renderVehicles();
}

async function loadNotifications() {
  if (!state.currentUser) return;
  const data = await api(
    `/api/notifications?account=${encodeURIComponent(state.currentUser)}`
  );
  state.notifications = data.notifications || [];
  state.unreadCount = data.unreadCount || 0;
  renderNotifications();
}

function startNotificationPolling() {
  if (state.notifPollTimer) clearInterval(state.notifPollTimer);
  state.notifPollTimer = setInterval(() => {
    loadNotifications().catch(() => {});
  }, 8000);
}

function startAutoSync() {
  startFullPolling();
  startWebSocket();
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) {
      safeLoadAll();
      if (state.ws && state.ws.readyState === WebSocket.CLOSED) {
        state.wsBackoff = 1000;
        startWebSocket();
      }
    }
  });
}

function startFullPolling() {
  if (state.fullPollTimer) clearInterval(state.fullPollTimer);
  state.fullPollTimer = setInterval(() => {
    if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
      safeLoadAll();
    }
  }, 5000);
}

function startWebSocket() {
  if (state.ws && (state.ws.readyState === WebSocket.OPEN || state.ws.readyState === WebSocket.CONNECTING)) {
    return;
  }
  if (state.wsReconnectTimer) {
    clearTimeout(state.wsReconnectTimer);
    state.wsReconnectTimer = null;
  }

  const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
  const wsUrl = `${proto}//${window.location.host}/ws`;

  try {
    state.ws = new WebSocket(wsUrl);
  } catch (e) {
    scheduleWSReconnect();
    return;
  }

  state.ws.onopen = () => {
    state.wsBackoff = 1000;
  };

  state.ws.onmessage = (event) => {
    let data;
    try {
      data = JSON.parse(event.data);
    } catch (_) {
      return;
    }
    if (data.type && data.type !== "ping") {
      safeLoadAll();
    }
  };

  state.ws.onerror = () => {
    try { state.ws.close(); } catch (_) {}
  };

  state.ws.onclose = () => {
    scheduleWSReconnect();
  };
}

function scheduleWSReconnect() {
  if (state.wsReconnectTimer) return;
  state.wsReconnectTimer = setTimeout(() => {
    state.wsReconnectTimer = null;
    state.wsBackoff = Math.min(state.wsBackoff * 2, 15000);
    startWebSocket();
  }, state.wsBackoff);
}

async function safeLoadAll() {
  if (state.isRefreshing) return;
  state.isRefreshing = true;
  try {
    await loadAll();
  } catch (_) {}
  state.isRefreshing = false;
}

function renderMetrics() {
  metrics.innerHTML = metricsConfig
    .map(([key, label]) => {
      const value = state.overview[key] ?? 0;
      return `<article class="metric"><span>${label}</span><strong>${value}</strong></article>`;
    })
    .join("");
}

function renderRequests() {
  if (!state.requests.length) {
    requestList.innerHTML = `<div class="empty">当前没有申请</div>`;
    updateBatchToolbar();
    return;
  }

  requestList.innerHTML = state.requests
    .map((request) => {
      const vehicle = state.vehicles.find((item) => item.id === request.vehicleId);
      const isSelected = state.selectedIDs.has(request.id);
      return `
        <article class="request-card ${isSelected ? "selected" : ""}" data-request-id="${escapeHTML(request.id)}">
          <div class="request-head">
            <div class="request-select">
              <input type="checkbox" class="request-checkbox" data-request-id="${escapeHTML(request.id)}" ${isSelected ? "checked" : ""} aria-label="选择申请 ${escapeHTML(request.id)}" />
            </div>
            <div class="request-title">
              <strong>${escapeHTML(request.destination)}</strong>
              <span>${escapeHTML(request.requester)} · ${escapeHTML(request.department)} · ${escapeHTML(request.phone)}</span>
            </div>
            <span class="status ${request.status}">${statusText[request.status]}</span>
          </div>
          <div class="request-meta">
            <span class="meta">车型：${escapeHTML(request.vehicleType)}</span>
            <span class="meta">事由：${escapeHTML(request.purpose)}</span>
            <span class="meta">开始：${formatTime(request.startAt)}</span>
            <span class="meta">结束：${formatTime(request.endAt)}</span>
            <span class="meta">车辆：${vehicle ? `${escapeHTML(vehicle.plateNo)} ${escapeHTML(vehicle.driver)}` : "未派车"}</span>
            <span class="meta">编号：${escapeHTML(request.id)}</span>
            ${request.rejectReason ? `<span class="meta">驳回原因：${escapeHTML(request.rejectReason)}</span>` : ""}
          </div>
          <div class="request-actions">
            ${request.status === "pending" ? actionButton(request.id, "approve", "通过", "approve") : ""}
            ${request.status === "pending" || request.status === "approved" ? actionButton(request.id, "reject", "驳回", "reject") : ""}
            ${request.status === "approved" ? dispatchControl(request) : ""}
            ${request.status === "dispatched" ? actionButton(request.id, "return", "归还", "complete") : ""}
          </div>
        </article>
      `;
    })
    .join("");

  requestList.querySelectorAll("[data-action]").forEach((button) => {
    button.addEventListener("click", (e) => {
      e.stopPropagation();
      runAction(button.dataset.requestId, button.dataset.action);
    });
  });

  requestList.querySelectorAll(".request-checkbox").forEach((checkbox) => {
    checkbox.addEventListener("change", (e) => {
      e.stopPropagation();
      const id = checkbox.dataset.requestId;
      if (checkbox.checked) {
        state.selectedIDs.add(id);
      } else {
        state.selectedIDs.delete(id);
      }
      updateBatchToolbar();
      const card = checkbox.closest(".request-card");
      if (card) {
        card.classList.toggle("selected", checkbox.checked);
      }
    });
  });

  updateBatchToolbar();
}

function updateBatchToolbar() {
  if (state.selectedIDs.size > 0) {
    batchToolbar.hidden = false;
    selectedCountEl.textContent = state.selectedIDs.size;
    const allSelected = state.requests.length > 0 && state.selectedIDs.size === state.requests.length;
    selectAllCheckbox.checked = allSelected;
    selectAllCheckbox.indeterminate = state.selectedIDs.size > 0 && state.selectedIDs.size < state.requests.length;
  } else {
    batchToolbar.hidden = true;
    selectAllCheckbox.checked = false;
    selectAllCheckbox.indeterminate = false;
  }
}

function actionButton(id, action, label, className) {
  return `<button class="action-btn ${className}" data-request-id="${id}" data-action="${action}">${label}</button>`;
}

function dispatchControl(request) {
  const options = state.vehicles
    .filter((vehicle) => vehicle.status === "available" && vehicle.type === request.vehicleType)
    .map((vehicle) => `<option value="${vehicle.id}">${escapeHTML(vehicle.plateNo)} · ${escapeHTML(vehicle.name)} · ${escapeHTML(vehicle.driver)}</option>`)
    .join("");
  if (!options) {
    return `<button class="action-btn" disabled>无可用${escapeHTML(request.vehicleType)}</button>`;
  }
  return `
    <select data-dispatch-for="${request.id}" aria-label="选择派车车辆">${options}</select>
    ${actionButton(request.id, "dispatch", "派车", "dispatch")}
  `;
}

async function runAction(requestId, action) {
  const payload = { actor: actorForAction(action), note: noteForAction(action) };
  if (action === "reject") {
    const reason = window.prompt("填写驳回原因", "时间或车辆资源暂不满足");
    if (!reason) return;
    payload.note = reason;
  }
  if (action === "dispatch") {
    const select = document.querySelector(`[data-dispatch-for="${requestId}"]`);
    payload.vehicleId = select?.value || "";
    payload.note = "按车型和时间完成派车";
  }

  await api(`/api/requests/${requestId}/${action}`, {
    method: "POST",
    body: JSON.stringify(payload),
  });
  showToast(actionDoneText(action));
  await loadAll();
}

async function runBatchAction(action) {
  if (state.selectedIDs.size === 0) {
    showToast("请先选择要操作的申请");
    return;
  }
  const count = state.selectedIDs.size;
  const confirmMsg = `确定要对 ${count} 条申请执行${actionDoneText(action)}操作吗？`;
  if (!window.confirm(confirmMsg)) return;

  const payload = {
    requestIds: Array.from(state.selectedIDs),
    action: action,
    actor: actorForAction(action),
    note: noteForAction(action),
  };

  if (action === "reject") {
    const reason = window.prompt("填写批量驳回原因", "时间或车辆资源暂不满足");
    if (!reason) return;
    payload.note = reason;
  }
  if (action === "dispatch") {
    const availableVehicles = state.vehicles.filter((v) => v.status === "available");
    if (availableVehicles.length === 0) {
      showToast("没有可用车辆，请先归还车辆");
      return;
    }
    const vehicleOptions = availableVehicles.map(
      (v) => `${v.plateNo} · ${v.name} · ${v.driver}`
    );
    const vehiclePrompt = `选择派车车辆（输入序号 1-${availableVehicles.length}）：\n${vehicleOptions.map((v, i) => `${i + 1}. ${v}`).join("\n")}`;
    const choice = window.prompt(vehiclePrompt, "1");
    const idx = parseInt(choice, 10) - 1;
    if (Number.isNaN(idx) || idx < 0 || idx >= availableVehicles.length) {
      showToast("选择无效");
      return;
    }
    payload.vehicleId = availableVehicles[idx].id;
    payload.note = "批量派车完成";
  }

  try {
    const result = await api("/api/requests/batch", {
      method: "POST",
      body: JSON.stringify(payload),
    });
    const failed = result.results.filter((r) => !r.success);
    state.selectedIDs.clear();
    await loadAll();

    if (failed.length > 0) {
      const failMsg = failed.map((f) => `${f.requestId}: ${f.error}`).join("\n");
      showToast(`成功 ${result.success} 条，失败 ${result.failed} 条\n${failMsg}`);
    } else {
      showToast(`批量操作完成：${result.success} 条全部成功`);
    }
  } catch (err) {
    console.error("批量操作失败:", err);
  }
}

function renderVehicles() {
  if (!state.vehicles.length) {
    vehicleList.innerHTML = `<div class="empty">暂无车辆</div>`;
    return;
  }

  vehicleList.innerHTML = state.vehicles
    .map((vehicle) => `
      <article class="vehicle-card">
        <div class="vehicle-row">
          <strong>${escapeHTML(vehicle.plateNo)}</strong>
          <span class="vehicle-state ${vehicle.status}">${vehicle.status === "available" ? "可用" : "占用"}</span>
        </div>
        <span>${escapeHTML(vehicle.name)} · ${escapeHTML(vehicle.type)} · ${vehicle.seats}座</span>
        <span>司机：${escapeHTML(vehicle.driver)} · 里程：${vehicle.mileage.toLocaleString()} km</span>
      </article>
    `)
    .join("");
}

function renderAudit() {
  const logs = [...state.logs].sort((a, b) => b.createdAt.localeCompare(a.createdAt)).slice(0, 18);
  if (!logs.length) {
    auditList.innerHTML = `<div class="empty">暂无记录</div>`;
    return;
  }

  auditList.innerHTML = logs
    .map((log) => `
      <article class="audit-item">
        <strong>${actionText[log.action] || log.action} · ${escapeHTML(log.actor)}</strong>
        <span>${escapeHTML(log.requestId)} · ${formatDateTime(log.createdAt)}</span>
        <span>${escapeHTML(log.note)}</span>
      </article>
    `)
    .join("");
}

function renderNotifications() {
  if (state.unreadCount > 0) {
    notifBadge.hidden = false;
    notifBadge.textContent = state.unreadCount > 99 ? "99+" : String(state.unreadCount);
  } else {
    notifBadge.hidden = true;
  }

  if (!state.notifications.length) {
    notifListEl.innerHTML = `<div class="notif-request">暂无状态变更通知</div>`;
    return;
  }

  notifListEl.innerHTML = state.notifications
    .slice(0, 20)
    .map((n) => `
      <article class="notif-item ${n.read ? "" : "unread"}" data-notif-id="${escapeHTML(n.id)}" data-request-id="${escapeHTML(n.requestId)}">
        <div class="notif-head">
          <span class="notif-title">${escapeHTML(n.title)}</span>
          <span class="notif-type ${escapeHTML(n.changeType)}">${changeTypeLabels[n.changeType] || n.changeType}</span>
        </div>
        <div class="notif-content">${escapeHTML(n.content)}</div>
        <div class="notif-meta">
          <span>${escapeHTML(n.requestId)}</span>
          <span>${formatDateTime(n.createdAt)}</span>
        </div>
      </article>
    `)
    .join("");

  notifListEl.querySelectorAll(".notif-item").forEach((item) => {
    item.addEventListener("click", async () => {
      const notifId = item.dataset.notifId;
      const requestId = item.dataset.requestId;
      await handleNotificationClick(notifId, requestId);
    });
  });
}

async function handleNotificationClick(notifId, requestId) {
  notifPanel.setAttribute("hidden", "");

  try {
    await api(`/api/notifications/${notifId}/read`, { method: "POST" });
  } catch (_) {}

  state.status = "";
  statusFilter.value = "";
  await loadRequests();
  await loadNotifications();

  const card = document.querySelector(`.request-card[data-request-id="${requestId}"]`);
  if (card) {
    card.scrollIntoView({ behavior: "smooth", block: "center" });
    card.style.outline = "3px solid var(--green)";
    card.style.outlineOffset = "2px";
    setTimeout(() => {
      card.style.outline = "";
      card.style.outlineOffset = "";
    }, 2500);
  }
}

async function api(path, options = {}) {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    showToast(data.error || "请求失败");
    throw new Error(data.error || "request failed");
  }
  return data;
}

function actorForAction(action) {
  return {
    approve: "车队主管",
    reject: "审批人",
    dispatch: "调度员",
    return: "调度员",
  }[action] || "系统";
}

function noteForAction(action) {
  return {
    approve: "确认申请信息后通过",
    reject: "申请不符合当前调度安排",
    dispatch: "完成车辆调度",
    return: "车辆已归还并释放",
  }[action] || "";
}

function actionDoneText(action) {
  return {
    approve: "已审批通过",
    reject: "已驳回",
    dispatch: "已派车",
    return: "已归还",
  }[action] || "操作完成";
}

function showToast(message) {
  toast.textContent = message;
  toast.classList.add("show");
  window.clearTimeout(showToast.timer);
  showToast.timer = window.setTimeout(() => toast.classList.remove("show"), 2200);
}

function toInputTime(date) {
  const pad = (value) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function formatTime(value) {
  return value.replace("T", " ");
}

function formatDateTime(value) {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return date.toLocaleString("zh-CN", { hour12: false });
}

function escapeHTML(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}
