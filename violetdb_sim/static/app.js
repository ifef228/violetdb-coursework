const form = document.querySelector("#config");
const byId = (id) => document.getElementById(id);
const field = (name) => form.elements.namedItem(name);
const number = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 0 });
const decimal = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 2 });
const threeDecimals = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 3 });
const clock = new Intl.NumberFormat("ru-RU", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const statuses = {
  idle: "Готов к запуску", running: "Прогон идёт", paused: "Пауза",
  finished: "Прогон завершён", stopped: "Прогон остановлен", error: "Ошибка прогона",
};
const resourceFields = [
  "net_latency_ms", "net_bandwidth_mib_s",
  "fsync_mean_ms", "disk_read_mean_ms", "disk_bandwidth_mib_s",
];
const editable = ["rate", "read_fraction", "shard_weights", ...resourceFields, "disk_queue_limit"];
const startOnly = ["gateway_channels", "duration_s", "seed"];
const loadOnlyElements = document.querySelectorAll("[data-load-only]");
const modeButtons = document.querySelectorAll("[data-run-mode]");
const demoButtons = document.querySelectorAll("[data-pair-request]");
const demoFocusKey = "violetdb.demoFocus";
const speedByMode = { pair: "0.001", load: "1" };
const draftControls = [...form.querySelectorAll("input[name], select[name]")];
const draftFields = Object.fromEntries(draftControls.map((input) => [input.name, input.value]));
const weightFields = ["weight_1", "weight_2", "weight_3"];
const canvas = byId("traffic-chart");
const plot = canvas.getContext("2d");
const colors = ["#b59fff", "#78d8bc", "#e6bd78"];
let latest = { state: "idle", config: null, snapshot: null };
let connected = false;
let busy = false;
let polling = false;
let commandVersion = 0;
let nodeId = 1;
let trafficMetric = "arrived";
let trafficShard = null;
let errorKind = null;
let viewMode = "pair";
let preferredMode = "pair";
let demoFocus = "read";
let demoFocusInitialized = false;
let preferencesReady = false;
let draftRunId = null;
let hasDiskLimitDraft = false;
let preferenceTimer = null;
let pendingPreferences = null;
let savingPreferences = false;
try {
  const savedFocus = localStorage.getItem(demoFocusKey);
  if (savedFocus === "read" || savedFocus === "write") {
    demoFocus = savedFocus;
    demoFocusInitialized = true;
  }
} catch {
  // The panel also works with browser storage disabled.
}

function preferenceStatus(state, text) {
  const status = byId("preferences-status");
  status.dataset.state = state;
  if (status.textContent !== text) status.textContent = text;
}

function validSpeed(speed) {
  return [...field("speed").options].some((option) => option.value === speed);
}

function restoreDraft(names = Object.keys(draftFields), paused = false) {
  for (const name of names) {
    if (paused && name === "disk_queue_limit" && !hasDiskLimitDraft) continue;
    field(name).value = draftFields[name];
  }
  if (!paused) field("speed").value = speedByMode[viewMode];
  showPreset();
}

async function loadPreferences() {
  try {
    const response = await fetch("/api/preferences", { cache: "no-store" });
    if (!response.ok) throw new Error("Ошибка загрузки настроек");
    const saved = await response.json();
    if (saved.mode === "pair" || saved.mode === "load") preferredMode = saved.mode;
    if (saved.demo_focus === "read" || saved.demo_focus === "write") {
      demoFocus = saved.demo_focus;
      demoFocusInitialized = true;
    }
    if (typeof saved.draft_run_id === "string") draftRunId = saved.draft_run_id;
    for (const input of draftControls) {
      const value = saved.fields?.[input.name];
      if (typeof value !== "string") continue;
      if (input.matches("select") && ![...input.options].some((option) => option.value === value)) continue;
      draftFields[input.name] = value;
      if (input.name === "disk_queue_limit") hasDiskLimitDraft = true;
    }
    for (const mode of ["pair", "load"]) {
      if (validSpeed(saved.speeds?.[mode])) speedByMode[mode] = saved.speeds[mode];
    }
    viewMode = preferredMode;
    restoreDraft();
    if (Object.keys(saved).length) preferenceStatus("saved", "Сохранено");
  } catch {
    preferenceStatus("error", "Не удалось загрузить настройки");
  }
}

function queuePreferenceSave(immediate = false) {
  const fields = { ...draftFields };
  if (!hasDiskLimitDraft) delete fields.disk_queue_limit;
  pendingPreferences = JSON.stringify({
    mode: preferredMode,
    demo_focus: demoFocus,
    fields,
    speeds: speedByMode,
    draft_run_id: draftRunId,
  });
  preferenceStatus("pending", "Сохранение…");
  clearTimeout(preferenceTimer);
  if (immediate) void flushPreferences();
  else preferenceTimer = setTimeout(flushPreferences, 250);
}

async function flushPreferences() {
  clearTimeout(preferenceTimer);
  preferenceTimer = null;
  if (savingPreferences || !pendingPreferences) return;
  const body = pendingPreferences;
  pendingPreferences = null;
  savingPreferences = true;
  try {
    const response = await fetch("/api/preferences", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body,
      keepalive: true,
    });
    if (!response.ok) throw new Error("Ошибка сохранения настроек");
    if (pendingPreferences === body) pendingPreferences = null;
    if (!pendingPreferences) preferenceStatus("saved", "Сохранено");
  } catch {
    if (!pendingPreferences || pendingPreferences === body) {
      pendingPreferences = body;
      preferenceStatus("error", "Не удалось сохранить");
    }
  } finally {
    savingPreferences = false;
    if (pendingPreferences && pendingPreferences !== body && preferenceTimer === null) void flushPreferences();
  }
}

function pauseEditableNames() {
  return viewMode === "pair"
    ? [...resourceFields, "speed"]
    : ["rate", "read_fraction", ...weightFields, ...resourceFields, "disk_queue_limit", "speed"];
}

function rememberDraft(names, immediate = false) {
  const speedChanged = names.includes("speed");
  if (viewMode === "load" && names.includes("disk_queue_limit")) hasDiskLimitDraft = true;
  if (latest.state === "paused" && draftRunId !== latest.run_id) {
    draftRunId = latest.run_id;
    const baseline = pauseEditableNames().filter((name) => name !== "disk_queue_limit" || hasDiskLimitDraft);
    names = [...new Set([...baseline, ...names])];
  }
  for (const name of names) draftFields[name] = field(name).value;
  if (speedChanged) speedByMode[viewMode] = field("speed").value;
  queuePreferenceSave(immediate);
}

function showError(message, kind = null) {
  byId("error").textContent = message;
  byId("error").hidden = !message;
  errorKind = message ? kind : null;
}

function whole(value) {
  return Number.isFinite(value) ? number.format(value) : "—";
}

function formattedDecimal(value) {
  return Number.isFinite(value) ? decimal.format(value) : "—";
}

function binarySize(bytes) {
  if (!Number.isFinite(bytes)) return "—";
  return bytes >= 1024 ** 2
    ? threeDecimals.format(bytes / 1024 ** 2) + " МиБ"
    : threeDecimals.format(bytes / 1024) + " КиБ";
}

function percent(value) {
  return Number.isFinite(value) ? formattedDecimal(value * 100) + "%" : "—";
}

function escapeHtml(value) {
  const entities = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
  return String(value ?? "").replace(/[&<>"']/g, (char) => entities[char]);
}

function operation(kind) {
  const labels = {
    fsync: "Запись WAL", flush: "Flush", compaction: "Compaction",
    read: "Чтение", disk_read: "Чтение", leader_fsync: "Запись WAL лидера", follower_fsync: "Запись WAL ведомой",
  };
  return escapeHtml(labels[kind] ?? kind);
}

function readWeights() {
  const weights = [1, 2, 3].map((shard) => field("weight_" + shard).valueAsNumber);
  const total = weights.reduce((sum, weight) => sum + weight, 0);
  return Number.isFinite(total) && total > 0 ? weights.map((weight) => weight / total) : null;
}

function showPreset() {
  const weights = readWeights();
  document.querySelectorAll("[data-weights]").forEach((button) => {
    const preset = button.dataset.weights.split(",").map(Number);
    const total = preset.reduce((sum, weight) => sum + weight, 0);
    const matches = weights && preset.every((weight, index) => Math.abs(weights[index] - weight / total) < 1e-8);
    button.setAttribute("aria-pressed", Boolean(matches));
  });
}

function fillForm(config, speed) {
  if (!config) return;
  const keys = viewMode === "pair" ? resourceFields : [...editable, ...startOnly];
  keys.forEach((key) => {
    if (key === "shard_weights") {
      config[key].forEach((weight, index) => {
        field("weight_" + (index + 1)).value = Number((weight * 100).toFixed(9));
      });
    } else if (key === "disk_queue_limit") {
      field(key).value = config[key] ?? "";
    } else {
      field(key).value = key === "read_fraction" ? Number((config[key] * 100).toFixed(9)) : config[key];
    }
  });
  if (speed != null) {
    field("speed").value = String(speed);
  }
  showPreset();
}

function isActive(state) {
  return state === "running" || state === "paused";
}

function runMode(data) {
  return data.config ? data.config.mode ?? "load" : null;
}

function isDraining(data) {
  return data.state === "paused" && data.snapshot?.time_s >= data.config?.duration_s;
}

function updateMode() {
  const pair = viewMode === "pair";
  document.body.dataset.runMode = viewMode;
  for (const element of loadOnlyElements) element.hidden = pair;
  byId("demo-route").hidden = !pair;
  byId("page-title").textContent = pair ? "Демонстрация READ и WRITE" : "Нагрузка на шарды";
  byId("start").textContent = pair ? "Запустить " + demoFocus.toUpperCase() : "Запустить";
  for (const button of demoButtons) {
    button.setAttribute("aria-pressed", button.dataset.pairRequest === demoFocus);
    button.disabled = !preferencesReady;
  }
  for (const button of modeButtons) {
    button.setAttribute("aria-pressed", button.dataset.runMode === viewMode);
    button.disabled = !preferencesReady || busy || isActive(latest.state);
  }
}

function updateControls() {
  const running = latest.state === "running";
  const paused = latest.state === "paused";
  const draining = isDraining(latest);
  const pair = viewMode === "pair";
  updateMode();
  byId("start").hidden = running || paused;
  byId("pause").hidden = !running;
  byId("resume").hidden = !paused;
  byId("stop").hidden = !running && !paused;
  for (const element of form.elements) {
    const setting = element.matches("input, select, [data-weights]");
    const startLocked = element.hasAttribute("data-start-only") && paused;
    element.disabled = busy || !connected || (pair && element.closest("[data-load-only]") !== null) || (setting && (
      running || startLocked || (draining && element.name !== "speed")
    ));
  }
  const hints = {
    running: pair
      ? "После прогона можно повторить маршрут каждого запроса по шагам."
      : "Поставьте прогон на паузу, чтобы изменить нагрузку, сеть или диск.",
    paused: draining
      ? (pair ? "Продолжите, чтобы обработать оставшиеся события." : "Входящий поток завершён. Продолжите обработку оставшихся запросов.")
      : "Правки вступят в силу при продолжении прогона.",
  };
  byId("edit-hint").textContent = hints[latest.state] ?? "Скорость управляет продвижением модельных часов.";
}

function renderSummary(snapshot) {
  const shards = snapshot?.shards ?? [];
  const sum = (key) => shards.reduce((total, shard) => total + (shard[key] ?? 0), 0);
  byId("incoming").textContent = whole(snapshot ? sum("in_rate") : null);
  byId("successful").textContent = whole(snapshot ? sum("success_rate") : null);
  byId("timeouts").textContent = whole(snapshot ? sum("timeouts") : null);
  const rejected = shards.length && shards.every((shard) => Number.isFinite(shard.overload_rejections))
    ? sum("overload_rejections") : null;
  byId("overload-rejections").textContent = whole(rejected);
  byId("gateway-queue").textContent = whole(snapshot?.gateway?.queued);
  const utilization = snapshot?.gateway?.utilization;
  byId("gateway-detail").textContent = Number.isFinite(utilization)
    ? "запросов · шлюз " + percent(utilization)
    : "запросов в ожидании";
  byId("gateway-metric").title = snapshot?.gateway ? resourceDetails(snapshot.gateway, "запросов") : "";
  byId("event-count").textContent = snapshot ? "Событий · " + whole(snapshot.event_count) : "";
  byId("shards").innerHTML = shards.map((shard) => {
    const id = Number(shard.id);
    const leader = Number(shard.leader);
    return `<tr><td><i class="shard-dot shard-${id}" aria-hidden="true"></i>S${id}</td>
      <td>N${leader}</td><td>${whole(shard.in_rate)}</td><td>${whole(shard.success_rate)}</td>
      <td>${formattedDecimal(shard.p95_read_ms)}</td><td>${formattedDecimal(shard.p95_write_ms)}</td>
      <td>${whole(shard.timeouts)}</td><td>${whole(shard.overload_rejections)}</td></tr>`;
  }).join("");
}

function resourceDetails(resource, queueUnit = "операций") {
  const { busy_channel_s: busy, capacity_channel_s: total } = resource;
  const channelTime = Number.isFinite(busy) && Number.isFinite(total)
    ? "Занято " + formattedDecimal(busy) + " из " + formattedDecimal(total) + " канал·с. "
    : "";
  return channelTime + "В очереди " + whole(resource.queued) + " " + queueUnit + ".";
}

function meter(label, resource, queueUnit) {
  const utilization = resource.utilization;
  const value = Number.isFinite(utilization) ? Math.max(0, Math.min(1, utilization)) : 0;
  const name = escapeHtml(label);
  const title = escapeHtml(label + " · " + percent(utilization) + ". " + resourceDetails(resource, queueUnit));
  const { busy_channel_s: busy, capacity_channel_s: available } = resource;
  const unit = resource.capacity === 1 ? "модельных с" : "канал·с";
  const duration = Number.isFinite(busy) && Number.isFinite(available)
    ? `<small class="resource-caption">Занято ${threeDecimals.format(busy)} из ${threeDecimals.format(available)} ${unit}</small>`
    : "";
  return `<div class="resource" title="${title}"><span class="resource-label">${name}</span>
    <span class="resource-value">${percent(utilization)}</span>
    <meter class="${value >= .9 ? "hot" : ""}" value="${value}" aria-label="${title}"></meter>${duration}</div>`;
}

function renderNodes(nodes) {
  if (!nodes.length) {
    byId("nodes").innerHTML = '<p class="muted empty">Загрузка CPU, диска и сети появится после старта.</p>';
    return;
  }
  byId("nodes").innerHTML = nodes.map((node) => {
    const network = node.network.map((link) =>
      meter("Сеть → узел " + Number(link.peer) + " · время передачи, %", link, "сообщений")
    );
    return `<div class="node"><h3>Узел ${Number(node.id)}</h3>${
      meter("CPU · занятость каналов, %", node.cpu)
    }${meter("Диск · время операций, %", node.disk)}${network.join("")}</div>`;
  }).join("");
}

function renderDisk(nodes) {
  const disk = nodes.find((node) => node.id === nodeId)?.disk;
  const target = byId("disk-status");
  target.hidden = !disk;
  if (!disk) {
    byId("replicas").innerHTML = '<tr><td class="table-empty" colspan="7">Запустите прогон, чтобы увидеть операции реплик.</td></tr>';
    return;
  }
  const current = disk.current;
  const replicaLabel = (shardId) => `Шард ${Number(shardId)} на узле ${nodeId}`;
  const active = current ? `${operation(current.kind)} · ${replicaLabel(current.shard_id)}` : "диск свободен";
  target.title = resourceDetails(disk);
  target.innerHTML = `Средняя загрузка <strong>${percent(disk.utilization)}</strong> ·
    В очереди <strong>${whole(disk.queued)} оп.</strong> · Сейчас <strong>${active}</strong>`;
  const kinds = ["fsync", "read", "flush", "compaction"];
  const threshold = binarySize(disk.memtable_threshold_bytes);
  byId("replicas").innerHTML = disk.replicas.map((replica) => {
    const id = replicaLabel(replica.shard_id);
    const state = `<small class="replica-state">
      <span>MemTable ${binarySize(replica.memtable_bytes)} / ${threshold}</span>
      <span>Заморожено для Flush · ${binarySize(replica.frozen_bytes)}</span>
      <span>Файлов L0 · ${whole(replica.l0_files)}</span>
    </small>`;
    return kinds.map((kind, index) => {
      const stats = replica.operations?.[kind] ?? {};
      const replicaCell = index === 0 ? `<td rowspan="${kinds.length}">${id}${state}</td>` : "";
      return `<tr>${replicaCell}<td class="disk-operation">${operation(kind)}</td>
        <td class="${stats.queued > 0 ? "disk-queued" : ""}">${whole(stats.queued)}</td>
        <td class="${stats.active > 0 ? "disk-active" : ""}">${whole(stats.active)}</td>
        <td>${whole(stats.completed)}</td><td>${formattedDecimal(stats.mean_wait_ms)}</td>
        <td>${formattedDecimal(stats.mean_service_ms)}</td></tr>`;
    }).join("");
  }).join("");
}

function trafficBounds(values, individual) {
  const min = Math.min(...values);
  const max = Math.max(...values);
  const margin = individual ? Math.max(1, (max - min) * .1) : 0;
  const floor = individual ? Math.max(0, min - margin) : 0;
  const ceiling = max + margin;
  const target = Math.max(1, (ceiling - floor) / 4);
  const magnitude = 10 ** Math.floor(Math.log10(target));
  const step = Math.ceil(target / magnitude) * magnitude;
  const lower = Math.floor(floor / step) * step;
  const upper = Math.max(lower + step, Math.ceil(ceiling / step) * step);
  return { min, max, lower, upper, step };
}

function plotTraffic() {
  const snapshot = viewMode === "load" && runMode(latest) === "load" ? latest.snapshot : null;
  const buckets = snapshot?.traffic_by_second;
  const shardIds = trafficShard === null ? [0, 1, 2] : [trafficShard];
  const axisUnits = trafficMetric === "successful" ? "Ответов/с" : "Запросов/с";
  const scale = trafficShard === null ? "Общий масштаб от нуля" : "Отдельный масштаб · шард " + (trafficShard + 1);
  byId("traffic-scale").textContent = scale;
  for (const item of document.querySelectorAll("[data-legend-shard]")) {
    item.hidden = !shardIds.includes(Number(item.dataset.legendShard));
  }
  const wrap = byId("chart-wrap");
  const width = wrap.clientWidth;
  const height = wrap.clientHeight;
  const ratio = window.devicePixelRatio || 1;
  const pixelWidth = Math.round(width * ratio);
  const pixelHeight = Math.round(height * ratio);
  if (canvas.width !== pixelWidth || canvas.height !== pixelHeight) {
    canvas.width = pixelWidth;
    canvas.height = pixelHeight;
  }
  plot.setTransform(ratio, 0, 0, ratio, 0, 0);
  plot.clearRect(0, 0, width, height);
  const empty = byId("chart-empty");
  const values = buckets?.flatMap((bucket) => shardIds.map((index) => bucket[trafficMetric]?.[index]))
    .filter(Number.isFinite) ?? [];
  empty.hidden = Boolean(values.length);
  if (!values.length) {
    let prompt = "Запустите прогон, чтобы увидеть значения за каждую модельную секунду.";
    if (snapshot && !buckets) prompt = "В этом прогоне нет посекундных данных. Запустите новый прогон.";
    else if (snapshot?.finished) prompt = "В прогоне нет ни одной полной модельной секунды.";
    else if (snapshot) prompt = "График появится после первой полной модельной секунды.";
    empty.textContent = prompt;
    canvas.setAttribute("aria-label", prompt);
    return;
  }
  if (width < 160) return;

  const { min, max, lower, upper, step } = trafficBounds(values, trafficShard !== null);
  if (trafficShard !== null) {
    byId("traffic-scale").textContent = scale + " · мин. " + whole(min) + ", макс. " + whole(max)
      + " " + axisUnits.toLowerCase();
  }
  canvas.setAttribute("aria-label", axisUnits + " за каждую полную модельную секунду. " + scale
    + ". По горизонтали — конец интервала в модельных секундах.");
  const top = 11;
  const bottom = height - 42;
  const xMin = buckets[0].second + 1;
  const xMax = buckets.at(-1).second + 1;
  plot.font = '11px -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif';
  plot.textBaseline = "middle";
  const left = Math.max(63, plot.measureText(whole(upper)).width + 26);
  const right = width - 18;
  const x = (time) => xMin === xMax ? (left + right) / 2 : left + (time - xMin) * (right - left) / (xMax - xMin);
  const y = (value) => bottom - (bottom - top) * (value - lower) / (upper - lower);

  for (let value = lower; value <= upper; value += step) {
    const at = y(value);
    plot.strokeStyle = "#333647";
    plot.lineWidth = 1;
    plot.beginPath();
    plot.moveTo(left, at);
    plot.lineTo(right, at);
    plot.stroke();
    plot.fillStyle = "#a6aabc";
    plot.textAlign = "right";
    plot.fillText(whole(value), left - 7, at);
  }

  plot.textAlign = "center";
  const ticks = Math.min(buckets.length - 1, width < 360 ? 2 : 4);
  for (let tick = 0; tick <= ticks; tick += 1) {
    const index = ticks ? Math.round((buckets.length - 1) * tick / ticks) : 0;
    const at = buckets[index].second + 1;
    plot.fillText(whole(at), Math.min(right, x(at)), bottom + 13);
  }
  plot.fillStyle = "#ced0e0";
  plot.fillText("Конец интервала, модельные с", (left + right) / 2, height - 9);
  plot.save();
  plot.translate(9, (top + bottom) / 2);
  plot.rotate(-Math.PI / 2);
  plot.fillText(axisUnits, 0, 0);
  plot.restore();

  for (const index of shardIds) {
    const color = colors[index];
    let previousSecond = -2;
    const points = [];
    plot.beginPath();
    plot.strokeStyle = color;
    plot.fillStyle = color;
    plot.lineWidth = 2;
    plot.lineJoin = "round";
    for (const bucket of buckets) {
      const value = bucket[trafficMetric]?.[index];
      if (!Number.isFinite(value)) continue;
      const point = [x(bucket.second + 1), y(value)];
      if (bucket.second === previousSecond + 1) plot.lineTo(...point);
      else plot.moveTo(...point);
      previousSecond = bucket.second;
      points.push(point);
    }
    plot.stroke();
    if (points.length) {
      const radius = points.length > 60 ? 1.35 : 2.5;
      plot.beginPath();
      for (const [pointX, pointY] of points) {
        plot.moveTo(pointX + radius, pointY);
        plot.arc(pointX, pointY, radius, 0, Math.PI * 2);
      }
      plot.fill();
    }
  }
}

function render(data, syncForm = false) {
  const nextRun = data.run_id !== latest.run_id;
  const nextState = data.state !== latest.state;
  const previousMode = viewMode;
  const wasActive = isActive(latest.state);
  const wasDraftPaused = latest.state === "paused" && draftRunId === latest.run_id;
  const active = isActive(data.state);
  const actualMode = runMode(data);
  if (connected && !demoFocusInitialized) {
    const existing = data.config?.demo_requests;
    if (actualMode === "pair" && (existing === "read" || existing === "write")) demoFocus = existing;
    demoFocusInitialized = true;
  }
  viewMode = active && actualMode ? actualMode : preferredMode;
  const showRun = actualMode === viewMode;
  latest = data;
  if (showRun && active && (syncForm || nextRun || nextState || previousMode !== viewMode)) {
    fillForm(data.config, data.speed);
    if (data.state === "paused" && draftRunId === data.run_id) restoreDraft(pauseEditableNames(), true);
  } else if (!active && (wasActive || previousMode !== viewMode)) {
    restoreDraft();
  }
  if (wasDraftPaused && (data.state !== "paused" || nextRun)) {
    draftRunId = null;
    queuePreferenceSave(true);
  }

  const statusLabel = byId("status-label");
  const state = showRun ? data.state : "idle";
  const statusText = statuses[state] ?? state;
  if (statusLabel.textContent !== statusText) statusLabel.textContent = statusText;
  statusLabel.dataset.state = state;
  const snapshot = showRun ? data.snapshot : null;
  const time = snapshot?.time_s ?? 0;
  byId("clock").textContent = viewMode === "pair" ? clock.format(time * 1000) + " мс" : clock.format(time) + " с";
  const config = showRun ? data.config : null;
  let profile = "";
  const demoRequests = config ? config.demo_requests ?? "both" : null;
  if (viewMode === "pair") {
    profile = demoRequests === "both" ? "READ и WRITE одновременно поступают в шард 1."
      : demoRequests ? demoRequests.toUpperCase() + " · шард 1" : "Шард 1";
  }
  else if (config) profile = `Каналов шлюза · ${config.gateway_channels} · ${whole(config.rate)} запросов/с`;
  byId("active-profile").textContent = profile;
  if (showRun && data.error) showError("Сбой симулятора. " + data.error, "server");
  else if (errorKind === "server") showError("");

  updateControls();
  const demo = viewMode === "pair";
  requestRouteView.update(
    demo ? snapshot?.request_routes ?? [] : [], demo && showRun ? data.run_id : undefined, demoFocus, demoRequests,
  );
  const deadline = snapshot?.client_deadline_ms ?? 2000;
  byId("client-deadline").textContent = "Дедлайн клиента · " + formattedDecimal(deadline) + " модельных мс";
  if (demo) return;
  routeLatencyView.update(snapshot);
  renderSummary(snapshot);
  const observation = snapshot?.observation;
  byId("resource-window").textContent = observation
    ? "Окно " + formattedDecimal(observation.start_s) + "–" + formattedDecimal(observation.end_s)
      + " с · учтено " + formattedDecimal(observation.elapsed_s) + " с"
    : "Модельное окно наблюдения";
  const nodes = snapshot?.nodes ?? [];
  renderNodes(nodes);
  renderDisk(nodes);
  byId("traffic-unit").textContent = snapshot?.finished
    ? "Вход, ответы и p95 в таблице относятся к интервалу наблюдения. Таймауты и отказы из-за перегрузки подсчитаны за прогон."
    : "Вход, ответы и p95 в таблице относятся к окну до 10 модельных секунд. Таймауты и отказы из-за перегрузки подсчитаны за прогон.";
  plotTraffic();
}

async function request(path, method = "GET", body) {
  const options = { method, cache: "no-store" };
  if (body !== undefined) {
    options.headers = { "Content-Type": "application/json" };
    options.body = JSON.stringify(body);
  }
  const response = await fetch("/api/run" + path, options);
  const result = await response.json();
  if (!response.ok) {
    const detail = Array.isArray(result.detail)
      ? result.detail.map((issue) => issue.msg).join(". ")
      : result.detail ?? result.error ?? response.statusText;
    throw new Error(detail || "Запрос не выполнен");
  }
  return result;
}

async function poll() {
  if (polling || busy) return;
  polling = true;
  const version = commandVersion;
  try {
    const data = await request("");
    if (version !== commandVersion) return;
    const reconnecting = !connected;
    connected = true;
    if (errorKind === "connection") showError("");
    render(data);
    if (reconnecting && pendingPreferences) void flushPreferences();
  } catch {
    if (version !== commandVersion) return;
    connected = false;
    showError("Связь с локальным сервером потеряна. Идёт повторное подключение.", "connection");
    updateControls();
  } finally {
    polling = false;
  }
}

async function command(run) {
  if (busy || !connected) return;
  busy = true;
  commandVersion += 1;
  showError("");
  updateControls();
  try {
    render(await run(), true);
  } catch (error) {
    showError(error.message, "command");
  } finally {
    busy = false;
    updateControls();
  }
}

function readForm(paused) {
  if (viewMode === "pair") {
    return Object.fromEntries(resourceFields.map((name) => [name, field(name).valueAsNumber]));
  }
  const weights = readWeights();
  if (!weights) {
    showError("Укажите положительный вес хотя бы для одного шарда.", "command");
    return null;
  }
  const config = {};
  for (const name of paused ? editable : [...editable, ...startOnly]) {
    if (name === "shard_weights") config[name] = weights;
    else if (name === "read_fraction") config[name] = field(name).valueAsNumber / 100;
    else if (name === "disk_queue_limit") config[name] = field(name).value === "" ? null : field(name).valueAsNumber;
    else config[name] = Number(field(name).value);
  }
  return config;
}

function changedFields(config, previous) {
  return Object.fromEntries(Object.entries(config).filter(([key, value]) => {
    const old = previous[key];
    if (key === "disk_queue_limit") return value !== (old ?? null);
    return Array.isArray(value)
      ? value.some((part, index) => Math.abs(part - old[index]) > 1e-8)
      : Math.abs(value - old) > 1e-8;
  }));
}

form.addEventListener("submit", (event) => {
  event.preventDefault();
  const paused = latest.state === "paused";
  if (latest.state === "running") return;
  const draining = isDraining(latest);
  const config = draining ? {} : readForm(paused);
  if (!config) return;
  const speed = field("speed").value === "max" ? "max" : Number(field("speed").value);
  const mode = viewMode;
  const requestType = demoFocus;
  if (paused) void flushPreferences();
  else rememberDraft(Object.keys(draftFields), true);
  command(async () => {
    if (!paused) {
      const demo = mode === "pair" ? { demo_requests: requestType } : {};
      return request("", "POST", { ...config, ...demo, speed, mode });
    }
    const patch = latest.config ? changedFields(config, latest.config) : config;
    if (Object.keys(patch).length) {
      render(await request("/parameters", "PATCH", patch));
    }
    return request("/resume", "POST", { speed });
  });
});

byId("pause").addEventListener("click", () => command(() => request("/pause", "POST")));
byId("stop").addEventListener("click", () => {
  void flushPreferences();
  command(() => request("/stop", "POST"));
});
for (const button of demoButtons) {
  button.addEventListener("click", () => {
    if (viewMode !== "pair") return;
    const focus = button.dataset.pairRequest;
    demoFocusInitialized = true;
    try {
      localStorage.setItem(demoFocusKey, focus);
    } catch {
      // The selected route still applies to the current page.
    }
    if (focus === demoFocus) return;
    demoFocus = focus;
    queuePreferenceSave(true);
    render(latest);
  });
}
for (const button of modeButtons) {
  button.addEventListener("click", () => {
    const mode = button.dataset.runMode;
    if (mode === viewMode || busy || isActive(latest.state)) return;
    preferredMode = mode;
    queuePreferenceSave(true);
    showError("");
    render(latest);
  });
}
document.querySelectorAll("[data-weights]").forEach((button) => {
  button.addEventListener("click", () => {
    button.dataset.weights.split(",").forEach((weight, index) => {
      field("weight_" + (index + 1)).value = weight;
    });
    showPreset();
    rememberDraft(weightFields, true);
  });
});
function recordInput(event, immediate) {
  const name = event.target.name;
  if (!Object.hasOwn(draftFields, name)) return;
  if (weightFields.includes(name)) showPreset();
  rememberDraft([name], immediate);
}
form.addEventListener("input", (event) => recordInput(event, false));
form.addEventListener("change", (event) => recordInput(event, true));
document.querySelectorAll("[data-node]").forEach((button) => {
  button.addEventListener("click", () => {
    nodeId = Number(button.dataset.node);
    document.querySelectorAll("[data-node]").forEach((choice) => {
      choice.setAttribute("aria-pressed", choice === button);
    });
    renderDisk(latest.snapshot?.nodes ?? []);
  });
});
document.querySelectorAll("[data-metric]").forEach((button) => {
  button.addEventListener("click", () => {
    trafficMetric = button.dataset.metric;
    document.querySelectorAll("[data-metric]").forEach((choice) => {
      choice.setAttribute("aria-pressed", choice === button);
    });
    plotTraffic();
  });
});
document.querySelectorAll("[data-traffic-shard]").forEach((button) => {
  button.addEventListener("click", () => {
    const shard = button.dataset.trafficShard;
    trafficShard = shard === "all" ? null : Number(shard);
    document.querySelectorAll("[data-traffic-shard]").forEach((choice) => {
      choice.setAttribute("aria-pressed", choice === button);
    });
    plotTraffic();
  });
});
new ResizeObserver(plotTraffic).observe(byId("chart-wrap"));
showPreset();
updateControls();
document.addEventListener("visibilitychange", () => {
  if (document.hidden) void flushPreferences();
});
window.addEventListener("pagehide", () => void flushPreferences());
void loadPreferences().then(() => {
  preferencesReady = true;
  render(latest);
  void poll();
  setInterval(poll, 250);
});
