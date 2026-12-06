const requestRouteView = (() => {
  const find = (id) => document.getElementById(id);
  const map = find("route-map");
  const canvas = find("route-connections");
  const pen = canvas.getContext("2d");
  const eventList = find("route-events");
  const replay = find("route-replay");
  const follow = find("route-follow");
  const timeFormat = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 3 });
  const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
  const actorElements = [...map.querySelectorAll(".route-actor")];
  const stages = {
    arrival: "Поступление",
    gateway_wait: "Очередь шлюза",
    gateway_start: "Шлюз начал обработку",
    gateway_done: "Шлюз выбрал лидера",
    leader_cpu: "Обработка на лидере",
    read_probe: "Отправка проверки лидера",
    read_probe_deliver: "Проверка доставлена",
    read_ack_send: "Отправка ответа на проверку",
    read_ack: "Ответ на проверку",
    read_barrier: "Большинство подтвердило лидера",
    read_memory: "Чтение из памяти",
    disk_wait: "Очередь диска",
    disk_started: "Диск начал операцию",
    disk_done: "Диск завершил операцию",
    wal_saved: "WAL сохранён",
    replication_send: "Отправка записи ведомой",
    replication_deliver: "Запись доставлена ведомой",
    ack_send: "Отправка ACK лидеру",
    ack: "ACK пришёл лидеру",
    commit: "Запись зафиксирована",
    apply: "Запись применена",
    success: "Клиент получил ответ",
    timeout: "Клиентский таймаут",
    overloaded: "Отказ из-за перегрузки диска",
    client_overloaded: "Отказ из-за перегрузки диска",
  };
  const details = {
    read: "чтение",
    fsync: "запись WAL",
    already_committed: "после commit",
    already_confirmed: "после кворума",
    late: "после таймаута",
  };
  const networkDepartures = {
    replication_deliver: "replication_send", read_probe_deliver: "read_probe",
    ack: "ack_send", read_ack: "read_ack_send",
  };
  const networkSends = new Set(Object.values(networkDepartures));
  const localLinks = {
    arrival: "Поступление", gateway_done: "Маршрутизация", success: "Ответ клиенту", overloaded: "Ответ об отказе",
  };
  let selected = null;
  let runId;
  let preferredFocus = "read";
  let cursor = 0;
  let mode = "follow";
  let playTimer;
  let frame;
  let lastEventList;
  let lastUpdate;
  let previousEventButton;
  let currentMotion;
  let currentTransit;

  function textTime(seconds) {
    return timeFormat.format(Math.max(0, seconds) * 1000) + " мс";
  }

  function actorName(id) {
    if (id === "client") return "Клиент";
    if (id === "gateway") return "Шлюз";
    if (/^N[1-3]$/.test(id)) return "Узел " + id[1];
    return id ?? "";
  }

  function eventName(event) {
    const label = stages[event.stage] ?? event.stage;
    return details[event.detail] ? label + " · " + details[event.detail] : label;
  }

  function movement(event) {
    const start = actorName(event.from_id);
    const end = actorName(event.to_id);
    return start && end && start !== end ? start + " → " + end : end || start;
  }

  function transitLabel(events, index) {
    const arrival = events[index];
    const departureStage = networkDepartures[arrival.stage];
    if (!departureStage) return "";
    for (let previous = index - 1; previous >= 0; previous -= 1) {
      const send = events[previous];
      if (send.stage === departureStage && send.from_id === arrival.from_id && send.to_id === arrival.to_id) {
        return textTime(arrival.time_s - send.time_s);
      }
    }
    return "";
  }

  function describeLink(event, transit) {
    const description = transit ? "сеть " + transit
      : localLinks[event.stage] ?? (networkSends.has(event.stage) ? "передача началась" : "");
    return [movement(event), description].filter(Boolean).join(" · ");
  }

  function waitTimes(events) {
    const queuedAt = new Map();
    const waits = [];
    let gatewayQueued;
    let gatewayStarted;
    for (const event of events) {
      if (event.stage === "gateway_wait") gatewayQueued = event.time_s;
      if (event.stage === "gateway_start") gatewayStarted = event.time_s;
      if (event.stage === "disk_wait") queuedAt.set(event.to_id, event.time_s);
      if (event.stage === "disk_started") {
        waits.push(event.time_s - (queuedAt.get(event.to_id) ?? event.time_s));
        queuedAt.delete(event.to_id);
      }
    }
    const gateway = gatewayStarted !== undefined
      ? "Шлюз жд. " + textTime(gatewayStarted - (gatewayQueued ?? gatewayStarted))
      : gatewayQueued !== undefined ? "В очереди шлюза" : "";
    const disk = queuedAt.size
      ? "В очереди диска: " + [...queuedAt.keys()].join(", ")
      : waits.length ? "Диски жд. Σ " + textTime(waits.reduce((sum, value) => sum + value, 0)) : "";
    return [gateway, disk].filter(Boolean).join(" · ");
  }

  function renderOutcome(events) {
    const overloaded = events.some((event) => event.stage === "overloaded" || event.stage === "client_overloaded");
    const timeout = events.find((event) => event.stage === "timeout");
    const success = events.find((event) => event.stage === "success");
    const commit = events.find((event) => event.stage === "commit");
    const outcome = overloaded ? "Отказ · перегрузка диска"
      : timeout ? (timeout.detail === "unknown" ? "Таймаут · исход неизвестен" : "Таймаут")
      : success ? "Ответ получен" : "Ожидает ответа";
    find("route-outcome").textContent = outcome;
    find("route-outcome").dataset.outcome = overloaded ? "overloaded" : timeout ? "timeout" : success ? "success" : "pending";
    find("route-durability").textContent = commit
      ? (timeout && events.indexOf(commit) > events.indexOf(timeout) ? "Commit после таймаута" : "Кворум подтвердил запись")
      : "";
  }

  function renderActors(route, event) {
    const leader = "N" + route.leader;
    const followerIds = ["N1", "N2", "N3"].filter((id) => id !== leader);
    actorElements.forEach((actor) => {
      const role = actor.dataset.role;
      if (role) {
        const id = role === "leader" ? leader : followerIds[role === "follower-one" ? 0 : 1];
        actor.dataset.actor = id;
        actor.querySelector("span").textContent = actorName(id);
      }
      actor.classList.toggle("route-actor-active", [event.from_id, event.to_id].includes(actor.dataset.actor));
    });
    map.setAttribute("aria-label", "Схема маршрута. " + eventName(event) + ". " + movement(event));
  }

  function actorPosition(id, box) {
    const actor = actorElements.find((element) => element.dataset.actor === id);
    if (!actor) return null;
    const bounds = actor.getBoundingClientRect();
    return { x: bounds.x - box.x + bounds.width / 2, y: bounds.y - box.y + bounds.height / 2,
      halfWidth: bounds.width / 2 };
  }

  function drawLink(from, to, progress, active, caption) {
    if (!from || !to || from.x === to.x) return;
    const direction = Math.sign(to.x - from.x);
    const startX = from.x + direction * (from.halfWidth + 3);
    const endX = to.x - direction * (to.halfWidth + 4);
    const space = Math.abs(endX - startX);
    const longLink = space > map.clientWidth * .26;
    const bend = longLink ? Math.max(8, Math.min(from.y, to.y) - 58) : null;
    const middle = (startX + endX) / 2;
    const curve = [
      [startX, from.y], [longLink ? startX : middle, bend ?? from.y],
      [longLink ? endX : middle, bend ?? to.y], [endX, to.y],
    ];

    pen.beginPath();
    pen.moveTo(...curve[0]);
    pen.bezierCurveTo(...curve[1], ...curve[2], ...curve[3]);
    pen.strokeStyle = active ? "#b59fff" : "#555165";
    pen.lineWidth = active ? 2.4 : 1.2;
    pen.setLineDash(active ? [] : [3, 4]);
    pen.stroke();
    if (!active) return;
    pen.beginPath();
    pen.moveTo(endX - direction * 5, to.y - 3);
    pen.lineTo(endX, to.y);
    pen.lineTo(endX - direction * 5, to.y + 3);
    pen.stroke();

    const complement = 1 - progress;
    const factors = [complement ** 3, 3 * complement ** 2 * progress, 3 * complement * progress ** 2, progress ** 3];
    const point = [0, 1].map((axis) => curve.reduce((sum, xy, i) => sum + xy[axis] * factors[i], 0));
    pen.beginPath();
    pen.arc(...point, 3.5, 0, 2 * Math.PI);
    pen.fillStyle = "#dacfff";
    pen.fill();

    if (caption && map.clientWidth >= 490) {
      const labelY = (curve[0][1] + 3 * curve[1][1] + 3 * curve[2][1] + curve[3][1]) / 8 - 12;
      pen.font = '600 10px -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif';
      const halfWidth = pen.measureText(caption).width / 2 + 4;
      pen.fillStyle = "#252036";
      pen.fillRect(middle - halfWidth, labelY - 7, halfWidth * 2, 14);
      pen.textAlign = "center";
      pen.textBaseline = "middle";
      pen.fillStyle = "#f1e8ff";
      pen.fillText(caption, middle, labelY);
    }
  }

  function drawDiagram(progress = 1) {
    if (!selected || !currentMotion) return;
    const box = map.getBoundingClientRect();
    const ratio = devicePixelRatio || 1;
    const width = Math.round(box.width * ratio);
    const height = Math.round(box.height * ratio);
    if (canvas.width !== width || canvas.height !== height) {
      canvas.width = width;
      canvas.height = height;
    }
    pen.setTransform(ratio, 0, 0, ratio, 0, 0);
    pen.clearRect(0, 0, box.width, box.height);
    const position = (id) => actorPosition(id, box);
    const leader = "N" + selected.leader;
    drawLink(position("client"), position("gateway"), 1, false);
    drawLink(position("gateway"), position(leader), 1, false);
    for (const follower of ["N1", "N2", "N3"].filter((id) => id !== leader)) {
      drawLink(position(leader), position(follower), 1, false);
    }
    if (currentMotion.from_id !== currentMotion.to_id) {
      drawLink(position(currentMotion.from_id), position(currentMotion.to_id), progress, true, currentTransit);
    }
  }

  function animateDiagram(event, transit) {
    cancelAnimationFrame(frame);
    currentMotion = event;
    currentTransit = transit;
    if (reducedMotion.matches || event.from_id === event.to_id || !event.from_id || !event.to_id) {
      drawDiagram();
      return;
    }
    const start = performance.now();
    const animate = (time) => {
      const progress = Math.min(1, Math.max(0, (time - start) / 450));
      drawDiagram(progress);
      if (progress < 1) frame = requestAnimationFrame(animate);
    };
    frame = requestAnimationFrame(animate);
  }

  function renderEventList(route) {
    const signature = route.id + "/" + route.events.length;
    if (signature === lastEventList) return;
    const oldScroll = eventList.scrollTop;
    const items = route.events.map((event, index) => {
      const item = document.createElement("li");
      const button = document.createElement("button");
      const offset = document.createElement("span");
      const label = document.createElement("strong");
      const journey = document.createElement("span");
      button.type = "button";
      button.dataset.eventIndex = index;
      offset.className = "route-time";
      offset.textContent = "+" + textTime(event.time_s - route.created_s);
      label.textContent = eventName(event);
      journey.className = "route-journey";
      const transit = transitLabel(route.events, index);
      journey.textContent = transit ? movement(event) + " · " + transit : movement(event);
      journey.title = describeLink(event, transit);
      button.append(offset, label, journey);
      item.append(button);
      return item;
    });
    eventList.replaceChildren(...items);
    eventList.scrollTop = oldScroll;
    previousEventButton = null;
    lastEventList = signature;
  }

  function markActiveEvent() {
    const active = eventList.children[cursor]?.firstElementChild;
    if (previousEventButton === active) return;
    previousEventButton?.removeAttribute("aria-current");
    active?.setAttribute("aria-current", "step");
    if (active) {
      const delta = active.getBoundingClientRect().top - eventList.getBoundingClientRect().top;
      if (delta < 0) eventList.scrollTop += delta;
      else if (delta + active.offsetHeight > eventList.clientHeight) {
        eventList.scrollTop += delta + active.offsetHeight - eventList.clientHeight;
      }
    }
    previousEventButton = active;
  }

  function render() {
    if (!selected) return;
    const events = selected.events;
    const key = [selected.id, events.length, cursor, mode].join("/");
    if (key === lastUpdate) return;
    lastUpdate = key;
    const event = events[cursor];
    const prefix = events.slice(0, cursor + 1);
    const transit = transitLabel(events, cursor);
    find("route-stage").textContent = eventName(event);
    find("route-movement").textContent = describeLink(event, transit);
    find("route-elapsed").textContent = "+" + textTime(event.time_s - selected.created_s);
    const sincePrevious = cursor ? "Δ " + textTime(event.time_s - events[cursor - 1].time_s) : "";
    find("route-wait").textContent = [sincePrevious, waitTimes(prefix)].filter(Boolean).join(" · ");
    renderOutcome(prefix);
    find("route-counter").textContent = (cursor + 1) + " из " + events.length;
    find("route-prev").disabled = cursor === 0;
    find("route-next").disabled = cursor === events.length - 1;
    replay.textContent = mode === "play" ? "Пауза повтора" : "Проиграть";
    replay.setAttribute("aria-pressed", mode === "play");
    replay.disabled = events.length < 2;
    follow.setAttribute("aria-pressed", mode === "follow");
    renderActors(selected, event);
    renderEventList(selected);
    markActiveEvent();
    if (event !== currentMotion && (currentMotion?.time_s !== event.time_s
      || currentMotion?.stage !== event.stage || currentMotion?.to_id !== event.to_id
      || currentMotion?.from_id !== event.from_id)) animateDiagram(event, transit);
    else drawDiagram();
  }

  function stopPlayback() {
    clearInterval(playTimer);
    playTimer = undefined;
  }

  function setManual(index) {
    stopPlayback();
    mode = "manual";
    cursor = Math.max(0, Math.min(index, selected.events.length - 1));
    render();
  }

  function setFollow() {
    stopPlayback();
    mode = "follow";
    cursor = selected.events.length - 1;
    render();
  }

  function update(routes, nextRunId, focus, demoRequests) {
    if (runId !== nextRunId || focus !== preferredFocus) {
      runId = nextRunId;
      preferredFocus = focus;
      selected = null;
      cursor = 0;
      mode = "follow";
      lastEventList = undefined;
      lastUpdate = undefined;
      cancelAnimationFrame(frame);
      currentMotion = null;
      stopPlayback();
    }
    const preferred = routes.find((route) => route.events?.length && route.read === (preferredFocus === "read"));
    selected = preferred ?? selected;
    find("route-empty").hidden = Boolean(selected);
    find("route-details").hidden = !selected;
    if (!selected) {
      const label = preferredFocus.toUpperCase();
      let prompt = "Ожидание первого события " + label + ".";
      if (!runId) prompt = "Выбран " + label + ". Запустите его, чтобы увидеть маршрут.";
      else if (demoRequests && demoRequests !== "both" && demoRequests !== preferredFocus) {
        prompt = "Текущий прогон содержит " + demoRequests.toUpperCase() + ". Запустите " + label + " для просмотра его маршрута.";
      }
      find("route-empty").textContent = prompt;
      return;
    }
    if (mode === "follow") cursor = selected.events.length - 1;
    render();
  }

  find("route-prev").addEventListener("click", () => setManual(cursor - 1));
  find("route-next").addEventListener("click", () => setManual(cursor + 1));
  follow.addEventListener("click", () => mode === "follow" ? setManual(cursor) : setFollow());
  replay.addEventListener("click", () => {
    if (mode === "play") {
      setManual(cursor);
      return;
    }
    if (cursor === selected.events.length - 1) cursor = 0;
    mode = "play";
    render();
    playTimer = setInterval(() => {
      if (cursor + 1 >= selected.events.length) {
        setManual(cursor);
        return;
      }
      cursor += 1;
      render();
    }, 620);
  });
  eventList.addEventListener("click", (event) => {
    const step = event.target.closest("[data-event-index]");
    if (step) setManual(Number(step.dataset.eventIndex));
  });
  new ResizeObserver(() => drawDiagram()).observe(map);

  return { update };
})();

const routeLatencyView = (() => {
  const map = document.getElementById("latency-map");
  const canvas = document.getElementById("latency-connections");
  const pen = canvas.getContext("2d");
  const shardSelect = document.getElementById("latency-shard");
  const typeButtons = document.querySelectorAll("[data-latency-type]");
  const actors = Object.fromEntries([...map.querySelectorAll("[data-latency-actor]")]
    .map((element) => [element.dataset.latencyActor, element]));
  const units = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 3 });
  const preciseUnits = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 6 });
  const whole = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 0 });
  const percentileFields = ["p95_ms", "p99_ms", "p999_ms"];
  const stops = [[117, 215, 175], [228, 186, 112], [242, 136, 151]];
  const verticalLayout = matchMedia("(max-width: 540px)");
  const latencyHistory = createLatencyHistory(durationText);
  let snapshot = null;
  let type = "write";

  function color(duration) {
    const level = Math.min(2, Math.log10(Math.max(1, duration)));
    const lower = Math.min(1, Math.floor(level));
    const weight = level - lower;
    const rgb = stops[lower].map((value, channel) => Math.round(value * (1 - weight) + stops[lower + 1][channel] * weight));
    return "rgb(" + rgb.join(",") + ")";
  }

  function hasPercentiles(stat) {
    return percentileFields.some((field) => Number.isFinite(stat?.[field]));
  }

  function durationText(value) {
    if (!Number.isFinite(value)) return "—";
    if (value > 0 && value < .000001) return "< 0,000001 мс";
    return (value < .01 ? preciseUnits : units).format(value) + " мс";
  }

  function fillPercentiles(element, stat) {
    const count = stat?.count;
    for (const cell of element.querySelectorAll("[data-latency-percentile]")) {
      cell.textContent = durationText(stat?.[cell.dataset.latencyPercentile]);
    }
    element.title = Number.isFinite(count) ? "Замеров в окне · " + whole.format(count) : "";
  }

  function fillActor(actor, stat, role) {
    const p95 = stat?.p95_ms;
    const stage = actors[actor];
    if (Number.isFinite(p95)) stage.style.setProperty("--stage-color", color(p95));
    else stage.style.removeProperty("--stage-color");
    stage.querySelector("[data-latency-role]").textContent = role;
    fillPercentiles(stage, stat);
  }

  function render() {
    const shard = Number(shardSelect.value);
    const rows = snapshot?.route_latency;
    const selected = rows?.find((entry) => entry.shard_id === shard && entry.request_type === type);
    const leader = selected?.leader ?? snapshot?.shards?.find((entry) => entry.id === shard)?.leader;
    const followers = leader ? [1, 2, 3].filter((node) => node !== leader) : [];
    const { stages } = selected ?? {};
    const read = type === "read";
    const diskOperation = read ? "чтение" : "WAL";
    fillActor("gateway", stages?.gateway, "Маршрутизация");
    fillActor("leader", stages?.leader_disk, "Диск · " + diskOperation);
    document.getElementById("latency-leader-node").textContent = leader ? "Узел " + leader : "";
    const followerStages = followers.map((node) => stages?.["N" + node]);
    const followerOperation = read ? "Передача ACK" : "WAL";
    for (const [index, actor] of ["first", "second"].entries()) {
      const node = followers[index];
      fillActor(actor, followerStages[index], node ? "Узел " + node + " · " + followerOperation : followerOperation);
    }
    fillPercentiles(document.getElementById("latency-client-row"), stages?.client);

    document.getElementById("latency-flow").textContent = read
      ? "Стрелки показывают связи узлов. При READ лидер сначала отправляет проверки ведомым. После подтверждения большинства он обращается к диску при промахе кэша."
      : "Лидер отправляет запись ведомым после сохранения WAL. Полное время ведомой отсчитывается от получения записи.";

    const window = snapshot?.route_latency_window_s;
    document.getElementById("latency-window").textContent = window > 0
      ? "Длительность локальных этапов с ожиданием · последние " + units.format(window) + " модельных с"
      : "Длительность локальных этапов с ожиданием · окно до 10 модельных с";
    document.getElementById("latency-client-window").textContent = window > 0
      ? "Сводка за последние " + units.format(window) + " модельных с"
      : "Сводка за окно до 10 модельных с";
    latencyHistory.update(snapshot, shard, type);
    document.getElementById("latency-leader-definition").textContent = read
      ? "При READ замер диска лидера появляется после промаха кэша, когда завершается физическое чтение."
      : "При WRITE диск лидера записывает WAL.";
    document.getElementById("latency-follower-definition").textContent = read
      ? "При READ задержка ведомой измеряется от получения проверки до конца отправки ACK и включает очередь передатчика."
      : "При WRITE задержка ведомой измеряется от получения записи до устойчивого сохранения WAL и включает возможное ожидание предыдущей записи журнала.";

    const empty = document.getElementById("latency-empty");
    const displayedStages = [stages?.gateway, stages?.leader_disk, ...followerStages];
    const lacksPercentiles = [...displayedStages, stages?.client].some((stat) => (
      stat?.count > 0 && percentileFields.every((field) => !Object.hasOwn(stat, field))
    ));
    empty.hidden = displayedStages.some(hasPercentiles) || lacksPercentiles;
    if (!empty.hidden) {
      if (!snapshot) empty.textContent = "Запустите нагрузку, чтобы накопить замеры.";
      else if (!rows) empty.textContent = "В сохранённом прогоне нет замеров по этапам. Запустите новый прогон.";
      else if (snapshot.finished) empty.textContent = "Для выбранного шарда и типа запроса в этом окне нет замеров.";
      else empty.textContent = "Замеры появятся по мере завершения этапов.";
    }
    const diskNote = document.getElementById("latency-leader-note");
    let diskMessage = "";
    if (lacksPercentiles) diskMessage = "Перцентили задержек появятся в новом прогоне.";
    else if (stages && !stages.leader_disk) diskMessage = "Замеры диска лидера появятся в новом прогоне.";
    else if (read && stages?.leader_disk?.count === 0 && empty.hidden) {
      diskMessage = "Диск лидера · 0 завершённых чтений за окно. Замер появляется после промаха кэша.";
    }
    diskNote.textContent = diskMessage;
    diskNote.hidden = !diskMessage;
  }

  function drawDiagram() {
    const bounds = map.getBoundingClientRect();
    if (!bounds.width || !bounds.height) return;
    const ratio = devicePixelRatio || 1;
    const width = Math.round(bounds.width * ratio);
    const height = Math.round(bounds.height * ratio);
    if (canvas.width !== width || canvas.height !== height) {
      canvas.width = width;
      canvas.height = height;
    }
    pen.setTransform(ratio, 0, 0, ratio, 0, 0);
    pen.clearRect(0, 0, bounds.width, bounds.height);
    pen.strokeStyle = "#77778c";
    pen.lineWidth = 1.15;

    const vertical = verticalLayout.matches;
    function arrow(x, y, direction) {
      const dx = vertical ? 0 : direction * 4;
      const dy = vertical ? direction * 4 : 0;
      const gapX = vertical ? 2.8 : 0;
      const gapY = vertical ? 0 : 2.8;
      pen.moveTo(x - dx - gapX, y - dy - gapY);
      pen.lineTo(x, y);
      pen.lineTo(x - dx + gapX, y - dy + gapY);
    }

    function connect(source, destination, bidirectional = false) {
      const from = actors[source].getBoundingClientRect();
      const to = actors[destination].getBoundingClientRect();
      const startX = (vertical ? from.left + from.width / 2 : from.right + 2) - bounds.left;
      const endX = (vertical ? to.left + to.width / 2 : to.left - 3) - bounds.left;
      const startY = (vertical ? from.bottom + 2 : from.top + from.height / 2) - bounds.top;
      const endY = (vertical ? to.top - 3 : to.top + to.height / 2) - bounds.top;
      const middleX = (startX + endX) / 2;
      const middleY = (startY + endY) / 2;
      pen.beginPath();
      pen.moveTo(startX, startY);
      if (vertical) pen.bezierCurveTo(startX, middleY, endX, middleY, endX, endY);
      else pen.bezierCurveTo(middleX, startY, middleX, endY, endX, endY);
      arrow(endX, endY, 1);
      if (bidirectional) arrow(startX, startY, -1);
      pen.stroke();
    }

    connect("client", "gateway");
    connect("gateway", "leader");
    connect("leader", "first", true);
    connect("leader", "second", true);
  }

  shardSelect.addEventListener("change", render);
  for (const button of typeButtons) {
    button.addEventListener("click", () => {
      type = button.dataset.latencyType;
      for (const choice of typeButtons) choice.setAttribute("aria-pressed", choice === button);
      render();
    });
  }
  const observer = new ResizeObserver(drawDiagram);
  observer.observe(map);
  for (const actor of Object.values(actors)) observer.observe(actor);

  return {
    update(data) {
      snapshot = data;
      render();
    },
  };
})();

function createLatencyHistory(durationText) {
  const find = (id) => document.getElementById(id);
  const wrap = find("latency-history-wrap");
  const canvas = find("latency-history-chart");
  const pen = canvas.getContext("2d");
  const empty = find("latency-history-empty");
  const tooltip = find("latency-history-tooltip");
  const tickLabel = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 6 });
  const series = [
    { field: "p999_ms", color: "#b59fff", dash: [2, 4], radius: 4, width: 2.5 },
    { field: "p99_ms", color: "#e6bd78", dash: [6, 4], radius: 3, width: 2 },
    { field: "p95_ms", color: "#78d8bc", dash: [], radius: 2, width: 1.5 },
  ];
  let points = [];
  let activeSecond = null;
  let selection = "";
  let coordinates = null;

  function drawSeries(line, x, y) {
    const value = (point) => point?.[line.field];
    pen.beginPath();
    pen.strokeStyle = line.color;
    pen.lineWidth = line.width;
    pen.setLineDash(line.dash);
    points.forEach((point, index) => {
      if (!Number.isFinite(value(point))) return;
      const previous = points[index - 1];
      if (previous?.second === point.second - 1 && Number.isFinite(value(previous))) {
        pen.lineTo(x(point.second + 1), y(value(point)));
      } else {
        pen.moveTo(x(point.second + 1), y(value(point)));
      }
    });
    pen.stroke();
    pen.setLineDash([]);

    pen.beginPath();
    pen.fillStyle = line.color;
    points.forEach((point, index) => {
      if (!Number.isFinite(value(point))) return;
      const previous = points[index - 1];
      const next = points[index + 1];
      const connected = (previous?.second === point.second - 1 && Number.isFinite(value(previous)))
        || (next?.second === point.second + 1 && Number.isFinite(value(next)));
      if (connected && point.second !== activeSecond) return;
      const cx = x(point.second + 1);
      const cy = y(value(point));
      pen.moveTo(cx + line.radius, cy);
      pen.arc(cx, cy, line.radius, 0, Math.PI * 2);
    });
    pen.fill();
  }

  function showTooltip(point, x) {
    if (!point) {
      tooltip.hidden = true;
      return;
    }
    const interval = tickLabel.format(point.second) + "–" + tickLabel.format(point.second + 1) + " с";
    find("latency-history-interval").textContent = interval;
    find("latency-history-count").textContent = "Успешных ответов · "
      + (Number.isFinite(point.count) ? tickLabel.format(point.count) : "—");
    for (const cell of tooltip.querySelectorAll("[data-history-value]")) {
      cell.textContent = durationText(point[cell.dataset.historyValue]);
    }
    tooltip.hidden = false;
    const preferredLeft = x + 12;
    const before = x - tooltip.offsetWidth - 12;
    const width = wrap.clientWidth;
    const left = preferredLeft + tooltip.offsetWidth <= width - 6 ? preferredLeft : before;
    tooltip.style.left = Math.max(6, left) + "px";
  }

  function draw() {
    const width = wrap.clientWidth;
    const height = wrap.clientHeight;
    const ratio = window.devicePixelRatio || 1;
    const pixelWidth = Math.round(width * ratio);
    const pixelHeight = Math.round(height * ratio);
    if (canvas.width !== pixelWidth || canvas.height !== pixelHeight) {
      canvas.width = pixelWidth;
      canvas.height = pixelHeight;
    }
    pen.setTransform(ratio, 0, 0, ratio, 0, 0);
    pen.clearRect(0, 0, width, height);
    coordinates = null;
    if (!points.length || width < 160) {
      tooltip.hidden = true;
      return;
    }

    const values = points.flatMap((point) => series.map(({ field }) => point[field])).filter(Number.isFinite);
    const target = Math.max(0, ...values) / 4 || 1;
    const magnitude = 10 ** Math.floor(Math.log10(target));
    const step = Math.ceil(target / magnitude) * magnitude;
    const maximum = step * 4;
    pen.font = '11px -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif';
    pen.textBaseline = "middle";
    const left = Math.max(51, pen.measureText(tickLabel.format(maximum)).width + 26);
    const right = width - 18;
    const top = 11;
    const bottom = height - 40;
    const first = points[0].second + 1;
    const last = points.at(-1).second + 1;
    const x = (second) => first === last ? (left + right) / 2
      : left + (second - first) * (right - left) / (last - first);
    const y = (value) => bottom - (bottom - top) * value / maximum;
    coordinates = { left, right, x };

    for (let tick = 0; tick <= 4; tick += 1) {
      const value = step * tick;
      const at = y(value);
      pen.beginPath();
      pen.moveTo(left, at);
      pen.lineTo(right, at);
      pen.strokeStyle = "#333647";
      pen.lineWidth = 1;
      pen.stroke();
      pen.fillStyle = "#a6aabc";
      pen.textAlign = "right";
      pen.fillText(tickLabel.format(value), left - 6, at);
    }

    pen.textAlign = "center";
    const xTicks = Math.min(points.length - 1, width < 355 ? 2 : 4);
    for (let tick = 0; tick <= xTicks; tick += 1) {
      const index = xTicks ? Math.round((points.length - 1) * tick / xTicks) : 0;
      const second = points[index].second + 1;
      pen.fillText(tickLabel.format(second), x(second), bottom + 12);
    }
    pen.fillStyle = "#ced0e0";
    pen.fillText("Конец интервала · модельные с", (left + right) / 2, height - 8);
    pen.save();
    pen.translate(9, (top + bottom) / 2);
    pen.rotate(-Math.PI / 2);
    pen.fillText("Задержка, мс", 0, 0);
    pen.restore();

    const active = points.find((point) => point.second === activeSecond);
    const cursor = active ? x(active.second + 1) : null;
    if (cursor !== null) {
      pen.beginPath();
      pen.moveTo(cursor, top);
      pen.lineTo(cursor, bottom);
      pen.strokeStyle = "#81799c";
      pen.stroke();
    }
    for (const line of series) drawSeries(line, x, y);
    showTooltip(active, cursor);
  }

  function select(point) {
    const second = point?.second ?? null;
    if (second === activeSecond) return;
    activeSecond = second;
    draw();
  }

  function pointAt(event) {
    if (!coordinates) return;
    const position = event.clientX - canvas.getBoundingClientRect().left;
    if (position < coordinates.left - 10 || position > coordinates.right + 10) {
      select(null);
      return;
    }
    const closest = points.reduce((nearest, point) => (
      Math.abs(coordinates.x(point.second + 1) - position)
      < Math.abs(coordinates.x(nearest.second + 1) - position) ? point : nearest
    ));
    select(closest);
  }

  canvas.addEventListener("pointermove", pointAt);
  canvas.addEventListener("pointerdown", pointAt);
  canvas.addEventListener("pointerleave", () => select(null));
  canvas.addEventListener("blur", () => select(null));
  canvas.addEventListener("keydown", (event) => {
    if (!points.length) return;
    const current = points.findIndex((point) => point.second === activeSecond);
    let next;
    if (event.key === "ArrowRight") next = Math.min(points.length - 1, current + 1);
    else if (event.key === "ArrowLeft") next = current < 0 ? points.length - 1 : Math.max(0, current - 1);
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = points.length - 1;
    else return;
    event.preventDefault();
    select(points[next]);
  });
  new ResizeObserver(draw).observe(wrap);

  return {
    update(snapshot, shard, type) {
      const key = shard + "/" + type;
      if (key !== selection) activeSecond = null;
      selection = key;
      const history = snapshot?.client_latency_by_second;
      points = history?.find((row) => row.shard_id === shard && row.request_type === type)?.points ?? [];
      canvas.tabIndex = points.length ? 0 : -1;
      const hasValues = points.some((point) => series.some(({ field }) => Number.isFinite(point[field])));
      empty.hidden = hasValues;
      if (!hasValues) {
        if (!snapshot) empty.textContent = "Запустите нагрузку, чтобы увидеть задержки по секундам.";
        else if (!history) empty.textContent = "Посекундные задержки появятся в новом прогоне.";
        else if (points.length) empty.textContent = "В этих интервалах нет успешных ответов.";
        else if (snapshot.finished) empty.textContent = "В окне наблюдения — 0 полных модельных секунд.";
        else empty.textContent = "График появится после первой полной модельной секунды наблюдения.";
      }
      canvas.setAttribute("aria-label", "Перцентили сквозной задержки, мс. По горизонтали конец интервала в модельных секундах. "
        + (points.length ? "Стрелки выбирают интервал." : empty.textContent));
      draw();
    },
  };
}
