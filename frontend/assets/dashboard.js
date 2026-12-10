(() => {
  const state = { tenantToken: "", deviceToken: "", obuId: 0, busy: false, pointCount: 0, lastEventId: "", eventCount: 0 };
  const $ = (id) => document.getElementById(id);
  const form = $("connectForm");
  const sendButton = $("sendPointButton");
  const nextButton = $("nextPointButton");
  const message = $("telemetryMessage");
  const connectMessage = $("connectMessage");

  $("todayLabel").textContent = new Intl.DateTimeFormat(undefined, { dateStyle: "medium" }).format(new Date());

  function setMessage(target, text, kind = "") {
    target.textContent = text;
    target.className = `form-message ${kind}`.trim();
  }

  async function request(path, token, options = {}) {
    const apiPath = path.startsWith("/api/") ? path : `/api${path}`;
    const response = await fetch(apiPath, {
      ...options,
      headers: { ...(options.body ? { "Content-Type": "application/json" } : {}), Authorization: `Bearer ${token}`, ...options.headers },
      cache: "no-store",
    });
    let data = {};
    try { data = await response.json(); } catch { /* error bodies may not be JSON */ }
    if (!response.ok) throw new Error(data.error || `Request failed (${response.status})`);
    return data;
  }

  function formatDistance(value) {
    return Number(value || 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  function formatAmount(value) {
    return Number(value || 0).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  }

  function showNoInvoice() {
    $("distanceValue").textContent = "0.00";
    $("amountValue").textContent = "0.00";
  }

  function shortEventId(value) {
    const parts = String(value || "").split(":");
    return parts.length >= 3 ? `${parts[0]} · ${parts[1]}:${parts[2]}` : String(value || "—");
  }

  function renderEvents(events) {
    const body = $("eventsBody");
    body.replaceChildren();
    $("eventCount").textContent = String(events.length);
    state.lastEventId = events.length ? String(events[0].eventID || "") : "";
    state.eventCount = events.length;
    if (!events.length) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = 3;
      cell.className = "empty-state";
      cell.textContent = "No processed distance events for this OBU yet.";
      row.append(cell);
      body.append(row);
      return;
    }
    for (const event of events) {
      const row = document.createElement("tr");
      const id = document.createElement("td");
      id.className = "event-id";
      id.textContent = shortEventId(event.eventID);
      id.title = event.eventID;
      const time = document.createElement("td");
      const millis = Number(event.unix) / 1e6;
      time.textContent = Number.isFinite(millis) ? new Date(millis).toLocaleString() : "—";
      const distance = document.createElement("td");
      distance.className = "distance-cell";
      distance.textContent = `${formatDistance(event.value)} km`;
      row.append(id, time, distance);
      body.append(row);
    }
  }

  function renderTrips(trips) {
    const body = $("tripsBody");
    body.replaceChildren();
    const active = trips.filter((trip) => trip.status === "active").length;
    $("activeTripCount").textContent = String(active);
    if (!trips.length) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = 6;
      cell.className = "empty-state";
      cell.textContent = "No trips are recorded for this OBU yet. Trips are available in PostgreSQL mode.";
      row.append(cell);
      body.append(row);
      return;
    }
    for (const trip of trips) {
      const row = document.createElement("tr");
      const id = document.createElement("td");
      id.className = "trip-id";
      id.textContent = `#${trip.tripID}`;
      const statusCell = document.createElement("td");
      const badge = document.createElement("span");
      badge.className = `trip-status ${trip.status}`;
      const dot = document.createElement("i");
      const label = document.createElement("span");
      label.textContent = trip.status;
      badge.append(dot, label);
      statusCell.append(badge);
      const started = document.createElement("td");
      started.textContent = new Date(trip.startedAt).toLocaleString();
      const lastPoint = document.createElement("td");
      lastPoint.textContent = new Date(trip.lastEventAt).toLocaleString();
      const distance = document.createElement("td");
      distance.className = "trip-distance";
      distance.textContent = `${formatDistance(trip.totalDistanceKm)} km`;
      const points = document.createElement("td");
      points.textContent = Number(trip.eventCount).toLocaleString();
      row.append(id, statusCell, started, lastPoint, distance, points);
      body.append(row);
    }
  }

  function renderFleet(vehicles) {
    const body = $("fleetBody");
    body.replaceChildren();
    if (!vehicles.length) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = 5;
      cell.className = "empty-state";
      cell.textContent = "No vehicles registered for this tenant.";
      row.append(cell);
      body.append(row);
      return;
    }
    for (const vehicle of vehicles) {
      const row = document.createElement("tr");
      const obu = document.createElement("td"); obu.textContent = String(vehicle.obuID);
      const name = document.createElement("td"); name.textContent = vehicle.displayName;
      const type = document.createElement("td"); type.textContent = vehicle.vehicleType;
      const created = document.createElement("td"); created.textContent = new Date(vehicle.createdAt).toLocaleDateString();
      const actions = document.createElement("td");
      const remove = document.createElement("button"); remove.className = "text-button"; remove.type = "button"; remove.textContent = "Remove";
      remove.addEventListener("click", async () => {
        if (!window.confirm(`Remove ${vehicle.displayName} (OBU ${vehicle.obuID}) from this tenant fleet?`)) return;
        try { await request(`/vehicles?obu=${encodeURIComponent(vehicle.obuID)}`, state.tenantToken, { method: "DELETE" }); await refreshFleet(); }
        catch (error) { setMessage($("fleetMessage"), error.message, "error"); }
      });
      actions.append(remove); row.append(obu, name, type, created, actions); body.append(row);
    }
  }

  function renderZones(zones) {
    const body = $("zonesBody");
    const select = $("tariffZone");
    body.replaceChildren();
    select.replaceChildren();
    const placeholder = document.createElement("option"); placeholder.value = ""; placeholder.textContent = zones.length ? "Select a toll zone" : "No toll zones"; select.append(placeholder);
    for (const zone of zones) {
      const option = document.createElement("option"); option.value = String(zone.zoneID); option.textContent = `#${zone.zoneID} · ${zone.name}`; select.append(option);
      const row = document.createElement("tr");
      const name = document.createElement("td"); name.textContent = zone.name;
      const rate = document.createElement("td"); rate.textContent = zone.currency ? `${zone.currency} ${formatMinorAmount(zone.amountMinor, zone.currency)} / ${zone.vehicleType}` : "No active default tariff";
      const geometry = document.createElement("td"); geometry.textContent = zone.geometry?.type || "Polygon";
      row.append(name, rate, geometry); body.append(row);
    }
    if (!zones.length) {
      const row = document.createElement("tr"); const cell = document.createElement("td"); cell.colSpan = 3; cell.className = "empty-state"; cell.textContent = "No toll zones configured for this tenant."; row.append(cell); body.append(row);
    }
  }

  function formatMinorAmount(amountMinor, currency) {
    const formatter = new Intl.NumberFormat(undefined, { style: "currency", currency, currencyDisplay: "code" });
    const digits = formatter.resolvedOptions().maximumFractionDigits;
    return formatter.format(Number(amountMinor || 0) / (10 ** digits));
  }

  function renderAssessments(items) {
    const body = $("assessmentsBody"); body.replaceChildren();
    $("tollCount").textContent = String(items.length);
    if (!items.length) {
      const row = document.createElement("tr"); const cell = document.createElement("td"); cell.colSpan = 5; cell.className = "empty-state"; cell.textContent = "No toll charges recorded for this OBU."; row.append(cell); body.append(row); return;
    }
    for (const item of items) {
      const row = document.createElement("tr");
      const event = document.createElement("td"); event.className = "event-id"; event.textContent = shortEventId(item.eventID);
      const zone = document.createElement("td"); zone.textContent = item.zoneName;
      const time = document.createElement("td"); time.textContent = new Date(Number(item.eventUnix) / 1e6).toLocaleString();
      const amount = document.createElement("td"); amount.className = "distance-cell"; amount.textContent = formatMinorAmount(item.amountMinor, item.currency);
      const tariff = document.createElement("td"); tariff.textContent = `#${item.tariffID}`;
      row.append(event, zone, time, amount, tariff); body.append(row);
    }
  }

  async function refreshFleet() {
    if (!state.tenantToken) return;
    try { renderFleet(await request("/vehicles?limit=200", state.tenantToken)); }
    catch (error) { setMessage($("fleetMessage"), error.message, "error"); }
  }

  async function refreshDashboard() {
    if (!state.tenantToken || !state.obuId) return;
    $("ledgerObu").textContent = String(state.obuId);
    try {
      const [invoice, events, trips, vehicles, zones, assessments] = await Promise.all([
        request(`/invoice?obu=${encodeURIComponent(state.obuId)}`, state.tenantToken).catch((error) => {
          if (/invoice not found/i.test(error.message)) return null;
          throw error;
        }),
        request(`/invoice/events?obu=${encodeURIComponent(state.obuId)}&limit=25`, state.tenantToken),
        request(`/trips?obu=${encodeURIComponent(state.obuId)}&limit=10`, state.tenantToken),
        request("/vehicles?limit=200", state.tenantToken),
        request("/toll-zones", state.tenantToken),
        request(`/toll-assessments?obu=${encodeURIComponent(state.obuId)}&limit=25`, state.tenantToken),
      ]);
      if (invoice) {
        $("distanceValue").textContent = formatDistance(invoice.totalDistance);
        $("amountValue").textContent = formatAmount(invoice.totalAmount);
      } else showNoInvoice();
      renderEvents(events);
      renderTrips(trips);
      renderFleet(vehicles);
      renderZones(zones);
      renderAssessments(assessments);
      $("pipelineStatus").className = "badge active";
      $("pipelineStatus").lastChild.textContent = " Ledger current";
      setMessage(connectMessage, "Workspace connected. Tenant data is scoped by your operator credential.", "success");
      return true;
    } catch (error) {
      setMessage(connectMessage, error.message, "error");
      return false;
    }
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const tenantToken = $("tenantToken").value.trim();
    const deviceToken = $("deviceToken").value.trim();
    const obuId = Number($("obuId").value);
    if (tenantToken.length < 32 || deviceToken.length < 32 || !Number.isSafeInteger(obuId) || obuId <= 0) {
      setMessage(connectMessage, "Use valid configured credentials and a positive OBU ID.", "error");
      return;
    }
    state.tenantToken = tenantToken;
    state.deviceToken = deviceToken;
    state.obuId = obuId;
    $("tenantToken").value = "";
    $("deviceToken").value = "";
    sendButton.disabled = false;
    nextButton.disabled = false;
    setMessage(connectMessage, "Checking tenant access…");
    const valid = await refreshDashboard();
    if (!valid) {
      state.tenantToken = "";
      state.deviceToken = "";
      sendButton.disabled = true;
      nextButton.disabled = true;
    }
  });

  $("fleetForm").addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!state.tenantToken) { setMessage($("fleetMessage"), "Connect a tenant workspace first.", "error"); return; }
    const obuID = Number($("fleetObu").value);
    if (!Number.isSafeInteger(obuID) || obuID <= 0) { setMessage($("fleetMessage"), "Enter a positive OBU ID.", "error"); return; }
    try {
      await request("/vehicles", state.tenantToken, { method: "POST", body: JSON.stringify({ obuID, displayName: $("fleetName").value, vehicleType: $("fleetType").value }) });
      $("fleetForm").reset();
      setMessage($("fleetMessage"), "Vehicle registered for this tenant.", "success");
      await refreshFleet();
    } catch (error) { setMessage($("fleetMessage"), error.message, "error"); }
  });

  $("zoneForm").addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!state.tenantToken) { setMessage($("tollMessage"), "Connect a tenant workspace first.", "error"); return; }
    let geometry;
    try { geometry = JSON.parse($("zoneGeometry").value); } catch { setMessage($("tollMessage"), "Enter valid GeoJSON geometry.", "error"); return; }
    const amountMinor = Number($("zoneAmount").value);
    if (!Number.isSafeInteger(amountMinor) || amountMinor < 0) { setMessage($("tollMessage"), "Amount must be a non-negative integer in minor units.", "error"); return; }
    try {
      const created = await request("/toll-zones", state.tenantToken, { method: "POST", body: JSON.stringify({ name: $("zoneName").value, geometry, vehicleType: $("zoneVehicleType").value, amountMinor, currency: $("zoneCurrency").value }) });
      setMessage($("tollMessage"), `Toll zone #${created.zoneID} created.`, "success");
      $("zoneForm").reset();
      await refreshDashboard();
    } catch (error) { setMessage($("tollMessage"), error.message, "error"); }
  });

  $("tariffForm").addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!state.tenantToken) { setMessage($("tollMessage"), "Connect a tenant workspace first.", "error"); return; }
    const amountMinor = Number($("tariffAmount").value);
    const zoneID = Number($("tariffZone").value);
    const effectiveFrom = new Date($("tariffEffectiveFrom").value);
    if (!Number.isSafeInteger(amountMinor) || amountMinor < 0 || !Number.isSafeInteger(zoneID) || zoneID <= 0 || Number.isNaN(effectiveFrom.valueOf())) { setMessage($("tollMessage"), "Enter a zone, non-negative integer amount, and effective date.", "error"); return; }
    try {
      await request("/toll-tariffs", state.tenantToken, { method: "POST", body: JSON.stringify({ zoneID, vehicleType: $("tariffVehicleType").value, amountMinor, currency: $("tariffCurrency").value, effectiveFrom: effectiveFrom.toISOString() }) });
      setMessage($("tollMessage"), "Tariff scheduled. New matching telemetry uses it from the effective time.", "success");
      await refreshDashboard();
    } catch (error) { setMessage($("tollMessage"), error.message, "error"); }
  });

  async function publishPoint() {
    if (state.busy || !state.deviceToken) return;
    const latitude = Number($("latitude").value);
    const longitude = Number($("longitude").value);
    if (!Number.isFinite(latitude) || latitude < -90 || latitude > 90 || !Number.isFinite(longitude) || longitude < -180 || longitude > 180) {
      setMessage(message, "Enter a valid latitude and longitude.", "error");
      return;
    }
    state.busy = true;
    const previousEventId = state.lastEventId;
    const previousEventCount = state.eventCount;
    sendButton.disabled = true;
    nextButton.disabled = true;
    $("pipelineStatus").className = "badge neutral";
    $("pipelineStatus").lastChild.textContent = " Publishing";
    setMessage(message, "Publishing telemetry and waiting for the distance ledger…");
    try {
      await request("/api/telemetry", state.deviceToken, {
        method: "POST",
        body: JSON.stringify({ obuID: state.obuId, lat: latitude, long: longitude }),
      });
      state.pointCount += 1;
      const marker = $("mapMarker");
      marker.style.left = `${Math.min(76, 42 + state.pointCount * 5)}%`;
      marker.style.top = `${Math.max(24, 45 - state.pointCount * 3)}%`;
      let processed = false;
      for (let attempt = 0; attempt < 12; attempt += 1) {
        await new Promise((resolve) => setTimeout(resolve, 650));
        await refreshDashboard();
        if ((state.lastEventId && state.lastEventId !== previousEventId) || state.eventCount > previousEventCount) { processed = true; break; }
      }
      setMessage(message, processed ? "Location accepted and reflected in the tenant ledger." : "Location was accepted by Kafka. Processing may still be in progress; refresh the ledger shortly.", processed ? "success" : "");
      $("pipelineStatus").className = processed ? "badge active" : "badge neutral";
      $("pipelineStatus").lastChild.textContent = processed ? " Ledger updated" : " In progress";
    } catch (error) {
      setMessage(message, error.message, "error");
      $("pipelineStatus").className = "badge neutral";
      $("pipelineStatus").lastChild.textContent = " Needs attention";
    } finally {
      state.busy = false;
      sendButton.disabled = !state.deviceToken;
      nextButton.disabled = !state.deviceToken;
    }
  }

  sendButton.addEventListener("click", publishPoint);
  nextButton.addEventListener("click", () => {
    const longitude = Number($("longitude").value);
    $("longitude").value = (longitude + 0.001).toFixed(6);
    publishPoint();
  });
  $("refreshButton").addEventListener("click", refreshDashboard);
  $("ledgerRefresh").addEventListener("click", refreshDashboard);
  $("fleetRefresh").addEventListener("click", refreshFleet);
  $("tollRefresh").addEventListener("click", refreshDashboard);
})();
