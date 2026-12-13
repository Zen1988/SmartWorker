(() => {
  "use strict";

  const state = {
    instances: [],
    activeInstanceId: null,
    config: null,
    latestReport: null,
    dbState: null,
    running: false,
  };

  const $ = (id) => document.getElementById(id);

  function instUrl(subpath) {
    const id = encodeURIComponent(state.activeInstanceId || "nw-prod-1");
    return `/api/v1/instances/${id}${subpath}`;
  }

  function esc(val) {
    return String(val ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function showToast(msg) {
    const el = $("toast");
    el.textContent = msg;
    el.classList.add("show");
    clearTimeout(showToast._timer);
    showToast._timer = setTimeout(() => el.classList.remove("show"), 2600);
  }

  function badgeClass(decision) {
    const d = String(decision || "").toUpperCase();
    if (["SELECTED", "RETRY", "PURGE", "NSRIM_EXPIRE", "DD_FILESYS_CLEAN"].includes(d)) return "badge-ok";
    if (["MOVE_TO_CLOUD", "DD_DATA_MOVEMENT"].includes(d)) return "badge-cloud";
    if (["BLOCK_CREDENTIAL", "BLOCK_CAPACITY", "BLOCK_CONFIG", "BLOCK_DD_READONLY", "SIZE_JUMP", "DEDUP_DROP"].includes(d)) return "badge-danger";
    if (d.startsWith("SKIP_") || d === "ALERT_UNKNOWN" || d === "NEW_OBJECT") return "badge-warn";
    return "badge-neutral";
  }

  function fmtGiB(val) {
    return `${Number(val || 0).toLocaleString(undefined, { maximumFractionDigits: 1 })} GiB`;
  }

  function fmtPct(val) {
    return `${Number(val || 0).toFixed(1)}%`;
  }

  function getOverrides() {
    return {
      source_high_water_pct: parseFloat($("input-source-high").value) || 85.0,
      target_eligible_max_pct: parseFloat($("input-target-elig").value) || 70.0,
      target_max_after_move_pct: parseFloat($("input-target-max").value) || 80.0,
      cloud_min_object_age_days: parseInt($("input-cloud-age").value, 10) || 14,
    };
  }

  function isMockSelected() {
    const val = $("select-backend-mode").value;
    return val === "mock" || val === "mock_readonly_storm";
  }

  function getMockScenario() {
    return $("select-backend-mode").value === "mock_readonly_storm" ? "readonly_storm" : "default";
  }

  async function apiFetch(url, options = {}) {
    const resp = await fetch(url, {
      headers: { "Content-Type": "application/json" },
      ...options,
    });
    if (!resp.ok) {
      let detail = `${resp.status} ${resp.statusText}`;
      try {
        const body = await resp.json();
        if (body.detail) detail = body.detail;
      } catch (_) {}
      throw new Error(detail);
    }
    return resp.json();
  }

  function renderInstanceTabs() {
    const wrap = $("instance-tabs");
    wrap.innerHTML = (state.instances || []).map((inst) => {
      const isActive = inst.instance_id === state.activeInstanceId;
      let statusBadge = `<span class="badge badge-ok">OK</span>`;
      if (inst.networker_restart_suggested || inst.incidents_critical > 0 || !inst.sqlite_ok) {
        statusBadge = `<span class="badge badge-danger">${inst.networker_restart_suggested ? "RESTART NW" : "CRITICAL"}</span>`;
      } else if (inst.health_status === "recovered") {
        statusBadge = `<span class="badge badge-warn">RECOVERED</span>`;
      }
      return `
        <button class="instance-pill ${isActive ? "active" : ""}" type="button" data-inst-id="${esc(inst.instance_id)}">
          <div class="instance-pill-meta">
            <span class="instance-pill-id">${esc(inst.instance_id)}</span>
            <span class="instance-pill-name">${esc(inst.display_name)}</span>
          </div>
          ${statusBadge}
        </button>
      `;
    }).join("");

    wrap.querySelectorAll("button[data-inst-id]").forEach((btn) => {
      btn.addEventListener("click", () => selectInstance(btn.dataset.instId));
    });
  }

  async function refreshInstanceList() {
    const [health, instResp] = await Promise.all([
      apiFetch("/healthz"),
      apiFetch("/api/v1/instances"),
    ]);
    state.instances = instResp.instances || [];
    if (!state.activeInstanceId || !state.instances.some((i) => i.instance_id === state.activeInstanceId)) {
      state.activeInstanceId = instResp.default_instance || (state.instances[0] && state.instances[0].instance_id) || "nw-prod-1";
    }
    $("health-dot").classList.toggle("error", health.status === "unhealthy");
    $("health-label").textContent = `Fleet ${health.status.toUpperCase()} · v${health.version} · ${health.instance_count} instance(s)`;
    renderInstanceTabs();
  }

  async function loadActiveInstanceConfig() {
    const cfg = await apiFetch(instUrl("/config"));
    state.config = cfg;
    if (cfg.default_mock) {
      $("select-backend-mode").value = cfg.mock_scenario === "readonly_storm" ? "mock_readonly_storm" : "mock";
    } else {
      $("select-backend-mode").value = "live";
    }
    $("input-source-high").value = cfg.steering.source_high_water_pct;
    $("input-target-elig").value = cfg.steering.target_eligible_max_pct;
    $("input-target-max").value = cfg.steering.target_max_after_move_pct;
    $("input-cloud-age").value = cfg.cloud_tier.min_object_age_days;
    renderApiSnippets();
  }

  async function selectInstance(instanceId) {
    if (instanceId === state.activeInstanceId && state.latestReport) return;
    state.activeInstanceId = instanceId;
    renderInstanceTabs();
    try {
      await loadActiveInstanceConfig();
      await executeRun(false);
    } catch (err) {
      showToast(`Failed to switch instance: ${err.message}`);
    }
  }

  async function refreshDbState() {
    try {
      state.dbState = await apiFetch(instUrl("/state?limit=25"));
      renderStateTab();
    } catch (err) {
      showToast(`Failed to load state: ${err.message}`);
    }
  }

  async function executeRun(applyMode) {
    if (state.running) return;
    state.running = true;
    $("btn-dry-run").disabled = true;
    $("btn-apply-open").disabled = true;

    try {
      const mockMode = isMockSelected();
      const payload = {
        apply: applyMode,
        force: false,
        mock: mockMode,
        mock_scenario: mockMode ? getMockScenario() : null,
        overrides: getOverrides(),
      };
      const report = await apiFetch(instUrl("/runs"), {
        method: "POST",
        body: JSON.stringify(payload),
      });
      state.latestReport = report;
      renderReport(report);
      await Promise.all([refreshInstanceList(), refreshDbState(), refreshSelfHealthAndMetrics()]);
      showToast(
        applyMode
          ? `[${state.activeInstanceId}] Apply run ${report.run_id} completed`
          : `[${state.activeInstanceId}] Dry-run ${report.run_id} calculated`
      );
    } catch (err) {
      showToast(`Run failed: ${err.message}`);
    } finally {
      state.running = false;
      $("btn-dry-run").disabled = false;
      $("btn-apply-open").disabled = false;
    }
  }

  async function loadHistoricalRun(runId) {
    try {
      const report = await apiFetch(instUrl(`/runs/${encodeURIComponent(runId)}`));
      if (!report.dd_projections) {
        showToast("Run has no stored full report payload");
        return;
      }
      state.latestReport = report;
      renderReport(report);
      activateTab("tab-relief");
      showToast(`Loaded historical run ${runId}`);
    } catch (err) {
      showToast(`Failed to load run: ${err.message}`);
    }
  }

  function renderIncidents(r) {
    const stack = $("incident-stack");
    const incidents = r.incidents || [];
    if (!incidents.length) {
      stack.innerHTML = "";
      return;
    }

    stack.innerHTML = incidents.map((inc) => {
      const cls = inc.severity === "CRITICAL" ? "incident-banner" : "incident-banner warning";
      const badgeCls = inc.severity === "CRITICAL" ? "badge-danger" : "badge-warn";
      const stepsHtml = (inc.runbook_steps || [])
        .map((s) => `<li>${esc(s)}</li>`)
        .join("");
      return `
        <article class="${cls}" role="alert">
          <div class="incident-banner-head">
            <h2>${esc(inc.title)}</h2>
            <span class="badge ${badgeCls}">${esc(inc.recommended_action)}</span>
          </div>
          <div class="reason-text" style="max-width:none;color:var(--ink);">${esc(inc.summary)}</div>
          <div class="incident-meta">
            ${(inc.affected_dds || []).length ? `<span>Affected DD: <strong>${esc(inc.affected_dds.join(", "))}</strong></span>` : ""}
            ${(inc.readonly_devices || []).length ? `<span>Read-Only Devices: <strong>${esc(inc.readonly_devices.join(", "))}</strong></span>` : ""}
            ${(inc.stuck_job_ids || []).length ? `<span>Stuck/Zombie Jobs: <strong>${esc(inc.stuck_job_ids.join(" | "))}</strong></span>` : ""}
            <span>Cascade Failures: <strong>${esc(inc.cascade_failure_count)}</strong></span>
          </div>
          ${stepsHtml ? `<ol class="incident-runbook">${stepsHtml}</ol>` : ""}
        </article>
      `;
    }).join("");
  }

  function renderReport(r) {
    const modeLabel = r.mode === "dry_run" ? "DRY-RUN SIMULATION" : "APPLIED LIVE";
    const modeClass = r.mode === "dry_run" ? "badge-cloud" : "badge-ok";
    $("run-meta-left").innerHTML = `
      <span class="badge ${modeClass}">${esc(modeLabel)}</span>
      &nbsp;${esc(r.run_id)} &middot; ${esc(new Date(r.started_at).toLocaleString())}
      ${r.aborted_reason ? `&nbsp;<span class="badge badge-danger">ABORTED</span>` : ""}
    `;

    const purges = (r.cleanup_decisions || []).filter((x) => x.decision === "PURGE").length;
    const cloudMoves = (r.cloud_tier_decisions || []).filter((x) => x.decision === "MOVE_TO_CLOUD").length;
    const steers = (r.steering_evaluations || []).filter((x) => x.decision === "SELECTED").length;
    const retries = (r.retry_decisions || []).filter((x) => x.decision === "RETRY").length;
    const credBlocks = (r.retry_decisions || []).filter((x) => x.decision === "BLOCK_CREDENTIAL").length;
    const anomalies = (r.growth_anomalies || []).length;
    const incidents = (r.incidents || []).length;

    $("run-kpis").innerHTML = `
      ${incidents ? `<span class="kpi-inline"><span class="badge badge-danger">Incidents ${incidents}</span></span>` : ""}
      <span class="kpi-inline">Purges <strong>${purges}</strong></span>
      <span class="kpi-inline">Cloud Offloads <strong>${cloudMoves}</strong></span>
      <span class="kpi-inline">Steered Workflows <strong>${steers}</strong></span>
      <span class="kpi-inline">Auto-Retries <strong>${retries}</strong></span>
      <span class="kpi-inline">Cred Blocked <strong>${credBlocks}</strong></span>
      <span class="kpi-inline">Growth Spikes <strong>${anomalies}</strong></span>
    `;

    $("count-relief").textContent = String(
      (r.cleanup_decisions || []).length +
      (r.cloud_tier_decisions || []).length +
      (r.steering_evaluations || []).length
    );
    $("count-retry").textContent = String((r.retry_decisions || []).length);
    $("count-growth").textContent = String(anomalies);

    renderIncidents(r);
    renderDdGrid(r);
    renderTier1(r);
    renderTier2(r);
    renderTier3(r);
    renderRetryTab(r);
    renderGrowthTab(r);
    $("raw-json").textContent = JSON.stringify(r, null, 2);
  }

  function renderDdGrid(r) {
    const grid = $("dd-grid");
    const projections = r.dd_projections || [];
    if (r.aborted_reason) {
      grid.innerHTML = `<div class="dd-card"><span class="badge badge-danger">ABORTED</span><p>${esc(r.aborted_reason)}</p></div>`;
      return;
    }
    if (!projections.length) {
      grid.innerHTML = `<div class="empty-state">No Data Domains reported in this run.</div>`;
      return;
    }

    const backendMap = {};
    for (const s of r.dd_statuses || []) backendMap[s.name] = s.source_backend;
    const srcTick = parseFloat($("input-source-high").value) || 85;
    const tgtTick = parseFloat($("input-target-max").value) || 80;

    grid.innerHTML = projections.map((p) => {
      const finalCls = p.projected_after_reclaim_pct >= srcTick
        ? "crit"
        : p.projected_after_reclaim_pct >= tgtTick
          ? "warn"
          : "";
      const cloudHtml = p.cloud_used_pct_before !== null && p.cloud_used_pct_before !== undefined
        ? `
          <div class="meter-block">
            <div class="meter-label">
              <span>Cloud Tier</span>
              <span class="mono">${fmtPct(p.cloud_used_pct_before)} &rarr; <strong>${fmtPct(p.cloud_used_pct_after)}</strong></span>
            </div>
            <div class="meter-track">
              <div class="meter-fill-cloud" style="width:${Math.min(100, p.cloud_used_pct_after).toFixed(1)}%"></div>
            </div>
          </div>
        `
        : "";

      return `
        <article class="dd-card">
          <div class="dd-card-head">
            <div class="dd-title">
              <h2>${esc(p.name)}</h2>
              <span class="badge badge-neutral">${esc(backendMap[p.name] || "auto")}</span>
            </div>
            <div class="dd-delta-summary">
              ${fmtPct(p.current_used_pct)} &rarr; ${fmtPct(p.projected_after_reclaim_pct)} final
            </div>
          </div>

          <div class="meter-block">
            <div class="meter-label">
              <span>Active Tier (Current ${fmtPct(p.current_used_pct)} · Eff ${fmtPct(p.effective_used_pct)} · Imm ${fmtPct(p.projected_immediate_pct)})</span>
              <span class="mono"><strong>${fmtPct(p.projected_after_reclaim_pct)}</strong> after clean</span>
            </div>
            <div class="meter-track">
              <div class="meter-fill-current" style="width:${Math.min(100, p.current_used_pct).toFixed(1)}%"></div>
              <div class="meter-fill-final ${finalCls}" style="width:${Math.min(100, p.projected_after_reclaim_pct).toFixed(1)}%"></div>
              <div class="meter-tick" style="left:${Math.min(99, srcTick)}%" title="Source high-water ${srcTick}%"></div>
            </div>
          </div>

          ${cloudHtml}

          <div class="dd-metrics">
            <div class="metric-cell"><span>Total Active</span><strong>${fmtGiB(p.total_gib)}</strong></div>
            <div class="metric-cell"><span>Current Used</span><strong>${fmtGiB(p.current_used_gib)}</strong></div>
            <div class="metric-cell"><span>Cleanable / Pend</span><strong>${fmtGiB(p.cleanable_gib + p.existing_pending_reclaim_gib)}</strong></div>
            <div class="metric-cell"><span>T1 Purge / T2 Cloud</span><strong>${Number(p.cleanup_reclaim_gib || 0).toLocaleString(undefined, { maximumFractionDigits: 0 })} / ${fmtGiB(p.cloud_offload_relief_gib)}</strong></div>
          </div>
        </article>
      `;
    }).join("");
  }

  function renderTier1(r) {
    const cleanups = r.cleanup_decisions || [];
    const maints = (r.maintenance_actions || []).filter((m) => m.action_type !== "DD_DATA_MOVEMENT");
    if (!cleanups.length && !maints.length) {
      $("tier1-content").innerHTML = `<div class="empty-state">No expired, aborted, or suspect savesets found and no DD cleaning required.</div>`;
      return;
    }

    let html = "";
    if (cleanups.length) {
      html += `
        <div class="table-wrap" style="margin-bottom:12px;">
          <table>
            <thead>
              <tr>
                <th>Decision</th>
                <th>Saveset</th>
                <th>DD</th>
                <th>State / Age</th>
                <th>Est. Reclaim</th>
                <th>Calculation &amp; Reason</th>
              </tr>
            </thead>
            <tbody>
              ${cleanups.map((c) => `
                <tr>
                  <td><span class="badge ${badgeClass(c.decision)}">${esc(c.decision)}</span></td>
                  <td class="mono">${esc(c.client)}:${esc(c.saveset_name)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(c.ssid)}/${esc(c.cloneid)}</span></td>
                  <td class="mono">${esc(c.target_dd || "-")}</td>
                  <td class="mono">${esc(c.state)} &middot; ${Number(c.age_hours).toFixed(0)}h</td>
                  <td class="mono">${fmtGiB(c.estimated_reclaim_gib)}</td>
                  <td class="reason-text">${esc(c.reason)}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }

    if (maints.length) {
      html += `
        <div class="table-wrap">
          <table>
            <thead>
              <tr><th>Maintenance Action</th><th>Target</th><th>Expected Reclaim</th><th>Reason</th></tr>
            </thead>
            <tbody>
              ${maints.map((m) => `
                <tr>
                  <td><span class="badge ${badgeClass(m.action_type)}">${esc(m.action_type)}</span></td>
                  <td class="mono">${esc(m.target)}</td>
                  <td class="mono">${fmtGiB(m.expected_reclaim_gib)}</td>
                  <td class="reason-text">${esc(m.reason)}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }
    $("tier1-content").innerHTML = html;
  }

  function renderTier2(r) {
    const items = r.cloud_tier_decisions || [];
    const dmActions = (r.maintenance_actions || []).filter((m) => m.action_type === "DD_DATA_MOVEMENT");
    if (!items.length && !dmActions.length) {
      $("tier2-content").innerHTML = `<div class="empty-state">No Active Tier &rarr; Cloud Tier offload needed.</div>`;
      return;
    }

    let html = "";
    if (items.length) {
      html += `
        <div class="table-wrap" style="margin-bottom:12px;">
          <table>
            <thead>
              <tr>
                <th>Decision</th>
                <th>Oldest Object</th>
                <th>Age</th>
                <th>Relief GiB</th>
                <th>Active Tier Impact</th>
                <th>Cloud Tier Impact</th>
                <th>Reason</th>
              </tr>
            </thead>
            <tbody>
              ${items.map((c) => `
                <tr>
                  <td><span class="badge ${badgeClass(c.decision)}">${esc(c.decision)}</span></td>
                  <td class="mono">${esc(c.client)}:${esc(c.saveset_name)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(c.ssid)} &rarr; ${esc(c.cloud_target)}</span></td>
                  <td class="mono">${esc(c.age_days)}d</td>
                  <td class="mono">${fmtGiB(c.estimated_active_relief_gib)}</td>
                  <td class="mono">${fmtPct(c.active_pct_before)} &rarr; ${fmtPct(c.active_pct_after)}</td>
                  <td class="mono">${fmtPct(c.cloud_pct_before)} &rarr; ${fmtPct(c.cloud_pct_after)}</td>
                  <td class="reason-text">${esc(c.reason)}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }
    if (dmActions.length) {
      html += `
        <div class="table-wrap">
          <table>
            <thead><tr><th>Action</th><th>Target DD</th><th>Total Offload</th><th>Reason</th></tr></thead>
            <tbody>
              ${dmActions.map((m) => `
                <tr>
                  <td><span class="badge ${badgeClass(m.action_type)}">${esc(m.action_type)}</span></td>
                  <td class="mono">${esc(m.target)}</td>
                  <td class="mono">${fmtGiB(m.expected_reclaim_gib)}</td>
                  <td class="reason-text">${esc(m.reason)}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }
    $("tier2-content").innerHTML = html;
  }

  function renderTier3(r) {
    const evals = r.steering_evaluations || [];
    if (!evals.length) {
      const note = (r.notes || []).join(" ");
      $("tier3-content").innerHTML = `<div class="empty-state">${esc(note || "No cross-DD workflow steering required after Tier 1 & Tier 2 relief.")}</div>`;
      return;
    }

    $("tier3-content").innerHTML = `
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Decision</th>
              <th>Workflow Tree</th>
              <th>Ret.</th>
              <th>Source / Cold-Start Add</th>
              <th>Source Eff %</th>
              <th>Target %</th>
              <th>Reason</th>
            </tr>
          </thead>
          <tbody>
            ${evals.map((e) => `
              <tr>
                <td><span class="badge ${badgeClass(e.decision)}">${esc(e.decision)}</span></td>
                <td class="mono">${esc(e.tree_id)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(e.source_dd)} &rarr; ${esc(e.target_dd)} (${esc(e.target_pool || "-")})</span></td>
                <td class="mono">${esc(e.retention_days)}d</td>
                <td class="mono">-${fmtGiB(e.current_source_post_comp_gib)}<br>+${fmtGiB(e.projected_target_add_gib)}</td>
                <td class="mono">${fmtPct(e.source_effective_pct_before)} &rarr; ${fmtPct(e.source_effective_pct_after)}</td>
                <td class="mono">${fmtPct(e.target_pct_before)} &rarr; ${fmtPct(e.target_pct_after)}</td>
                <td class="reason-text">${esc(e.reason)}</td>
              </tr>
            `).join("")}
          </tbody>
        </table>
      </div>
    `;
  }

  function renderRetryTab(r) {
    const items = r.retry_decisions || [];
    if (!items.length) {
      $("retry-content").innerHTML = `<div class="empty-state">No failed jobs in the lookback window.</div>`;
      return;
    }
    $("retry-content").innerHTML = `
      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Decision</th><th>Job / Workflow</th><th>Client</th><th>Category &amp; Rule</th><th>Reason</th></tr>
          </thead>
          <tbody>
            ${items.map((d) => `
              <tr>
                <td><span class="badge ${badgeClass(d.decision)}">${esc(d.decision)}</span></td>
                <td class="mono">${esc(d.job_id)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(d.tree_id)}</span></td>
                <td class="mono">${esc(d.client)}</td>
                <td class="mono">${esc(d.category)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(d.matched_rule_id || "none")}</span></td>
                <td class="reason-text">${esc(d.reason)}</td>
              </tr>
            `).join("")}
          </tbody>
        </table>
      </div>
    `;
  }

  function renderGrowthTab(r) {
    const items = r.growth_anomalies || [];
    if (!items.length) {
      $("growth-content").innerHTML = `<div class="empty-state">All tracked full backups are within steady/linear baselines.</div>`;
      return;
    }

    $("growth-content").innerHTML = `
      <div class="anomaly-list">
        ${items.map((a) => `
          <div class="anomaly-item">
            <div class="anomaly-head">
              <div>
                <span class="badge ${badgeClass(a.anomaly_type)}">${esc(a.anomaly_type)}</span>
                <strong class="mono" style="margin-left:8px;">${esc(a.object_key)}</strong>
                <span class="mono" style="color:var(--ink-subtle);font-size:12px;margin-left:8px;">
                  workflow=${esc(a.workflow_name)} &middot; dd=${esc(a.target_dd)}
                </span>
              </div>
              <div class="mono" style="font-weight:600;">
                ${fmtGiB(a.expected_gib)} &rarr; ${fmtGiB(a.actual_gib)} (+${fmtGiB(a.delta_gib)} / +${Number(a.delta_pct).toFixed(1)}%)
              </div>
            </div>
            <div class="reason-text" style="max-width:none;">${esc(a.reason)}</div>
            ${(a.top_contributors || []).length ? `
              <div class="contributors">
                ${a.top_contributors.map((c) => `
                  <div class="contributor-row">
                    <span><span class="badge ${badgeClass(c.status === "cbt_reset" ? "SIZE_JUMP" : "SKIP_ANOMALY")}">${esc(c.status)}</span> ${esc(c.path)}</span>
                    <span>${fmtGiB(c.previous_gib)} &rarr; ${fmtGiB(c.current_gib)} (<strong>+${fmtGiB(c.delta_gib)}</strong>)</span>
                  </div>
                `).join("")}
              </div>
            ` : ""}
          </div>
        `).join("")}
      </div>
    `;
  }

  function renderStateTab() {
    const s = state.dbState;
    if (!s) return;
    $("count-state").textContent = String((s.recent_runs || []).length);

    if (!(s.recent_runs || []).length) {
      $("state-runs").innerHTML = `<div class="empty-state">No runs recorded in SQLite yet.</div>`;
    } else {
      $("state-runs").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead><tr><th>Run ID</th><th>Mode</th><th>Started</th><th>Summary</th></tr></thead>
            <tbody>
              ${s.recent_runs.map((run) => {
                const sum = run.summary || {};
                const sumText = run.aborted_reason
                  ? `Aborted: ${run.aborted_reason}`
                  : `purges=${sum.stale_purged ?? 0}, cloud=${sum.cloud_offloaded ?? 0}, steered=${sum.steering_selected ?? 0}, retries=${sum.retries_planned_or_run ?? 0}, anomalies=${sum.growth_anomalies ?? 0}`;
                return `
                  <tr class="clickable-row" data-run-id="${esc(run.run_id)}">
                    <td class="mono">${esc(run.run_id)}</td>
                    <td><span class="badge ${run.mode === "apply" ? "badge-ok" : "badge-cloud"}">${esc(run.mode)}</span></td>
                    <td class="mono">${esc(new Date(run.started_at).toLocaleString())}</td>
                    <td class="mono" style="font-size:12px;color:var(--ink-muted);">${esc(sumText)}</td>
                  </tr>
                `;
              }).join("")}
            </tbody>
          </table>
        </div>
      `;
      $("state-runs").querySelectorAll("tr[data-run-id]").forEach((row) => {
        row.addEventListener("click", () => loadHistoricalRun(row.dataset.runId));
      });
    }

    if (!(s.pending_reclaims || []).length) {
      $("state-reclaims").innerHTML = `<div class="empty-state">No active pending reclaims (appears after Apply steers a workflow).</div>`;
    } else {
      $("state-reclaims").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead><tr><th>Workflow</th><th>Moved From &rarr; To</th><th>Expected Reclaim</th><th>Expected Expiry</th></tr></thead>
            <tbody>
              ${s.pending_reclaims.map((p) => `
                <tr>
                  <td class="mono">${esc(p.tree_id)}</td>
                  <td class="mono">${esc(p.source_dd)} &rarr; ${esc(p.target_dd)}</td>
                  <td class="mono">${fmtGiB(p.expected_reclaim_gib)}</td>
                  <td class="mono">${esc(new Date(p.expected_expiry_at).toLocaleDateString())}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }

    if (!(s.workflows || []).length) {
      $("state-workflows").innerHTML = `<div class="empty-state">No workflows persisted in SQLite yet (populated on Apply runs).</div>`;
    } else {
      $("state-workflows").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead><tr><th>Workflow Tree</th><th>Target DD</th><th>Pool</th><th>Retention</th><th>Last Steered</th></tr></thead>
            <tbody>
              ${s.workflows.map((w) => `
                <tr>
                  <td class="mono">${esc(w.tree_id)}</td>
                  <td class="mono">${esc(w.target_dd)}</td>
                  <td class="mono">${esc(w.pool_name)}</td>
                  <td class="mono">${esc(w.retention_days)}d</td>
                  <td class="mono">${esc(w.last_steered_at ? new Date(w.last_steered_at).toLocaleString() : "never")}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }
  }

  async function refreshSelfHealthAndMetrics() {
    try {
      const [metricsJson, promResp] = await Promise.all([
        apiFetch(instUrl("/metrics")),
        fetch("/metrics").then((r) => r.text()),
      ]);
      renderSelfHealthTab(metricsJson, promResp);
    } catch (err) {
      showToast(`Failed to load self-health metrics: ${err.message}`);
    }
  }

  function renderSelfHealthTab(m, promText) {
    const sc = m.last_self_check || {};
    const wd = m.watchdog || {};
    const wc = m.work_counters || {};
    const statusText = (sc.status || (m.sqlite_integrity_ok ? "healthy" : "unhealthy")).toUpperCase();
    $("badge-self-tab").textContent = statusText;

    const totalRuns = Object.values(wc.runs_total || {}).reduce((a, b) => a + b, 0);
    $("self-kpis").innerHTML = `
      <div class="health-kpi-card">
        <span>Instance (${esc(state.activeInstanceId)})</span>
        <strong>${esc(statusText)}</strong>
        <small>SQLite: ${m.sqlite_integrity_ok ? "Integrity OK" : "CORRUPT"}</small>
      </div>
      <div class="health-kpi-card">
        <span>Hang Watchdog</span>
        <strong>${wd.run_hung ? "HUNG" : wd.run_in_progress ? "RUNNING" : "OK (Idle)"}</strong>
        <small>Limit: ${wd.max_run_duration_sec}s · Last: ${wd.last_run_duration_sec}s</small>
      </div>
      <div class="health-kpi-card">
        <span>DB Auto-Recoveries</span>
        <strong>${m.db_recoveries_total}</strong>
        <small>DB Size: ${Number(sc.db_size_bytes || 0).toLocaleString()} B</small>
      </div>
      <div class="health-kpi-card">
        <span>Disk Free (DB Volume)</span>
        <strong>${Number(sc.disk_free_gib || 0).toFixed(1)} GiB</strong>
        <small>Uptime: ${Math.round(m.uptime_seconds || 0)}s</small>
      </div>
      <div class="health-kpi-card">
        <span>Total Pipeline Runs</span>
        <strong>${totalRuns}</strong>
        <small>Consecutive failures: ${wd.consecutive_failures || 0}</small>
      </div>
    `;

    let detailsHtml = "";
    if (sc.recovered_from_corruption || (m.recovery_history || []).length) {
      const rows = (m.recovery_history || []).map((rec) => `
        <tr>
          <td class="mono">${esc(new Date(rec.recovered_at).toLocaleString())}</td>
          <td class="mono">${esc(rec.quarantined_path || "-")}</td>
          <td class="reason-text">${esc(rec.reason)}</td>
        </tr>
      `).join("");
      detailsHtml = `
        <div class="table-wrap" style="margin-bottom:14px;">
          <table>
            <thead><tr><th>Recovery Timestamp</th><th>Quarantined Corrupt File</th><th>Reason</th></tr></thead>
            <tbody>${rows}</tbody>
          </table>
        </div>
      `;
    } else {
      detailsHtml = `<div class="empty-state">Isolated SQLite DB for <strong>${esc(state.activeInstanceId)}</strong> verified (${esc(sc.sqlite_message || "ok")}). Zero corruption events recorded.</div>`;
    }
    $("self-details").innerHTML = detailsHtml;

    const runsBreakdown = Object.entries(wc.runs_total || {})
      .map(([k, v]) => `${k}=${v}`)
      .join(", ") || "none";
    const retriesBreakdown = Object.entries(wc.retries_total || {})
      .map(([k, v]) => `${k}=${v}`)
      .join(", ") || "none";

    $("self-work-table").innerHTML = `
      <div class="table-wrap">
        <table>
          <thead><tr><th>Metric</th><th>Value</th><th>Detail</th></tr></thead>
          <tbody>
            <tr><td class="mono">runs_total</td><td class="mono">${totalRuns}</td><td class="mono">${esc(runsBreakdown)}</td></tr>
            <tr><td class="mono">stale_purged_total</td><td class="mono">${wc.stale_purged_total}</td><td class="mono">~${fmtGiB(wc.stale_reclaim_gib_total)} reclaimed (apply mode)</td></tr>
            <tr><td class="mono">cloud_offloaded_total</td><td class="mono">${wc.cloud_offloaded_total}</td><td class="mono">~${fmtGiB(wc.cloud_offload_gib_total)} moved to Cloud Tier (apply mode)</td></tr>
            <tr><td class="mono">workflows_steered_total</td><td class="mono">${wc.workflows_steered_total}</td><td class="mono">Workflow trees moved across DDs (apply mode)</td></tr>
            <tr><td class="mono">retries_total</td><td class="mono">${Object.values(wc.retries_total || {}).reduce((a, b) => a + b, 0)}</td><td class="mono">${esc(retriesBreakdown)}</td></tr>
            <tr><td class="mono">drift_events_total</td><td class="mono">${wc.drift_events_total}</td><td class="mono">Out-of-band admin changes detected</td></tr>
          </tbody>
        </table>
      </div>
    `;

    $("prom-metrics").textContent = promText || "";
  }

  function renderApiSnippets() {
    const base = window.location.origin;
    const iid = state.activeInstanceId || "nw-prod-1";
    const snippets = [
      {
        title: `Run Dry-Run on Instance (${iid})`,
        cmd: `curl -s -X POST ${base}/api/v1/instances/${iid}/runs \\\n  -H "Content-Type: application/json" \\\n  -d '{"apply": false, "overrides": {"source_high_water_pct": 85, "target_max_after_move_pct": 80}}' | jq`,
      },
      {
        title: "Run Dry-Run / Apply Across ALL NetWorker Instances",
        cmd: `curl -s -X POST ${base}/api/v1/runs/all \\\n  -H "Content-Type: application/json" \\\n  -d '{"apply": false}' | jq`,
      },
      {
        title: "Multi-Tenant Prometheus Metrics Scrape",
        cmd: `curl -s ${base}/metrics`,
      },
      {
        title: `Self-Healthcheck & SQLite Auto-Recovery (${iid})`,
        cmd: `curl -s -X POST ${base}/api/v1/instances/${iid}/self-check | jq`,
      },
    ];

    $("api-snippets").innerHTML = snippets.map((s, idx) => `
      <div class="snippet-box">
        <div class="snippet-head">
          <span>${esc(s.title)}</span>
          <button class="btn btn-secondary btn-sm" type="button" data-copy-idx="${idx}">Copy</button>
        </div>
        <pre class="snippet-code">${esc(s.cmd)}</pre>
      </div>
    `).join("");

    $("api-snippets").querySelectorAll("button[data-copy-idx]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const idx = Number(btn.dataset.copyIdx);
        try {
          await navigator.clipboard.writeText(snippets[idx].cmd);
          showToast("Copied cURL command");
        } catch (_) {
          showToast("Clipboard unavailable");
        }
      });
    });
  }

  function activateTab(tabId) {
    document.querySelectorAll(".tab-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.tab === tabId);
    });
    document.querySelectorAll(".tab-panel").forEach((p) => {
      p.classList.toggle("active", p.id === tabId);
    });
  }

  function bindEvents() {
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => activateTab(btn.dataset.tab));
    });

    $("select-backend-mode").addEventListener("change", () => {
      renderApiSnippets();
      if (isMockSelected()) {
        executeRun(false);
      }
    });
    $("btn-dry-run").addEventListener("click", () => executeRun(false));
    $("btn-refresh-state").addEventListener("click", refreshDbState);
    $("btn-refresh-metrics").addEventListener("click", refreshSelfHealthAndMetrics);

    $("btn-run-all").addEventListener("click", async () => {
      try {
        $("btn-run-all").disabled = true;
        const res = await apiFetch("/api/v1/runs/all", {
          method: "POST",
          body: JSON.stringify({ apply: false }),
        });
        await Promise.all([refreshInstanceList(), refreshDbState(), refreshSelfHealthAndMetrics()]);
        const activeRes = res.results && res.results[state.activeInstanceId];
        if (activeRes && activeRes.dd_projections) {
          state.latestReport = activeRes;
          renderReport(activeRes);
        }
        showToast(`Ran dry-run across ${res.instances_executed} NetWorker instance(s)`);
      } catch (err) {
        showToast(`Fleet run failed: ${err.message}`);
      } finally {
        $("btn-run-all").disabled = false;
      }
    });

    $("btn-add-instance-open").addEventListener("click", () => {
      $("new-inst-id").value = "";
      $("new-inst-name").value = "";
      $("add-instance-modal").classList.add("open");
    });

    $("btn-add-inst-cancel").addEventListener("click", () => {
      $("add-instance-modal").classList.remove("open");
    });

    $("btn-add-inst-save").addEventListener("click", async () => {
      const id = $("new-inst-id").value.trim();
      const name = $("new-inst-name").value.trim() || id;
      const host = $("new-inst-host").value.trim() || "nw-server.corp.local";
      const modeVal = $("new-inst-mode").value;
      if (!id) {
        showToast("Please enter an Instance ID (e.g. nw-prod-eu)");
        return;
      }
      try {
        const isMock = modeVal !== "live";
        const scenario = modeVal === "mock_readonly_storm" ? "readonly_storm" : "default";
        await apiFetch("/api/v1/instances", {
          method: "POST",
          body: JSON.stringify({
            instance_id: id,
            display_name: name,
            mock: isMock,
            mock_scenario: scenario,
            networker_host: host,
          }),
        });
        $("add-instance-modal").classList.remove("open");
        await refreshInstanceList();
        await selectInstance(id);
        showToast(`Created isolated NetWorker instance '${id}'`);
      } catch (err) {
        showToast(`Create failed: ${err.message}`);
      }
    });

    $("btn-self-check").addEventListener("click", async () => {
      try {
        const res = await apiFetch(instUrl("/self-check"), { method: "POST" });
        await Promise.all([refreshInstanceList(), refreshSelfHealthAndMetrics(), refreshDbState()]);
        showToast(`[${state.activeInstanceId}] Self-check: ${res.status.toUpperCase()}`);
      } catch (err) {
        showToast(`Self-check failed: ${err.message}`);
      }
    });

    $("btn-reinit-db").addEventListener("click", async () => {
      try {
        const res = await apiFetch(instUrl("/self-heal/reinit-db"), { method: "POST" });
        await Promise.all([refreshInstanceList(), refreshSelfHealthAndMetrics(), refreshDbState()]);
        showToast(res.bootstrap_resync_message || "DB reinitialized & resynced");
      } catch (err) {
        showToast(`Reinit failed: ${err.message}`);
      }
    });

    $("btn-sim-corrupt").addEventListener("click", async () => {
      try {
        const res = await apiFetch(instUrl("/mock/corrupt-db"), { method: "POST" });
        await Promise.all([refreshInstanceList(), refreshSelfHealthAndMetrics(), refreshDbState()]);
        const sc = res.self_check_recovery || {};
        showToast(`[${state.activeInstanceId}] Corruption auto-recovered! ${sc.bootstrap_resync_message || ""}`);
      } catch (err) {
        showToast(`Simulation failed: ${err.message}`);
      }
    });

    $("btn-reset-mock").addEventListener("click", async () => {
      try {
        const scenario = getMockScenario();
        await apiFetch(instUrl(`/mock/reset?scenario=${encodeURIComponent(scenario)}`), { method: "POST" });
        showToast(`[${state.activeInstanceId}] Mock reset (${scenario})`);
        await executeRun(false);
      } catch (err) {
        showToast(`Reset failed: ${err.message}`);
      }
    });

    $("btn-apply-open").addEventListener("click", () => {
      const target = isMockSelected() ? "Mock Simulator" : "Configured Live NetWorker/DD Server";
      $("apply-modal-desc").textContent =
        `Execute Apply on instance [${state.activeInstanceId}] (${target})? Approved transient retries, stale saveset purges, Cloud Tier moves, and cross-DD workflow steers will be applied and recorded in this instance's isolated SQLite DB.`;
      $("apply-modal").classList.add("open");
    });

    $("btn-apply-cancel").addEventListener("click", () => {
      $("apply-modal").classList.remove("open");
    });

    $("btn-apply-confirm").addEventListener("click", async () => {
      $("apply-modal").classList.remove("open");
      await executeRun(true);
    });

    $("btn-copy-json").addEventListener("click", async () => {
      if (!state.latestReport) return;
      try {
        await navigator.clipboard.writeText(JSON.stringify(state.latestReport, null, 2));
        showToast("Copied JSON report");
      } catch (_) {
        showToast("Clipboard unavailable");
      }
    });
  }

  async function init() {
    bindEvents();
    await refreshInstanceList();
    await loadActiveInstanceConfig();
    await executeRun(false);
  }

  init();
})();
