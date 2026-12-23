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
    if (["MOVE_TO_CLOUD", "DD_DATA_MOVEMENT", "MERGE_WITH_HOURLY_BLACKOUT", "MERGE_DAILY_WEEKLY_SINGLE_WORKFLOW", "MERGE_WEEKLY_MONTHLY_OVERRIDE", "STAGGER_WINDOWS"].includes(d)) return "badge-cloud";
    if (["BLOCK_CREDENTIAL", "BLOCK_CAPACITY", "BLOCK_CONFIG", "BLOCK_DD_READONLY", "SIZE_JUMP", "DEDUP_DROP", "CRITICAL", "INSUFFICIENT_FULL_RETENTION", "NO_FULL_BACKUP", "DISABLED_COVERAGE"].includes(d)) return "badge-danger";
    if (d.startsWith("SKIP_") || d === "ALERT_UNKNOWN" || d === "NEW_OBJECT" || d === "WARNING" || d === "FALSE_POSITIVE_SCHEDULE_CONFLICT" || d === "UNCOVERED_DAYS" || d === "BELOW_MIN_FULL_COPIES" || d === "BROWSE_WINDOW_GAP") return "badge-warn";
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
    return Boolean(state.config && state.config.default_mock);
  }

  function hasActiveInstance() {
    return Boolean(state.activeInstanceId && (state.instances || []).some((i) => i.instance_id === state.activeInstanceId));
  }

  function renderEmptyOnboardingState() {
    $("active-target-label").textContent = "No NetWorker server configured";
    $("run-meta-left").textContent = "Awaiting NetWorker server configuration.";
    $("run-kpis").innerHTML = "";
    $("incident-stack").innerHTML = "";
    $("dd-grid").innerHTML = `
      <div class="dd-card" style="grid-column:1 / -1;">
        <h2 style="margin:0 0 8px;">Welcome to SmartWorker (Live Mode)</h2>
        <p style="margin:0 0 10px;color:var(--ink-muted);">
          No NetWorker servers are connected yet. Zero mock or sample data is loaded.
        </p>
        <p style="margin:0;font-size:13px;color:var(--ink-muted);">
          Click <strong>+ Add Instance</strong> above to connect your NetWorker server, or mount per-instance
          <code class="mono">.toml</code> files into <code class="mono">/config/instances</code> (see <code class="mono">config/smartworker.example.toml</code>).
        </p>
      </div>
    `;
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
    if (!(state.instances || []).length) {
      wrap.innerHTML = `<div class="mono" style="font-size:12.5px;color:var(--ink-subtle);padding:6px 4px;">No NetWorker servers connected yet &mdash; click <strong>+ Add Instance</strong></div>`;
      return;
    }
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
    if (!state.instances.length) {
      state.activeInstanceId = null;
    } else if (!state.activeInstanceId || !state.instances.some((i) => i.instance_id === state.activeInstanceId)) {
      state.activeInstanceId = instResp.default_instance || state.instances[0].instance_id;
    }
    $("health-dot").classList.toggle("error", health.status === "unhealthy");
    const dbTag = health.db_backend ? ` · ${health.db_backend.toUpperCase()}` : "";
    $("health-label").textContent = `Fleet ${health.status.toUpperCase()} · v${health.version}${dbTag} · ${health.instance_count} instance(s)`;
    renderInstanceTabs();
  }

  async function loadActiveInstanceConfig() {
    if (!hasActiveInstance()) {
      state.config = null;
      renderEmptyOnboardingState();
      renderApiSnippets();
      return;
    }
    const cfg = await apiFetch(instUrl("/config"));
    state.config = cfg;
    const nwHost = (cfg.networker && cfg.networker.host) || "unconfigured";
    const nwBackend = (cfg.networker && cfg.networker.backend) || "auto";
    $("active-target-label").textContent = `${nwHost} (${nwBackend})`;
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
      await Promise.all([refreshDbState(), refreshSelfHealthAndMetrics(), refreshAdminTab()]);
    } catch (err) {
      showToast(`Failed to switch instance: ${err.message}`);
    }
  }

  async function refreshDbState() {
    if (!hasActiveInstance()) return;
    try {
      state.dbState = await apiFetch(instUrl("/state?limit=25"));
      renderStateTab();
    } catch (err) {
      showToast(`Failed to load state: ${err.message}`);
    }
  }

  async function executeRun(applyMode) {
    if (!hasActiveInstance()) {
      showToast("Connect a NetWorker server first (+ Add Instance or mount /config/instances/*.toml)");
      return;
    }
    if (state.running) return;
    state.running = true;
    $("btn-dry-run").disabled = true;
    $("btn-apply-open").disabled = true;

    try {
      const payload = {
        apply: applyMode,
        force: false,
        mock: isMockSelected(),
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
    const schedConflicts = (r.schedule_conflicts || []).length;
    const schedGaps = (r.schedule_gaps || []).length;
    const verifs = r.backup_verifications || [];
    const verifCrit = verifs.filter((v) => v.verdict === "CONFIRMED_ISSUE").length;
    const verifWarn = verifs.filter((v) => v.severity === "WARNING").length;
    const compAnomalies = r.compression_anomalies || [];
    const immFindings = r.immutability_findings || [];

    $("run-kpis").innerHTML = `
      ${incidents ? `<span class="kpi-inline"><span class="badge badge-danger">Incidents ${incidents}</span></span>` : ""}
      ${compAnomalies.length ? `<span class="kpi-inline"><span class="badge badge-danger">Comp Inconsistent ${compAnomalies.length}</span></span>` : ""}
      ${immFindings.length ? `<span class="kpi-inline"><span class="badge badge-warn">Immutability / MTree ${immFindings.length}</span></span>` : ""}
      ${verifCrit ? `<span class="kpi-inline"><span class="badge badge-danger">Confirmed Backup Issue ${verifCrit}</span></span>` : ""}
      ${verifWarn ? `<span class="kpi-inline"><span class="badge badge-warn">File Verify Warn ${verifWarn}</span></span>` : ""}
      ${schedConflicts ? `<span class="kpi-inline"><span class="badge badge-warn">Sched Conflicts ${schedConflicts}</span></span>` : ""}
      ${schedGaps ? `<span class="kpi-inline"><span class="badge badge-danger">Retention/Cov Gaps ${schedGaps}</span></span>` : ""}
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
    $("count-trends").textContent = String(verifCrit + verifWarn);
    $("count-retry").textContent = String((r.retry_decisions || []).length);
    $("count-growth").textContent = String(anomalies);
    $("count-schedules").textContent = String(schedConflicts + schedGaps);
    $("count-immutability").textContent = String(compAnomalies.length + immFindings.length);

    renderIncidents(r);
    renderDdGrid(r);
    renderTier1(r);
    renderTier2(r);
    renderTier3(r);
    renderRetryTab(r);
    renderGrowthTab(r);
    renderSchedulesTab(r);
    renderImmutabilityTab(compAnomalies, immFindings);
    renderVerificationSection(verifs);
    renderPolicyTrendsSection(r.policy_trends || []);
    refreshTenantTrendsTable();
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

  function renderSchedulesTab(r) {
    const gaps = r.schedule_gaps || [];
    const conflicts = r.schedule_conflicts || [];
    const merges = r.schedule_merge_suggestions || [];

    const allBtn = $("btn-orchestrate-all");
    if (allBtn) {
      allBtn.disabled = !gaps.length && !merges.length;
    }

    if (!gaps.length) {
      $("schedule-gaps-content").innerHTML = `<div class="empty-state">All scanned schedules satisfy the &ge; 2 Full backups retention rule and have full 7-day coverage.</div>`;
    } else {
      $("schedule-gaps-content").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Severity / Type</th>
                <th>Client &amp; Workflow</th>
                <th>Retention / Fulls</th>
                <th>Issue &amp; Recommended Fix</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody>
              ${gaps.map((g) => {
                const retCol = g.current_retention_days !== null && g.current_retention_days !== undefined
                  ? `${g.current_retention_days}d &rarr; <strong>&ge; ${g.recommended_retention_days}d</strong><br><span style="color:var(--ink-subtle);font-size:11px;">Fulls: ${g.guaranteed_full_copies ?? "?"}/${g.required_full_copies} min</span>`
                  : (g.uncovered_days && g.uncovered_days.length ? `Skipped: ${g.uncovered_days.map((d) => d.toUpperCase()).join(", ")}` : `Min ${g.required_full_copies} fulls`);
                return `
                  <tr>
                    <td>
                      <span class="badge ${badgeClass(g.severity)}">${esc(g.severity)}</span><br>
                      <span class="mono" style="font-size:11px;color:var(--ink-subtle);">${esc(g.gap_type)}</span>
                    </td>
                    <td class="mono">${esc(g.client)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(g.workflow_id)}</span></td>
                    <td class="mono">${retCol}</td>
                    <td class="reason-text">
                      <strong>${esc(g.title)}</strong><br>
                      ${esc(g.summary)}<br>
                      <span style="color:var(--ok);"><strong>Fix:</strong> ${esc(g.recommendation)}</span>
                    </td>
                    <td>
                      <button class="btn btn-primary btn-sm" type="button" data-fix-gap="${esc(g.gap_id)}">1-Click Fix</button>
                    </td>
                  </tr>
                `;
              }).join("")}
            </tbody>
          </table>
        </div>
      `;
      $("schedule-gaps-content").querySelectorAll("button[data-fix-gap]").forEach((btn) => {
        btn.addEventListener("click", () => orchestrateSchedules("gap", btn.dataset.fixGap));
      });
    }

    if (!conflicts.length) {
      $("schedule-conflicts-content").innerHTML = `<div class="empty-state">Zero overlapping backup schedule conflicts detected across ${esc(r.schedules_scanned || 0)} scanned schedules.</div>`;
    } else {
      $("schedule-conflicts-content").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Severity / Type</th>
                <th>Client</th>
                <th>Colliding Workflows</th>
                <th>Overlap Window</th>
                <th>False-Positive Jobs &amp; Impact</th>
              </tr>
            </thead>
            <tbody>
              ${conflicts.map((c) => `
                <tr>
                  <td>
                    <span class="badge ${badgeClass(c.severity)}">${esc(c.severity)}</span><br>
                    <span class="mono" style="font-size:11px;color:var(--ink-subtle);">${esc(c.conflict_type)}</span>
                  </td>
                  <td class="mono">${esc(c.client)}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(c.saveset_scope)}</span></td>
                  <td class="mono">${esc(c.workflow_a)}<br>&harr; ${esc(c.workflow_b)}</td>
                  <td class="mono">${esc((c.overlap_days || []).map((d) => d.toUpperCase()).join(", "))}<br><span style="color:var(--ink-subtle);font-size:11px;">${esc(c.overlap_window)}</span></td>
                  <td class="reason-text">
                    ${(c.false_positive_job_ids || []).length ? `<span class="badge badge-warn">False-Positive: ${esc(c.false_positive_job_ids.join(", "))}</span><br>` : ""}
                    ${esc(c.summary)}
                  </td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
    }

    if (!merges.length) {
      $("schedule-merges-content").innerHTML = `<div class="empty-state">No schedule consolidation merges needed.</div>`;
    } else {
      $("schedule-merges-content").innerHTML = `
        <div class="anomaly-list">
          ${merges.map((m) => `
            <div class="anomaly-item">
              <div class="anomaly-head">
                <div>
                  <span class="badge ${badgeClass(m.strategy)}">${esc(m.strategy)}</span>
                  <strong class="mono" style="margin-left:8px;">${esc(m.client)} &rarr; ${esc(m.proposed_workflow_name)}</strong>
                  <span class="mono" style="color:var(--ink-subtle);font-size:12px;margin-left:8px;">
                    scope=${esc(m.saveset_scope)} &middot; retention=${esc(m.proposed_retention_days)}d
                  </span>
                </div>
                <div style="display:flex;align-items:center;gap:8px;">
                  <span class="badge badge-ok">Eliminates ${esc(m.eliminated_conflicts)} conflict(s)</span>
                  <button class="btn btn-primary btn-sm" type="button" data-apply-merge="${esc(m.suggestion_id)}">1-Click Apply Merge</button>
                </div>
              </div>
              <div class="reason-text" style="max-width:none;">${esc(m.rationale)}</div>
              ${m.hourly_cadence ? `<div class="mono" style="font-size:12px;margin-top:6px;color:var(--cloud);"><strong>Hourly Cadence:</strong> ${esc(m.hourly_cadence)}</div>` : ""}
              <div class="contributors">
                ${Object.entries(m.proposed_schedule_matrix || {}).map(([dayK, spec]) => `
                  <div class="contributor-row">
                    <span><strong>${esc(dayK.toUpperCase())}</strong></span>
                    <span>${esc(spec)}</span>
                  </div>
                `).join("")}
              </div>
              ${(m.implementation_steps || []).length ? `
                <ol class="incident-runbook" style="margin-top:10px;">
                  ${m.implementation_steps.map((s) => `<li>${esc(s)}</li>`).join("")}
                </ol>
              ` : ""}
            </div>
          `).join("")}
        </div>
      `;
      $("schedule-merges-content").querySelectorAll("button[data-apply-merge]").forEach((btn) => {
        btn.addEventListener("click", () => orchestrateSchedules("merge", btn.dataset.applyMerge));
      });
    }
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
    if (!hasActiveInstance()) {
      try {
        const promResp = await fetch("/metrics").then((r) => r.text());
        $("prom-metrics").textContent = promResp || "";
      } catch (_) {}
      return;
    }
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
        title: `Schedule Conflict, Merge & >=2 Full Gap Audit (${iid})`,
        cmd: `curl -s "${base}/api/v1/instances/${iid}/schedules/audit?min_full_backups_retained=2" | jq`,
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

    $("btn-dry-run").addEventListener("click", () => executeRun(false));
    $("btn-refresh-state").addEventListener("click", refreshDbState);
    $("btn-refresh-metrics").addEventListener("click", refreshSelfHealthAndMetrics);

    $("btn-run-all").addEventListener("click", async () => {
      if (!(state.instances || []).length) {
        showToast("No NetWorker servers configured yet");
        return;
      }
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
      $("new-inst-host").value = "";
      $("add-instance-modal").classList.add("open");
    });

    $("btn-add-inst-cancel").addEventListener("click", () => {
      $("add-instance-modal").classList.remove("open");
    });

    $("btn-add-inst-save").addEventListener("click", async () => {
      const id = $("new-inst-id").value.trim();
      const name = $("new-inst-name").value.trim() || id;
      const host = $("new-inst-host").value.trim();
      const backend = $("new-inst-backend").value || "auto";
      if (!id || !host) {
        showToast("Please enter both Instance ID and NetWorker Host / FQDN");
        return;
      }
      try {
        await apiFetch("/api/v1/instances", {
          method: "POST",
          body: JSON.stringify({
            instance_id: id,
            display_name: name,
            mock: false,
            networker_host: host,
            networker_backend: backend,
          }),
        });
        $("add-instance-modal").classList.remove("open");
        await refreshInstanceList();
        await selectInstance(id);
        showToast(`Connected NetWorker instance '${id}' (${host})`);
      } catch (err) {
        showToast(`Create failed: ${err.message}`);
      }
    });

    $("btn-self-check").addEventListener("click", async () => {
      if (!hasActiveInstance()) { showToast("No NetWorker instance configured yet"); return; }
      try {
        const res = await apiFetch(instUrl("/self-check"), { method: "POST" });
        await Promise.all([refreshInstanceList(), refreshSelfHealthAndMetrics(), refreshDbState()]);
        showToast(`[${state.activeInstanceId}] Self-check: ${res.status.toUpperCase()}`);
      } catch (err) {
        showToast(`Self-check failed: ${err.message}`);
      }
    });

    $("btn-reinit-db").addEventListener("click", async () => {
      if (!hasActiveInstance()) { showToast("No NetWorker instance configured yet"); return; }
      try {
        const res = await apiFetch(instUrl("/self-heal/reinit-db"), { method: "POST" });
        await Promise.all([refreshInstanceList(), refreshSelfHealthAndMetrics(), refreshDbState()]);
        showToast(res.bootstrap_resync_message || "DB reinitialized & resynced");
      } catch (err) {
        showToast(`Reinit failed: ${err.message}`);
      }
    });

    $("btn-apply-open").addEventListener("click", () => {
      if (!hasActiveInstance()) { showToast("No NetWorker instance configured yet"); return; }
      const host = (state.config && state.config.networker && state.config.networker.host) || state.activeInstanceId;
      $("apply-modal-desc").textContent =
        `Execute Apply on live NetWorker instance [${state.activeInstanceId}] (${host})? Approved transient retries, stale saveset purges, Cloud Tier moves, and cross-DD workflow steers will be applied and recorded in persistent storage.`;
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

    // ---- 1-Click Schedule Orchestration & Smart Client Onboarding ----
    $("btn-orchestrate-all").addEventListener("click", () => orchestrateSchedules("all", null));
    $("btn-onb-plan").addEventListener("click", () => runOnboarding(false));
    $("btn-onb-provision").addEventListener("click", () => runOnboarding(true));

    // ---- Direct NetWorker CLI Wrapper Console ----
    $("cli-cmd-select").addEventListener("change", () => {
      const spec = (state.cliCommands || []).find((c) => c.command_id === $("cli-cmd-select").value);
      if (spec) $("cli-args-input").value = spec.example_args || "";
    });
    $("btn-cli-run").addEventListener("click", runWrappedCli);

    // ---- Admin: RBAC Users, Vault, CyberArk, Email Alerts, RFC 5424 Syslog & Polling ----
    $("btn-create-user").addEventListener("click", createRbacUser);
    $("btn-refresh-admin").addEventListener("click", refreshAdminTab);
    $("btn-alert-save").addEventListener("click", saveAlertConfig);
    $("btn-alert-preview").addEventListener("click", () => triggerAlert(true));
    $("btn-cyberark-test-launch").addEventListener("click", generateCyberArkLaunchLink);
    $("btn-refresh-trends").addEventListener("click", refreshTrendsTab);
    $("trends-window-select").addEventListener("change", refreshTrendsTab);
    $("btn-syslog-save").addEventListener("click", saveSyslogConfig);
    $("btn-syslog-preview").addEventListener("click", () => testSyslog(true));
    $("btn-syslog-test").addEventListener("click", () => testSyslog(false));
    $("btn-mon-save").addEventListener("click", saveMonitoringConfig);
    $("btn-mon-poll-now").addEventListener("click", pollMonitoringNow);

    // ---- Auth / CyberArk PSM Login Modal ----
    $("btn-auth-open").addEventListener("click", () => {
      $("login-error").textContent = "";
      $("login-modal").classList.add("open");
      $("login-username").focus();
    });
    $("btn-login-cancel").addEventListener("click", () => $("login-modal").classList.remove("open"));
    $("btn-login-submit").addEventListener("click", submitLogin);
    $("btn-logout").addEventListener("click", submitLogout);
  }

  async function orchestrateSchedules(action, targetId) {
    try {
      const res = await apiFetch(instUrl("/schedules/orchestrate"), {
        method: "POST",
        body: JSON.stringify({
          action,
          target_id: targetId,
          apply: true,
          mock: isMockSelected(),
        }),
      });
      showToast(
        `Applied ${res.changes_count} schedule change(s) — remaining conflicts: ${res.post_audit.conflicts_count}, gaps: ${res.post_audit.gaps_count}`
      );
      await executeRun(false);
      await refreshAdminTab();
    } catch (err) {
      showToast(`Orchestration failed: ${err.message}`);
    }
  }

  async function runOnboarding(provision) {
    const client = $("onb-client").value.trim();
    if (!client) {
      showToast("Enter a client hostname or VM name to onboard");
      return;
    }
    const payload = {
      client,
      desired_recovery_days: parseInt($("onb-days").value, 10) || 7,
      saveset_scope: $("onb-saveset").value.trim() || "All",
      workload_type: $("onb-workload").value,
      estimated_full_gib: parseFloat($("onb-gib").value) || 500,
      include_hourly: $("onb-hourly").value === "true",
      hourly_interval_hours: 1.0,
      mock: isMockSelected(),
    };
    try {
      const endpoint = provision ? "/onboarding/provision" : "/onboarding/plan";
      const res = await apiFetch(instUrl(endpoint), {
        method: "POST",
        body: JSON.stringify(payload),
      });
      const p = res.plan;
      const c = res.change;
      const badge = provision ? `<span class="badge badge-ok">PROVISIONED LIVE</span>` : `<span class="badge badge-cloud">SMART PLAN PREVIEW</span>`;
      $("onboarding-result").innerHTML = `
        <div class="anomaly-item" style="margin-bottom:14px;">
          <div class="anomaly-head">
            <div>
              ${badge}
              <strong class="mono" style="margin-left:8px;">${esc(p.request_client)}</strong>
              <span class="mono" style="margin-left:8px;font-size:12px;color:var(--ink-subtle);">
                Requested ${esc(p.desired_recovery_days)}d &rarr; <strong>${esc(p.effective_retention_days)}d Retention/Browse (&ge;${esc(p.guaranteed_full_copies)} Fulls)</strong> &middot; ${esc(p.selected_dd)}/${esc(p.selected_pool)}
              </span>
            </div>
            <span class="badge badge-ok">Verified: 0 Conflicts &middot; 0 Gaps</span>
          </div>
          <div class="reason-text" style="max-width:none;"><strong>Recoverability Proof:</strong> ${esc(p.recoverability_proof)}</div>
          <div class="reason-text" style="max-width:none;margin-top:4px;"><strong>Placement:</strong> ${esc(p.dd_selection_reason)}</div>
          <div class="contributors">
            ${Object.entries(p.schedule_matrix || {}).map(([d, spec]) => `
              <div class="contributor-row"><span><strong>${esc(d.toUpperCase())}</strong></span><span>${esc(spec)}</span></div>
            `).join("")}
          </div>
          ${(c.actions_taken || []).length ? `<div class="mono" style="font-size:11.5px;margin-top:8px;color:var(--ok);">${c.actions_taken.map((a) => esc(a)).join("<br>")}</div>` : ""}
        </div>
      `;
      showToast(provision ? `Provisioned '${client}' (${p.effective_retention_days}d retention on ${p.selected_dd})` : `Smart plan ready for '${client}'`);
      if (provision) {
        await executeRun(false);
        await refreshAdminTab();
      }
    } catch (err) {
      showToast(`Onboarding failed: ${err.message}`);
    }
  }

  async function refreshCliCatalog() {
    try {
      const data = await apiFetch("/api/v1/cli/commands");
      state.cliCommands = data.commands || [];
      const select = $("cli-cmd-select");
      select.innerHTML = state.cliCommands.map((c) => `
        <option value="${esc(c.command_id)}" ${c.allowed ? "" : "disabled"}>
          ${esc(c.command_id)} [${esc(c.min_role)}${c.allowed ? "" : " - LOCKED"}]
        </option>
      `).join("");
      $("cli-presets").innerHTML = state.cliCommands.map((c) => `
        <button class="btn btn-secondary btn-sm" type="button" data-cli-preset="${esc(c.command_id)}"
          ${c.allowed ? "" : "disabled title='Insufficient RBAC role'"}
          style="${c.allowed ? "" : "opacity:0.45;cursor:not-allowed;"}">
          <span class="mono">${esc(c.command_id)}</span>
          <span class="badge ${c.read_only ? "badge-ok" : "badge-warn"}" style="margin-left:4px;">${esc(c.min_role)}</span>
        </button>
      `).join("");
      $("cli-presets").querySelectorAll("button[data-cli-preset]").forEach((btn) => {
        btn.addEventListener("click", () => {
          const cid = btn.dataset.cliPreset;
          const spec = state.cliCommands.find((x) => x.command_id === cid);
          $("cli-cmd-select").value = cid;
          $("cli-args-input").value = (spec && spec.example_args) || "";
          runWrappedCli();
        });
      });
      if (state.cliCommands.length) {
        $("cli-args-input").value = state.cliCommands[0].example_args || "";
      }
    } catch (_) {}
  }

  async function runWrappedCli() {
    const command_id = $("cli-cmd-select").value;
    const args = $("cli-args-input").value.trim();
    if (!command_id) return;
    $("cli-meta").textContent = `Running ${command_id} ${args}...`;
    try {
      const res = await apiFetch(instUrl("/cli/execute"), {
        method: "POST",
        body: JSON.stringify({ command_id, args, mock: isMockSelected() }),
      });
      $("cli-meta").innerHTML = `
        <span class="badge ${res.ok ? "badge-ok" : "badge-danger"}">exit=${esc(res.exit_code)}</span>
        &nbsp;<span class="mono">${esc(res.executed_command)}</span>
        &middot; ${esc(res.duration_ms)} ms &middot; ${res.mock_mode ? "mock" : "live"}
      `;
      $("cli-output").textContent = res.output || "(no output)";
      await refreshAdminTab();
    } catch (err) {
      $("cli-meta").innerHTML = `<span class="badge badge-danger">BLOCKED / ERROR</span> ${esc(err.message)}`;
      $("cli-output").textContent = err.message;
    }
  }

  async function refreshAuthStatus() {
    try {
      const me = await apiFetch("/api/v1/auth/me");
      state.auth = me;
      if (me.authenticated && me.user) {
        $("user-label").textContent = `${me.user.username} (${me.user.role}${me.user.source === "cyberark_psm" ? " · CyberArk" : ""})`;
      } else {
        $("user-label").textContent = "Not signed in";
        if (me.auth_enabled) $("login-modal").classList.add("open");
      }
    } catch (_) {}
  }

  async function submitLogin() {
    const username = $("login-username").value.trim();
    const password = $("login-password").value;
    $("login-error").textContent = "";
    try {
      const res = await apiFetch("/api/v1/auth/login", {
        method: "POST",
        body: JSON.stringify({ username, password }),
      });
      $("login-modal").classList.remove("open");
      $("login-password").value = "";
      showToast(`Signed in as ${res.user.username} (${res.user.role})`);
      await Promise.all([refreshAuthStatus(), refreshCliCatalog(), refreshAdminTab()]);
    } catch (err) {
      $("login-error").textContent = err.message;
    }
  }

  async function submitLogout() {
    try {
      await apiFetch("/api/v1/auth/logout", { method: "POST" });
      $("login-modal").classList.remove("open");
      showToast("Signed out");
      await Promise.all([refreshAuthStatus(), refreshCliCatalog(), refreshAdminTab()]);
    } catch (err) {
      showToast(`Logout error: ${err.message}`);
    }
  }

  async function refreshAdminTab() {
    if (hasActiveInstance()) {
      // Load Alert Config
      try {
        const ac = await apiFetch(instUrl("/alerts/config"));
        const a = ac.alerts || {};
        $("alert-enabled").value = String(Boolean(a.enabled));
        $("alert-smtp-host").value = a.smtp_host || "smtp.corp.local";
        $("alert-smtp-port").value = a.smtp_port || 587;
        $("alert-to").value = (a.to_addrs || []).join(", ");
        $("alert-suppress-fp").value = String(a.suppress_false_positives !== false);
      } catch (_) {}

      // Load RFC 5424 Syslog Config
      try {
        const sc = await apiFetch(instUrl("/syslog/config"));
        const s = sc.syslog || {};
        $("syslog-enabled").value = String(Boolean(s.enabled));
        $("syslog-host").value = s.host || "127.0.0.1";
        $("syslog-port").value = s.port || 514;
        $("syslog-proto").value = s.protocol || "udp";
        $("syslog-framing").value = s.tcp_framing || "octet";
        $("syslog-severity").value = s.min_severity || "info";
      } catch (_) {}

      // Load Startup Login & Monitoring Poller Config/Status
      try {
        const mc = await apiFetch(instUrl("/monitoring/config"));
        renderMonitoringStatus(mc);
      } catch (_) {}
    }

    // Load RBAC Users, Vault & Audit Log (requires admin permission)
    try {
      const [usersResp, vaultResp, auditResp] = await Promise.all([
        apiFetch("/api/v1/admin/users"),
        apiFetch("/api/v1/admin/vault/secrets"),
        apiFetch("/api/v1/admin/audit-log?limit=25"),
      ]);
      const users = usersResp.users || [];
      $("admin-users-table").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead><tr><th>Username</th><th>Role</th><th>Status / CyberArk</th><th>Last Login</th><th>Actions</th></tr></thead>
            <tbody>
              ${users.map((u) => `
                <tr>
                  <td class="mono"><strong>${esc(u.username)}</strong><br><span style="font-size:11px;color:var(--ink-subtle);">${esc(u.display_name)}</span></td>
                  <td><span class="badge ${u.role === "admin" ? "badge-danger" : u.role === "viewer" ? "badge-neutral" : "badge-cloud"}">${esc(u.role)}</span></td>
                  <td class="mono">${u.is_locked ? `<span class="badge badge-danger">LOCKED</span>` : u.disabled ? `<span class="badge badge-warn">DISABLED</span>` : `<span class="badge badge-ok">ACTIVE</span>`} ${u.cyberark_managed ? `<span class="badge badge-cloud">CyberArk</span>` : ""}</td>
                  <td class="mono" style="font-size:12px;">${esc(u.last_login_at ? new Date(u.last_login_at).toLocaleString() : "never")}</td>
                  <td>
                    <button class="btn btn-secondary btn-sm" type="button" data-unlock-user="${esc(u.username)}">Unlock</button>
                    <button class="btn btn-secondary btn-sm" type="button" data-reset-user="${esc(u.username)}">Reset Pwd</button>
                  </td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      `;
      $("admin-users-table").querySelectorAll("button[data-unlock-user]").forEach((btn) => {
        btn.addEventListener("click", async () => {
          try {
            await apiFetch(`/api/v1/admin/users/${encodeURIComponent(btn.dataset.unlockUser)}/unlock`, { method: "POST" });
            showToast(`Unlocked user '${btn.dataset.unlockUser}'`);
            await refreshAdminTab();
          } catch (e) { showToast(e.message); }
        });
      });
      $("admin-users-table").querySelectorAll("button[data-reset-user]").forEach((btn) => {
        btn.addEventListener("click", async () => {
          try {
            const r = await apiFetch(`/api/v1/admin/users/${encodeURIComponent(btn.dataset.resetUser)}/reset-password`, {
              method: "POST",
              body: JSON.stringify({}),
            });
            $("admin-users-banner").innerHTML = `<div class="anomaly-item" style="margin-bottom:10px;"><strong>Temporary Password for ${esc(btn.dataset.resetUser)}:</strong> <code class="mono">${esc(r.generated_password)}</code> (copy now — shown once!)</div>`;
            await refreshAdminTab();
          } catch (e) { showToast(e.message); }
        });
      });

      const secrets = vaultResp.secrets || [];
      $("admin-vault-box").innerHTML = `
        <div class="anomaly-item" style="margin-bottom:10px;">
          <div><strong>Vault Encryption:</strong> <span class="badge badge-ok">${esc(vaultResp.encryption_algorithm)}</span> &middot; <span class="mono">${esc(vaultResp.auth_db_path)}</span> &middot; Vaulted Secrets: <strong>${secrets.length}</strong></div>
          <div style="margin-top:6px;"><strong>Local Break-Glass Admin Recovery (if all admins locked out):</strong></div>
          <pre class="snippet-code" style="margin-top:4px;">${esc(vaultResp.breakglass_command)}</pre>
          <div style="margin-top:6px;font-size:12px;color:var(--ink-muted);">
            <strong>CyberArk PAM Integration:</strong> PSM WebForm IDs (<code class="mono">#login-username</code>, <code class="mono">#login-password</code>, <code class="mono">#btn-login-submit</code>) &middot;
            CPM Rotation Endpoints: <code class="mono">POST /api/v1/cyberark/verify</code>, <code class="mono">/rotate-password</code>, <code class="mono">/reconcile</code>
          </div>
          <div id="cyberark-launch-link-out" style="margin-top:6px;"></div>
        </div>
      `;

      const entries = auditResp.entries || [];
      $("admin-audit-table").innerHTML = entries.length ? `
        <div class="table-wrap">
          <table>
            <thead><tr><th>Time</th><th>Actor / Role</th><th>Action</th><th>Target</th><th>Outcome</th><th>Detail</th></tr></thead>
            <tbody>
              ${entries.map((e) => `
                <tr>
                  <td class="mono" style="font-size:11.5px;">${esc(new Date(e.timestamp).toLocaleString())}</td>
                  <td class="mono">${esc(e.actor)} (${esc(e.actor_role)})</td>
                  <td class="mono">${esc(e.action)}</td>
                  <td class="mono">${esc(e.target)}</td>
                  <td><span class="badge ${e.outcome === "success" ? "badge-ok" : "badge-danger"}">${esc(e.outcome)}</span></td>
                  <td class="reason-text">${esc(e.detail)}</td>
                </tr>
              `).join("")}
            </tbody>
          </table>
        </div>
      ` : `<div class="empty-state">No audit events recorded yet.</div>`;
    } catch (err) {
      $("admin-users-table").innerHTML = `<div class="empty-state">Admin role required to manage users, vault &amp; audit log (${esc(err.message)}).</div>`;
      $("admin-vault-box").innerHTML = "";
      $("admin-audit-table").innerHTML = "";
    }
  }

  async function createRbacUser() {
    const username = $("new-user-name").value.trim();
    if (!username) { showToast("Enter a username"); return; }
    const password = $("new-user-pass").value || null;
    try {
      const res = await apiFetch("/api/v1/admin/users", {
        method: "POST",
        body: JSON.stringify({
          username,
          display_name: $("new-user-display").value.trim(),
          role: $("new-user-role").value,
          password,
          cyberark_managed: $("new-user-ca").value === "true",
        }),
      });
      $("new-user-name").value = "";
      $("new-user-display").value = "";
      $("new-user-pass").value = "";
      if (res.generated_password) {
        $("admin-users-banner").innerHTML = `<div class="anomaly-item" style="margin-bottom:10px;"><strong>Created '${esc(username)}' (${esc(res.user.role)}):</strong> One-time password <code class="mono">${esc(res.generated_password)}</code></div>`;
      }
      showToast(`Created user '${username}' (${res.user.role})`);
      await refreshAdminTab();
    } catch (err) {
      showToast(`Create user failed: ${err.message}`);
    }
  }

  async function saveAlertConfig() {
    const to_addrs = $("alert-to").value.split(",").map((x) => x.trim()).filter(Boolean);
    try {
      await apiFetch(instUrl("/alerts/config"), {
        method: "PUT",
        body: JSON.stringify({
          enabled: $("alert-enabled").value === "true",
          smtp_host: $("alert-smtp-host").value.trim() || "localhost",
          smtp_port: parseInt($("alert-smtp-port").value, 10) || 25,
          to_addrs,
          suppress_false_positives: $("alert-suppress-fp").value === "true",
          daily_once: true,
        }),
      });
      showToast(`Saved email alert config (${to_addrs.length} watcher(s))`);
    } catch (err) {
      showToast(`Save alert config failed: ${err.message}`);
    }
  }

  async function triggerAlert(dryRun) {
    const to_addrs = $("alert-to").value.split(",").map((x) => x.trim()).filter(Boolean);
    try {
      const res = await apiFetch(instUrl("/alerts/send"), {
        method: "POST",
        body: JSON.stringify({
          dry_run: dryRun,
          force: true,
          to_addrs_override: to_addrs.length ? to_addrs : ["backup-admin@corp.local"],
          mock: isMockSelected(),
        }),
      });
      const ev = res.evaluation;
      $("alert-preview-box").innerHTML = `
        <div class="anomaly-item">
          <div class="anomaly-head">
            <div><span class="badge badge-cloud">DAILY EMAIL DIGEST PREVIEW</span> <strong class="mono">${esc(ev.subject)}</strong></div>
            <span class="badge badge-ok">Genuine Fails: ${esc(ev.genuine_failures_count)} &middot; Suppressed False-Positives: ${esc(ev.suppressed_false_positives_count)}</span>
          </div>
          <pre class="json-viewer" style="margin-top:8px;">${esc(ev.text_body)}</pre>
        </div>
      `;
      showToast(ev.send_message || "Email preview generated");
    } catch (err) {
      showToast(`Alert preview failed: ${err.message}`);
    }
  }

  async function generateCyberArkLaunchLink() {
    try {
      const res = await apiFetch("/api/v1/cyberark/launch-token", {
        method: "POST",
        body: JSON.stringify({
          username: (state.auth && state.auth.user && state.auth.user.username) || "admin",
          target_instance: state.activeInstanceId || "nw-prod-1",
          ttl_seconds: 60,
        }),
      });
      const fullUrl = `${window.location.origin}${res.launch_url_path}`;
      const el = $("cyberark-launch-link-out");
      if (el) {
        el.innerHTML = `<div class="mono" style="font-size:12px;"><strong>Single-Use CyberArk PSM Launch URL (60s TTL):</strong> <a href="${esc(fullUrl)}">${esc(fullUrl)}</a></div>`;
      }
      showToast("Issued single-use 60s CyberArk PSM launch token");
    } catch (err) {
      showToast(`CyberArk launch token failed: ${err.message}`);
    }
  }

  async function handleCyberArkTokenLaunchIfPresent() {
    const params = new URLSearchParams(window.location.search);
    const caToken = params.get("cyberark_token");
    if (!caToken) return;
    try {
      const res = await apiFetch(`/api/v1/cyberark/launch?token=${encodeURIComponent(caToken)}`);
      if (res.target_instance) state.activeInstanceId = res.target_instance;
      window.history.replaceState({}, document.title, "/");
      showToast(`CyberArk PSM launched session for ${res.user.username} (${res.user.role})`);
    } catch (err) {
      showToast(`CyberArk launch failed: ${err.message}`);
    }
  }

  function fmtBytes(n) {
    const b = Number(n || 0);
    if (b <= 0) return "0 B";
    const gib = b / (1024 ** 3);
    if (gib >= 0.1) return `${gib.toFixed(2)} GiB`;
    const mib = b / (1024 ** 2);
    if (mib >= 0.1) return `${mib.toFixed(2)} MiB`;
    const kib = b / 1024;
    if (kib >= 0.1) return `${kib.toFixed(1)} KiB`;
    return `${b} B`;
  }

  function renderVerificationSection(verifs) {
    const items = verifs || [];
    const okCnt = items.filter((v) => v.verdict === "CONFIRMED_SUCCESS").length;
    const warnNoFile = items.filter((v) => v.verdict === "WARN_SUCCESS_NO_FILE").length;
    const warnFailHas = items.filter((v) => v.verdict === "WARN_FAIL_BUT_FILE_EXISTS").length;
    const critIssue = items.filter((v) => v.verdict === "CONFIRMED_ISSUE").length;

    $("verification-kpis").innerHTML = `
      <div class="health-kpi-card">
        <span>Confirmed Issue (Fail + No File)</span>
        <strong style="color:${critIssue ? "var(--danger)" : "var(--ok)"};">${critIssue}</strong>
        <small>Real backup outage — 0 usable bytes</small>
      </div>
      <div class="health-kpi-card">
        <span>Warn: Success But No File / 0B</span>
        <strong style="color:${warnNoFile ? "var(--warn)" : "var(--ink)"};">${warnNoFile}</strong>
        <small>Warn only — inspect before declaring outage</small>
      </div>
      <div class="health-kpi-card">
        <span>Warn: Failed But File Exists</span>
        <strong style="color:${warnFailHas ? "var(--warn)" : "var(--ink)"};">${warnFailHas}</strong>
        <small>Warn only — do not assume safe</small>
      </div>
      <div class="health-kpi-card">
        <span>Confirmed Success (Non-Zero + TS)</span>
        <strong style="color:var(--ok);">${okCnt}</strong>
        <small>Verified size &gt; 0 &amp; file timestamp</small>
      </div>
    `;

    if (!items.length) {
      $("verification-table").innerHTML = `<div class="empty-state">No recent backup outcomes verified yet. Click Dry-Run or Login &amp; Poll Now.</div>`;
      return;
    }

    $("verification-table").innerHTML = `
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>4-Quadrant Verdict</th>
              <th>Client / Saveset</th>
              <th>NW Status</th>
              <th>Files (Non-Zero)</th>
              <th>Actual Size &amp; Timestamp</th>
              <th>Verification Detail &amp; Sample Files</th>
            </tr>
          </thead>
          <tbody>
            ${items.map((v) => {
              const bCls = v.verdict === "CONFIRMED_ISSUE"
                ? "badge-danger"
                : v.severity === "WARNING"
                  ? "badge-warn"
                  : "badge-ok";
              const tsStr = v.latest_file_timestamp
                ? new Date(v.latest_file_timestamp).toLocaleString()
                : "No file timestamp";
              const samples = (v.sample_files || []).length
                ? `<div class="mono" style="font-size:11px;color:var(--ink-subtle);margin-top:4px;">${v.sample_files.map((s) => esc(s)).join("<br>")}</div>`
                : "";
              return `
                <tr>
                  <td><span class="badge ${bCls}">${esc(v.verdict)}</span></td>
                  <td class="mono"><strong>${esc(v.client)}</strong><br><span style="font-size:11px;color:var(--ink-subtle);">${esc(v.policy_name)} / ${esc(v.saveset_name)}</span></td>
                  <td class="mono">${esc(v.nw_reported_status).toUpperCase()}</td>
                  <td class="mono">${esc(v.nonzero_file_count)} / ${esc(v.file_count)}</td>
                  <td class="mono"><strong>${fmtBytes(v.total_file_bytes)}</strong><br><span style="font-size:11px;color:var(--ink-subtle);">${esc(tsStr)}</span></td>
                  <td class="reason-text">${esc(v.summary)}${samples}</td>
                </tr>
              `;
            }).join("")}
          </tbody>
        </table>
      </div>
    `;
  }

  function renderPolicyTrendsSection(trends) {
    const list = trends || [];
    if (!list.length) {
      $("trends-svg-chart").innerHTML = `<div class="empty-state">No policy backup trend data available yet.</div>`;
      $("trends-policies-table").innerHTML = "";
      return;
    }

    const palette = ["#2563eb", "#0ea5e9", "#10b981", "#f59e0b", "#8b5cf6", "#ec4899", "#14b8a6", "#f97316"];
    const days = (list[0].daily_points || []).map((p) => p.date);
    const numDays = days.length || 1;
    const dayTotals = days.map((_, idx) =>
      list.reduce((sum, pol) => sum + Number((pol.daily_points[idx] || {}).logical_gib || 0), 0)
    );
    const maxDayVal = Math.max(10, ...dayTotals);

    const svgW = 860;
    const svgH = 250;
    const padL = 56;
    const padR = 16;
    const padT = 18;
    const padB = 34;
    const plotW = svgW - padL - padR;
    const plotH = svgH - padT - padB;
    const colW = plotW / numDays;
    const barW = Math.max(10, Math.min(34, colW * 0.66));

    // Grid lines
    let gridSvg = "";
    for (let i = 0; i <= 4; i++) {
      const val = (maxDayVal * i) / 4;
      const y = padT + plotH - (plotH * i) / 4;
      gridSvg += `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${svgW - padR}" y2="${y.toFixed(1)}" stroke="#cbd5e1" stroke-dasharray="3,3" stroke-width="1" />`;
      gridSvg += `<text x="${padL - 8}" y="${(y + 4).toFixed(1)}" text-anchor="end" font-size="10.5" fill="#64748b" font-family="monospace">${val.toFixed(0)}G</text>`;
    }

    // Stacked bars
    let barsSvg = "";
    days.forEach((dStr, dIdx) => {
      const x = padL + dIdx * colW + (colW - barW) / 2;
      let yCursor = padT + plotH;
      list.forEach((pol, pIdx) => {
        const pt = (pol.daily_points || [])[dIdx] || { logical_gib: 0, backup_count: 0 };
        const val = Number(pt.logical_gib || 0);
        if (val <= 0) return;
        const h = (val / maxDayVal) * plotH;
        yCursor -= h;
        const color = palette[pIdx % palette.length];
        barsSvg += `
          <rect x="${x.toFixed(1)}" y="${yCursor.toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(1, h).toFixed(1)}" fill="${color}" rx="2">
            <title>${esc(pol.policy_name)} (${esc(dStr)}): ${val.toFixed(1)} GiB logical (${pt.backup_count} backups)</title>
          </rect>
        `;
      });
      const label = dStr.slice(5); // MM-DD
      const showLabel = numDays <= 16 || dIdx % 2 === 0 || dIdx === numDays - 1;
      if (showLabel) {
        barsSvg += `<text x="${(x + barW / 2).toFixed(1)}" y="${svgH - 12}" text-anchor="middle" font-size="10" fill="#475569" font-family="monospace">${esc(label)}</text>`;
      }
    });

    const legendHtml = list.map((pol, pIdx) => `
      <span style="display:inline-flex;align-items:center;gap:6px;margin-right:14px;font-size:12px;">
        <span style="display:inline-block;width:11px;height:11px;border-radius:3px;background:${palette[pIdx % palette.length]};"></span>
        <strong class="mono">${esc(pol.policy_name)}</strong>
        <span class="mono" style="color:var(--ink-subtle);">(${Number(pol.total_window_logical_gib || 0).toFixed(0)} GiB)</span>
      </span>
    `).join("");

    $("trends-svg-chart").innerHTML = `
      <div style="margin-bottom:8px;display:flex;flex-wrap:wrap;gap:6px;">${legendHtml}</div>
      <svg viewBox="0 0 ${svgW} ${svgH}" width="100%" height="${svgH}" role="img" aria-label="14-day policy backup size trend chart">
        ${gridSvg}
        ${barsSvg}
      </svg>
    `;

    $("trends-policies-table").innerHTML = `
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Protection Policy</th>
              <th>Schedules / Clients</th>
              <th>Latest Day</th>
              <th>Avg / Day</th>
              <th>Peak Day</th>
              <th>Window Total (Logical)</th>
              <th>Est. Post-Comp</th>
              <th>2nd Wk vs 1st Wk</th>
            </tr>
          </thead>
          <tbody>
            ${list.map((t) => {
              const dirCls = t.trend_direction === "up" ? "badge-warn" : t.trend_direction === "down" ? "badge-ok" : "badge-neutral";
              const arrow = t.trend_direction === "up" ? "&#9650;" : t.trend_direction === "down" ? "&#9660;" : "&#8212;";
              return `
                <tr>
                  <td class="mono"><strong>${esc(t.policy_name)}</strong><br><span style="font-size:11px;color:var(--ink-subtle);">${esc((t.workflows || []).join(", "))}</span></td>
                  <td class="mono">${esc(t.schedule_count)} sched &middot; ${esc(t.clients_count)} client(s)</td>
                  <td class="mono">${fmtGiB(t.latest_day_logical_gib)}</td>
                  <td class="mono">${fmtGiB(t.avg_daily_logical_gib)}</td>
                  <td class="mono">${fmtGiB(t.peak_daily_logical_gib)}</td>
                  <td class="mono"><strong>${fmtGiB(t.total_window_logical_gib)}</strong></td>
                  <td class="mono">${fmtGiB(t.total_window_post_comp_gib)}</td>
                  <td><span class="badge ${dirCls}">${arrow} ${Number(t.delta_pct_vs_avg || 0) >= 0 ? "+" : ""}${Number(t.delta_pct_vs_avg || 0).toFixed(1)}%</span></td>
                </tr>
              `;
            }).join("")}
          </tbody>
        </table>
      </div>
    `;
  }

  async function refreshTenantTrendsTable() {
    try {
      const days = parseInt($("trends-window-select").value, 10) || 14;
      const data = await apiFetch(`/api/v1/trends/tenants?days=${days}`);
      const tenants = data.tenants || [];
      if (!tenants.length) {
        $("trends-tenants-table").innerHTML = `<div class="empty-state">No managed tenants found.</div>`;
        return;
      }
      $("trends-tenants-table").innerHTML = `
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Tenant / Instance</th>
                <th>Policies / Schedules</th>
                <th>Latest Day Size</th>
                <th>${esc(days)}d Logical Total</th>
                <th>${esc(days)}d Post-Comp</th>
                <th>Verified Backup Health</th>
              </tr>
            </thead>
            <tbody>
              ${tenants.map((tn) => {
                const vc = tn.verification_counts || {};
                const warnCnt = (vc.warn_success_no_file || 0) + (vc.warn_fail_but_file_exists || 0);
                return `
                  <tr>
                    <td class="mono"><strong>${esc(tn.instance_id)}</strong><br><span style="font-size:11px;color:var(--ink-subtle);">${esc(tn.display_name)}</span></td>
                    <td class="mono">${esc(tn.policies_count)} policies &middot; ${esc(tn.total_schedules)} sched</td>
                    <td class="mono">${fmtGiB(tn.latest_day_logical_gib)}</td>
                    <td class="mono"><strong>${fmtGiB(tn.total_window_logical_gib)}</strong></td>
                    <td class="mono">${fmtGiB(tn.total_window_post_comp_gib)}</td>
                    <td>
                      <span class="badge ${vc.confirmed_issue ? "badge-danger" : "badge-ok"}">Issue: ${esc(vc.confirmed_issue || 0)}</span>
                      <span class="badge ${warnCnt ? "badge-warn" : "badge-neutral"}">Warn: ${esc(warnCnt)}</span>
                      <span class="badge badge-ok">OK: ${esc(vc.confirmed_success || 0)}</span>
                    </td>
                  </tr>
                `;
              }).join("")}
            </tbody>
          </table>
        </div>
      `;
    } catch (_) {}
  }

  async function refreshTrendsTab() {
    try {
      const days = parseInt($("trends-window-select").value, 10) || 14;
      const [polData] = await Promise.all([
        apiFetch(instUrl(`/trends/policies?days=${days}&mock=${isMockSelected()}`)),
        refreshTenantTrendsTable(),
      ]);
      renderVerificationSection(polData.backup_verifications || []);
      renderPolicyTrendsSection(polData.policy_trends || []);
      const vc = polData.verification_counts || {};
      $("count-trends").textContent = String((vc.confirmed_issue || 0) + (vc.warn_success_no_file || 0) + (vc.warn_fail_but_file_exists || 0));
      showToast(`Loaded ${days}-day trends & backup file verifications`);
    } catch (err) {
      showToast(`Failed to refresh trends: ${err.message}`);
    }
  }

  async function saveSyslogConfig() {
    try {
      const res = await apiFetch(instUrl("/syslog/config"), {
        method: "PUT",
        body: JSON.stringify({
          enabled: $("syslog-enabled").value === "true",
          host: $("syslog-host").value.trim() || "127.0.0.1",
          port: parseInt($("syslog-port").value, 10) || 514,
          protocol: $("syslog-proto").value,
          tcp_framing: $("syslog-framing").value,
          min_severity: $("syslog-severity").value,
        }),
      });
      const s = res.syslog || {};
      showToast(`RFC 5424 Syslog ${s.enabled ? "ENABLED" : "DISABLED"} (${s.protocol}://${s.host}:${s.port})`);
    } catch (err) {
      showToast(`Save syslog failed: ${err.message}`);
    }
  }

  async function testSyslog(dryRun) {
    try {
      const res = await apiFetch(instUrl("/syslog/test"), {
        method: "POST",
        body: JSON.stringify({ dry_run: dryRun, severity: "info" }),
      });
      $("syslog-preview-box").innerHTML = `
        <div class="anomaly-item">
          <div class="anomaly-head">
            <div>
              <span class="badge ${res.ok ? "badge-ok" : "badge-danger"}">${dryRun ? "RFC 5424 PREVIEW" : res.ok ? "SENT RFC 5424" : "SEND FAILED"}</span>
              <span class="mono" style="margin-left:8px;font-size:12px;">${esc(res.reason)}</span>
            </div>
          </div>
          <pre class="snippet-code" style="margin-top:6px;">${esc(res.rfc5424_message)}</pre>
        </div>
      `;
      showToast(res.reason);
    } catch (err) {
      showToast(`Syslog test failed: ${err.message}`);
    }
  }

  function renderMonitoringStatus(mc) {
    if (!mc) return;
    const c = mc.config || {};
    const st = mc.state || {};
    $("mon-enabled").value = String(c.enabled !== false);
    $("mon-login-startup").value = String(c.login_on_startup !== false);
    $("mon-interval").value = c.poll_interval_minutes ?? 60;
    $("mon-trend-days").value = c.trend_window_days ?? 14;
    $("mon-verify-files").value = String(c.verify_backup_files !== false);
    $("mon-emit-syslog").value = String(c.emit_syslog_on_poll !== false);

    const loginBadge = st.last_login_ok === true
      ? `<span class="badge badge-ok">LOGIN VERIFIED</span>`
      : st.last_login_ok === false
        ? `<span class="badge badge-danger">LOGIN FAILED</span>`
        : `<span class="badge badge-neutral">NOT YET POLLED</span>`;
    $("mon-status-box").innerHTML = `
      <div class="anomaly-item" style="margin-bottom:8px;">
        <div>
          ${loginBadge}
          <span class="mono" style="margin-left:8px;font-size:12px;">
            Polls: <strong>${esc(st.poll_count || 0)}</strong> &middot;
            Last Login: ${esc(st.last_login_verified_at ? new Date(st.last_login_verified_at).toLocaleString() : "never")} &middot;
            Status: ${esc(st.last_poll_status || "never")}
          </span>
        </div>
        ${st.last_login_message ? `<div class="reason-text" style="margin-top:4px;">${esc(st.last_login_message)}</div>` : ""}
      </div>
    `;
  }

  async function saveMonitoringConfig() {
    try {
      const res = await apiFetch(instUrl("/monitoring/config"), {
        method: "PUT",
        body: JSON.stringify({
          enabled: $("mon-enabled").value === "true",
          login_on_startup: $("mon-login-startup").value === "true",
          poll_interval_minutes: parseInt($("mon-interval").value, 10) || 0,
          trend_window_days: parseInt($("mon-trend-days").value, 10) || 14,
          verify_backup_files: $("mon-verify-files").value === "true",
          emit_syslog_on_poll: $("mon-emit-syslog").value === "true",
        }),
      });
      renderMonitoringStatus(res);
      showToast("Saved startup login & periodic monitoring poller settings");
    } catch (err) {
      showToast(`Save polling config failed: ${err.message}`);
    }
  }

  async function pollMonitoringNow() {
    try {
      const res = await apiFetch(instUrl("/monitoring/poll-now"), {
        method: "POST",
        body: JSON.stringify({ mock: isMockSelected() }),
      });
      if (res.monitoring_status) renderMonitoringStatus(res.monitoring_status);
      showToast(
        res.login_ok
          ? `Login verified & polled (${res.verifications_total} verified, ${res.verifications_confirmed_issue} issue, ${res.policies_trended} policies)`
          : `Login failed: ${res.login_message}`
      );
      await Promise.all([refreshTrendsTab(), refreshDbState(), refreshInstanceList()]);
    } catch (err) {
      showToast(`Poll failed: ${err.message}`);
    }
  }

  function renderImmutabilityFindingCards(items, emptyText) {
    if (!items || !items.length) {
      return `<div class="empty-state">${esc(emptyText)}</div>`;
    }
    return `
      <div class="anomaly-list">
        ${items.map((f) => {
          const sevBadge = f.severity === "CRITICAL" ? "badge-danger" : "badge-warn";
          const modeBadge = f.retention_lock_mode === "compliance"
            ? "badge-danger"
            : f.retention_lock_mode === "governance"
              ? "badge-cloud"
              : "badge-neutral";
          const minStr = f.mtree_min_days != null ? `${f.mtree_min_days}d` : "n/a";
          const maxStr = f.mtree_max_days != null ? `${f.mtree_max_days}d` : "n/a";
          const defStr = f.dd_default_retention_days != null ? `${f.dd_default_retention_days}d` : "n/a";
          const choices = [f.resolution_action, ...(f.alternative_actions || [])].filter(Boolean);
          const strategySelect = choices.length > 1
            ? `<select class="imm-strategy-select" data-finding-id="${esc(f.finding_id)}" style="width:auto;min-width:210px;">
                 ${choices.map((act) => `<option value="${esc(act)}">${esc(act)}</option>`).join("")}
               </select>`
            : "";
          const actionBtns = f.can_auto_resolve
            ? `<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
                 ${strategySelect}
                 <button class="btn btn-secondary btn-sm" type="button" data-imm-preview="${esc(f.finding_id)}">Dry-Run</button>
                 <button class="btn btn-primary btn-sm" type="button" data-imm-resolve="${esc(f.finding_id)}">Resolve</button>
               </div>`
            : `<span class="badge badge-neutral">Manual / Compliance Guard</span>`;

          return `
            <div class="anomaly-item">
              <div class="anomaly-head">
                <div>
                  <span class="badge ${sevBadge}">${esc(f.severity)}</span>
                  <span class="badge ${modeBadge}" style="margin-left:4px;">${esc((f.retention_lock_mode || "disabled").toUpperCase())}</span>
                  <strong class="mono" style="margin-left:8px;">${esc(f.finding_id)} · ${esc(f.dd_name)}:${esc(f.mtree_path)}</strong>
                  <span class="mono" style="color:var(--ink-subtle);font-size:12px;margin-left:8px;">${esc(f.issue_code)}</span>
                </div>
                ${actionBtns}
              </div>
              <div class="mono" style="font-size:12px;margin:6px 0;color:var(--ink-muted);">
                NW Policy (${esc(f.policy_name)}/${esc(f.workflow_name)}): <strong>${esc(f.nw_retention_days)}d</strong> &middot;
                DD MTree Min..Max: <strong>${esc(minStr)} .. ${esc(maxStr)}</strong> &middot;
                DD Own/Auto: <strong>${esc(defStr)}</strong> &middot;
                Blocked/Reclaimable: <strong>${Number(f.reclaimable_or_blocked_gib || 0).toLocaleString()} GiB</strong>
                ${f.earliest_unlock_at ? ` &middot; Earliest Unlock: <strong>${esc(new Date(f.earliest_unlock_at).toLocaleString())}</strong>` : ""}
              </div>
              <div class="reason-text" style="max-width:none;">${esc(f.summary)}</div>
              <div class="reason-text" style="max-width:none;color:var(--ink-subtle);margin-top:4px;"><strong>Root Cause:</strong> ${esc(f.root_cause)}</div>
              ${(f.resolution_steps || []).length ? `
                <ol class="incident-runbook" style="margin-top:8px;">
                  ${f.resolution_steps.map((s) => `<li>${esc(s)}</li>`).join("")}
                </ol>
              ` : ""}
              ${(f.exact_commands || []).length ? `
                <pre class="snippet-code" style="margin-top:8px;">${esc(f.exact_commands.join("\n"))}</pre>
              ` : ""}
            </div>
          `;
        }).join("")}
      </div>
    `;
  }

  function renderImmutabilityTab(compAnomalies, immFindings) {
    const comps = compAnomalies || [];
    const findings = immFindings || [];
    const mismatches = findings.filter((f) => f.category === "POLICY_MISMATCH");
    const stalled = findings.filter((f) => f.category === "MATCH_CLEANUP_STALLED");
    const totalBlocked = findings.reduce((acc, f) => acc + Number(f.reclaimable_or_blocked_gib || 0), 0);
    const totalWastedComp = comps.reduce((acc, c) => acc + Number(c.wasted_post_comp_gib || 0), 0);

    $("count-immutability").textContent = String(comps.length + findings.length);
    $("immutability-kpis").innerHTML = `
      <div class="health-kpi-card">
        <span>Compression Inconsistencies</span>
        <strong>${comps.length}</strong>
        <small>~${totalWastedComp.toLocaleString(undefined, { maximumFractionDigits: 0 })} GiB extra physical</small>
      </div>
      <div class="health-kpi-card">
        <span>Policy Mismatches (NW vs DD)</span>
        <strong>${mismatches.length}</strong>
        <small>NW Expiry vs MTree Min/Max/Own</small>
      </div>
      <div class="health-kpi-card">
        <span>Policy Match — Cleanup Stalled</span>
        <strong>${stalled.length}</strong>
        <small>Snapshots / Locks / Clean / Orphans</small>
      </div>
      <div class="health-kpi-card">
        <span>Blocked / Reclaimable Space</span>
        <strong>${totalBlocked.toLocaleString(undefined, { maximumFractionDigits: 1 })} GiB</strong>
        <small>Across immutable MTrees</small>
      </div>
    `;

    if (!comps.length) {
      $("compression-anomalies-content").innerHTML = `<div class="empty-state">All MTrees and savesets show consistent compression ratios across peers.</div>`;
    } else {
      $("compression-anomalies-content").innerHTML = `
        <div class="anomaly-list">
          ${comps.map((c) => `
            <div class="anomaly-item">
              <div class="anomaly-head">
                <div>
                  <span class="badge ${c.severity === "CRITICAL" ? "badge-danger" : "badge-warn"}">${esc(c.severity)}</span>
                  <span class="badge badge-danger" style="margin-left:4px;">${esc(c.issue_code)}</span>
                  ${c.immutability_enabled ? `<span class="badge badge-cloud" style="margin-left:4px;">IMMUTABLE (${esc((c.retention_lock_mode || "").toUpperCase())})</span>` : ""}
                  <strong class="mono" style="margin-left:8px;">
                    ${c.scope === "mtree" ? `${esc(c.dd_name)}:${esc(c.mtree_path)}` : `${esc(c.client)}:${esc(c.saveset_name)}`}
                  </strong>
                </div>
                <div class="mono" style="font-size:12.5px;">
                  <strong>${Number(c.actual_comp_ratio).toFixed(2)}x</strong> vs peers <strong>${Number(c.peer_median_comp_ratio).toFixed(1)}x</strong>
                  (${Number(c.ratio_vs_peer_pct).toFixed(1)}%) &middot; Wasted <strong>~${Number(c.wasted_post_comp_gib).toLocaleString()} GiB</strong>
                </div>
              </div>
              <div class="reason-text" style="max-width:none;margin-top:6px;">${esc(c.summary)}</div>
              ${(c.probable_causes || []).length ? `
                <ul class="incident-runbook" style="margin-top:6px;">
                  ${c.probable_causes.map((x) => `<li><strong>Cause:</strong> ${esc(x)}</li>`).join("")}
                </ul>
              ` : ""}
              ${(c.recommended_actions || []).length ? `
                <ol class="incident-runbook" style="margin-top:6px;">
                  ${c.recommended_actions.map((x) => `<li>${esc(x)}</li>`).join("")}
                </ol>
              ` : ""}
            </div>
          `).join("")}
        </div>
      `;
    }

    $("immutability-mismatches-content").innerHTML = renderImmutabilityFindingCards(
      mismatches,
      "No NetWorker vs DD MTree Retention Lock min/max policy mismatches detected."
    );
    $("immutability-stalled-content").innerHTML = renderImmutabilityFindingCards(
      stalled,
      "No stalled MTree cleanups detected among matched retention policies."
    );

    // Wire per-card Dry-Run & Resolve buttons
    document.querySelectorAll("[data-imm-preview]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const fid = btn.getAttribute("data-imm-preview");
        const sel = document.querySelector(`.imm-strategy-select[data-finding-id="${fid}"]`);
        resolveImmutabilityAction({ finding_id: fid, resolve_all: false, apply: false, strategy_override: sel ? sel.value : null });
      });
    });
    document.querySelectorAll("[data-imm-resolve]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const fid = btn.getAttribute("data-imm-resolve");
        const sel = document.querySelector(`.imm-strategy-select[data-finding-id="${fid}"]`);
        resolveImmutabilityAction({ finding_id: fid, resolve_all: false, apply: true, strategy_override: sel ? sel.value : null });
      });
    });
  }

  async function refreshImmutabilityAudit() {
    if (!hasActiveInstance()) return;
    try {
      const res = await apiFetch(instUrl(`/immutability/audit?mock=${isMockSelected()}`));
      renderImmutabilityTab(res.compression_anomalies || [], res.immutability_findings || []);
      showToast(`Immutability audit refreshed (${res.compression_anomalies_count} comp, ${res.policy_mismatches_count} mismatch, ${res.stalled_cleanups_count} stalled)`);
    } catch (err) {
      showToast(`Immutability audit failed: ${err.message}`);
    }
  }

  async function resolveImmutabilityAction(opts) {
    if (!hasActiveInstance()) return;
    try {
      const res = await apiFetch(instUrl("/immutability/resolve"), {
        method: "POST",
        body: JSON.stringify({
          finding_id: opts.finding_id || null,
          resolve_all: Boolean(opts.resolve_all),
          apply: Boolean(opts.apply),
          strategy_override: opts.strategy_override || null,
          mock: isMockSelected(),
        }),
      });
      const items = res.resolutions || [];
      $("immutability-resolve-output").innerHTML = items.length
        ? items.map((r) => `
            <div class="anomaly-item" style="margin-bottom:6px;">
              <div>
                <span class="badge ${r.ok ? (r.executed ? "badge-ok" : "badge-cloud") : "badge-danger"}">
                  ${r.executed ? (r.ok ? "RESOLVED" : "FAILED") : "DRY-RUN PREVIEW"}
                </span>
                <strong class="mono" style="margin-left:8px;">${esc(r.finding_id)} &rarr; ${esc(r.action)}</strong>
                <span class="mono" style="margin-left:8px;font-size:12px;">${esc(r.dd_name)}:${esc(r.mtree_path)}</span>
              </div>
              <div class="reason-text" style="max-width:none;margin-top:4px;">${esc(r.summary)}</div>
              ${(r.actions_taken || []).length ? `<ul class="incident-runbook" style="margin-top:4px;">${r.actions_taken.map((a) => `<li>${esc(a)}</li>`).join("")}</ul>` : ""}
            </div>
          `).join("")
        : `<div class="empty-state">No auto-resolvable immutability findings remaining.</div>`;

      if (res.post_audit) {
        renderImmutabilityTab(res.post_audit.compression_anomalies || [], res.post_audit.immutability_findings || []);
      }
      showToast(opts.apply ? `Resolved ${res.resolved_count} immutability finding(s)` : `Previewed ${res.resolved_count} safe fix(es)`);
    } catch (err) {
      showToast(`Resolution failed: ${err.message}`);
    }
  }

  async function init() {
    bindEvents();
    if ($("btn-refresh-immutability")) {
      $("btn-refresh-immutability").addEventListener("click", refreshImmutabilityAudit);
    }
    if ($("btn-resolve-all-immutability-preview")) {
      $("btn-resolve-all-immutability-preview").addEventListener("click", () =>
        resolveImmutabilityAction({ resolve_all: true, apply: false })
      );
    }
    if ($("btn-resolve-all-immutability")) {
      $("btn-resolve-all-immutability").addEventListener("click", () =>
        resolveImmutabilityAction({ resolve_all: true, apply: true })
      );
    }
    await handleCyberArkTokenLaunchIfPresent();
    await refreshAuthStatus();
    await refreshInstanceList();
    await loadActiveInstanceConfig();
    await Promise.all([refreshCliCatalog(), refreshAdminTab()]);
    if (hasActiveInstance()) {
      await Promise.all([refreshDbState(), refreshSelfHealthAndMetrics()]);
      // Load latest historical run if one exists in persistent DB; never fabricate mock runs
      const runs = (state.dbState && state.dbState.recent_runs) || [];
      if (runs.length && runs[0].run_id) {
        await loadHistoricalRun(runs[0].run_id);
      }
    }
  }

  init();
})();
