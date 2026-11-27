/* Fault-injection console for the deterministic segment delivery demo. */
(() => {
  "use strict";

  const state = {
    selectedId: null,
    workers: [],
    requests: [],
    audit: null,
    detailAudit: null,
    busy: false,
  };

  const STATUS_LABELS = {
    queued: "排队",
    running: "运行中",
    completed: "完成",
    failed: "失败",
    pending: "待执行",
    dispatched: "已派发",
    delivered: "已交付",
    timed_out: "超时已 fence",
    timeout_after_delivery: "交付后超时",
    adopting: "接管中",
    adopted: "已接管",
  };

  const RECOVERY_LABELS = {
    normal_execute_once: "正常：一次执行完成",
    pending: "尚未执行",
    reexecute_slow_stage: "恢复：重新执行慢阶段",
    adopt_existing_intermediate: "恢复：接管已有中间值",
  };

  const $ = (selector) => document.querySelector(selector);

  function escapeHtml(value) {
    return String(value ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#039;");
  }

  function shortHash(value, n = 10) {
    return value ? String(value).slice(0, n) : "—";
  }

  function statusLabel(status) {
    return STATUS_LABELS[status] || status || "—";
  }

  async function api(path, options = {}) {
    const response = await fetch(path, {
      headers: { "Content-Type": "application/json" },
      ...options,
      body: options.body ? JSON.stringify(options.body) : undefined,
    });
    let data = {};
    try {
      data = await response.json();
    } catch (_err) {
      data = {};
    }
    if (!response.ok) {
      const error = new Error(data.error || `HTTP ${response.status}`);
      error.status = response.status;
      error.data = data;
      throw error;
    }
    return data;
  }

  function setPill(elementId, className, text) {
    const el = $(elementId);
    el.className = `pill ${className}`;
    el.textContent = text;
  }

  async function loadHealth() {
    try {
      const data = await api("/api/health");
      state.workers = data.workers || [];
      const healthy = data.healthy_workers;
      setPill("#coordinator-pill", "pill-ok", "coordinator 在线");
      setPill(
        "#worker-pill",
        healthy >= 2 ? "pill-ok" : healthy === 1 ? "pill-warn" : "pill-bad",
        `${healthy} 个健康 worker`
      );
      renderWorkers();
      renderWorkerOptions();
    } catch (err) {
      setPill("#coordinator-pill", "pill-bad", "coordinator 离线");
      setPill("#worker-pill", "pill-bad", "无 worker");
    }
  }

  function renderWorkers() {
    const root = $("#workers");
    if (!state.workers.length) {
      root.innerHTML = `<div class="hint">尚未注册 worker。使用 <span class="mono">python -m segment_delivery.launcher</span> 启动。</div>`;
      return;
    }
    root.innerHTML = state.workers
      .map((w) => {
        const cls = w.healthy ? "healthy" : "unhealthy";
        const text = w.healthy ? "healthy" : "heartbeat stale";
        return `
          <div class="worker">
            <span class="dot ${cls}" title="${escapeHtml(text)}"></span>
            <div>
              <strong>${escapeHtml(w.worker_id)}</strong>
              <small>pid=${escapeHtml(w.pid ?? "?")} · ${escapeHtml(w.base_url)}</small>
            </div>
            <span class="badge ${w.healthy ? "completed" : "failed"}">${escapeHtml(text)}</span>
          </div>`;
      })
      .join("");
  }

  function renderWorkerOptions() {
    const select = $("#target-worker");
    const current = select.value;
    const options = ['<option value="">自动/RR</option>'].concat(
      state.workers.map(
        (w) => `<option value="${escapeHtml(w.worker_id)}">${escapeHtml(w.worker_id)}${w.healthy ? "" : "（stale）"}</option>`
      )
    );
    select.innerHTML = options.join("");
    select.value = current;
  }

  async function loadRequests() {
    const data = await api("/api/requests");
    state.requests = (data.requests || []).sort((a, b) => a.req_no - b.req_no);
    if (!state.selectedId && state.requests.length) {
      state.selectedId = state.requests[state.requests.length - 1].request_id;
    }
    renderRequestRows();
    $("#consumer-target").textContent = state.selectedId
      ? `当前请求：${state.selectedId}`
      : "尚未选择请求。点击右侧请求行查看详情。";
  }

  function recoverySummary(req) {
    const choices = (req.stages || [])
      .filter((s) => s.recovery_choice)
      .map((s) => `${s.stage_idx}:${RECOVERY_LABELS[s.recovery_choice] || s.recovery_choice}`);
    return choices.length ? choices.join("；") : "—";
  }

  function renderRequestRows() {
    const tbody = $("#request-rows");
    if (!state.requests.length) {
      tbody.innerHTML = `<tr><td colspan="7" class="empty-state">还没有请求；用左侧按钮注入故障并发起。</td></tr>`;
      return;
    }
    tbody.innerHTML = state.requests
      .map((req) => {
        const seqs = Array.from({ length: req.output_count || 0 }, (_, i) => i + 1);
        const chips = seqs.map((seq) => `<span class="chip">${seq}</span>`).join("");
        const selected = req.request_id === state.selectedId ? "selected" : "";
        const check = req.final_checksum
          ? `<span class="badge completed" title="${escapeHtml(req.final_checksum)}">✓ ${escapeHtml(shortHash(req.final_checksum, 8))}</span>`
          : `<span class="badge ${req.status === "failed" ? "failed" : "queued"}">${statusLabel(req.status)}</span>`;
        return `
          <tr class="request-row ${selected}" data-id="${escapeHtml(req.request_id)}">
            <td><strong>${escapeHtml(req.request_id)}</strong><br><small class="muted">#${req.req_no}</small></td>
            <td>${escapeHtml(req.scenario || "自定义")}</td>
            <td><span class="badge ${escapeHtml(req.status)}">${escapeHtml(statusLabel(req.status))}</span></td>
            <td><div class="seq-chips">${chips || "—"}</div></td>
            <td class="mono">${req.returned_count || 0}/${req.output_count || 0} 返回<br>${req.acked_count || 0}/${req.output_count || 0} ACK</td>
            <td>${escapeHtml(recoverySummary(req))}</td>
            <td>${check}</td>
          </tr>`;
      })
      .join("");

    tbody.querySelectorAll(".request-row").forEach((row) => {
      row.addEventListener("click", () => {
        state.selectedId = row.dataset.id;
        renderRequestRows();
        loadDetail();
      });
    });
  }

  async function loadAuditAll() {
    try {
      const data = await api("/api/audit");
      state.audit = data;
      const count = data.reports.length;
      const failed = data.reports.filter((r) => !r.ok).length;
      if (!count) {
        setPill("#global-audit-pill", "pill-unknown", "暂无请求");
      } else if (failed) {
        setPill("#global-audit-pill", "pill-bad", `${failed}/${count} 个审计异常`);
      } else {
        setPill("#global-audit-pill", "pill-ok", `${count} 个请求顺序全部正确`);
      }
    } catch (err) {
      setPill("#global-audit-pill", "pill-bad", "审计接口错误");
    }
  }

  async function loadDetail() {
    const root = $("#request-detail");
    if (!state.selectedId) {
      root.innerHTML = `<div class="empty-state">选择一个请求以检查每段 attempt、worker 切换、中间值和输出序号。</div>`;
      return;
    }
    try {
      const [{ request: req }, auditData] = await Promise.all([
        api(`/api/requests/${state.selectedId}`),
        api(`/api/requests/${state.selectedId}/audit`).catch(() => ({ audit: null })),
      ]);
      state.detailAudit = auditData.audit;
      state._detailRequest = req;
      root.innerHTML = renderDetail(req, state.detailAudit);
    } catch (err) {
      root.innerHTML = `<div class="empty-state">详情加载失败：${escapeHtml(err.message)}</div>`;
    }
  }

  function renderSeqChips(req) {
    return req.outputs
      .map((out) => {
        const cls = out.acked ? "acked" : out.returned ? "returned" : "";
        const title = `seq=${out.seq}, return_count=${out.return_count}, acked=${!!out.acked}`;
        return `<span class="chip ${cls}" title="${escapeHtml(title)}">${out.seq}${out.acked ? "✓" : ""}</span>`;
      })
      .join("");
  }

  function renderDetail(req, audit) {
    const stages = req.stages.map((stage) => renderStageCard(stage, req)).join("");
    const outputRows = req.outputs
      .map(
        (out) => `
        <tr>
          <td><span class="chip ${out.acked ? "acked" : out.returned ? "returned" : ""}">${out.seq}</span></td>
          <td>${out.stage_idx}</td>
          <td class="mono" title="${escapeHtml(out.checksum)}">${escapeHtml(shortHash(out.checksum, 12))}</td>
          <td>${escapeHtml(out.worker_id)}<br><small class="muted">attempt ${out.attempt_no} / epoch ${out.epoch}</small></td>
          <td>${out.return_count} 次</td>
          <td>${out.acked ? "✓ 已 ACK" : out.returned ? "已返回待 ACK" : "未返回"}</td>
        </tr>`
      )
      .join("");

    const violations = audit?.violations?.length
      ? `<ul class="audit-violations">${audit.violations.map((v) => `<li>${escapeHtml(v)}</li>`).join("")}</ul>`
      : `<p class="hint">序号连续、幂等键唯一、无重复返回、ACK 游标未越界。</p>`;

    return `
      <div class="detail-head">
        <div>
          <h2>${escapeHtml(req.request_id)} · ${escapeHtml(req.scenario || "自定义请求")}</h2>
          <div class="detail-meta">
            <span class="badge ${escapeHtml(req.status)}">${escapeHtml(statusLabel(req.status))}</span>
            <span class="pill ${audit?.ok ? "pill-ok" : "pill-bad"}">${audit?.ok ? "顺序审计通过" : "审计异常"}</span>
            <span class="seq-chips">${renderSeqChips(req)}</span>
          </div>
        </div>
        <div class="checksum-line">
          expected ${escapeHtml(shortHash(req.expected_checksum, 18))}<br>
          actual&nbsp;&nbsp; ${escapeHtml(shortHash(req.final_checksum, 18))}
        </div>
      </div>

      <p class="hint">${escapeHtml(req.prompt)}</p>
      <div class="stage-grid">${stages}</div>

      <div class="detail-columns">
        <div class="subcard">
          <h3>请求内有序输出日志</h3>
          <div class="table-wrap">
            <table>
              <thead><tr><th>seq</th><th>段</th><th>checksum</th><th>来源</th><th>返回次数</th><th>消费者</th></tr></thead>
              <tbody>${outputRows || `<tr><td colspan="6" class="empty-state">尚无输出</td></tr>`}</tbody>
            </table>
          </div>
        </div>
        <div class="subcard">
          <h3>恢复选择与 ACK 游标</h3>
          <dl class="stage-kv">
            <dt>sequence</dt><dd class="mono">[${(audit?.sequence || []).join(", ")}]</dd>
            <dt>next return</dt><dd class="mono">${req.next_return_seq}</dd>
            <dt>next ACK</dt><dd class="mono">${req.next_ack_seq}</dd>
            <dt>每段决策</dt>
            <dd>${escapeHtml(
              (audit?.stage_decisions || [])
                .map((r) => `${r.stage_idx}:${RECOVERY_LABELS[r.decision] || r.decision}`)
                .join("；") || "无"
            )}</dd>
          </dl>
          ${violations}
        </div>
      </div>`;
  }

  function renderStageCard(stage, req) {
    const recoveryClass =
      stage.recovery_choice === "reexecute_slow_stage"
        ? "recovery-reexecute"
        : stage.recovery_choice === "adopt_existing_intermediate"
          ? "recovery-adopt"
          : "";
    const attemptItems = (req.attempts || [])
      .filter((a) => a.stage_idx === stage.stage_idx)
      .map(
        (a) => `<li>#${a.attempt_no} ${escapeHtml(a.mode)} → ${escapeHtml(a.worker_id)} · <span class="badge ${escapeHtml(a.state)}">${escapeHtml(statusLabel(a.state))}</span></li>`
      )
      .join("");
    return `
      <article class="stage-card ${recoveryClass}">
        <div class="stage-title">${escapeHtml(stage.stage_label)}</div>
        <span class="badge ${escapeHtml(stage.status)}">${escapeHtml(statusLabel(stage.status))}</span>
        <dl class="stage-kv" style="margin-top:8px">
          <dt>worker</dt><dd>${escapeHtml(stage.worker_id || "—")}</dd>
          <dt>attempts</dt><dd>${stage.attempts}</dd>
          <dt>输出 seq</dt><dd>${stage.output_seq ?? "—"}</dd>
          <dt>中间值</dt><dd>${stage.has_intermediate ? `✓ ${escapeHtml(shortHash(stage.output_checksum, 8))}` : "未交付"}</dd>
          <dt>恢复决策</dt><dd>${escapeHtml(
            stage.recovery_choice
              ? RECOVERY_LABELS[stage.recovery_choice] || stage.recovery_choice
              : stage.status === "completed"
                ? RECOVERY_LABELS.normal_execute_once
                : statusLabel(stage.status)
          )}</dd>
        </dl>
        <ul class="attempt-list">${attemptItems || `<li>尚未派发</li>`}</ul>
      </article>`;
  }

  async function loadEvents() {
    const data = await api("/api/events?limit=250");
    const root = $("#event-log");
    root.innerHTML = (data.events || [])
      .slice()
      .reverse()
      .map((e) => {
        const time = new Date(e.ts * 1000).toLocaleTimeString("zh-CN", { hour12: false });
        return `
          <div class="event level-${escapeHtml(e.level)}">
            <span class="event-time">${escapeHtml(time)}</span>
            <span class="event-kind" title="${escapeHtml(e.kind)}">${escapeHtml(e.kind)}</span>
            <span class="event-message">${escapeHtml(e.message)}</span>
          </div>`;
      })
      .join("");
  }

  function scenarioPayload(kind) {
    if (kind === "reexecute") {
      return {
        scenario: "A-reexecute-slow-stage",
        prompt: "路径 A：慢算子在中间值交付前超时，coordinator 查账无中间值，换 worker 重新执行。",
        stage_timeout_ms: 1200,
        work_units: 1,
        fault: {
          kind: "reexecute",
          stage_idx: 2,
          type: "slow_before_delivery",
          delay_ms: 2200,
          on_attempt: 1,
        },
      };
    }
    return {
      scenario: "B-adopt-delivered-intermediate",
      prompt: "路径 B：第三段已把中间值写入交付账本，但同步响应超时；新 worker 校验并接管该中间值，不重算、不重发 seq=3。",
      stage_timeout_ms: 1200,
      work_units: 1,
      fault: {
        kind: "adopt",
        stage_idx: 2,
        type: "slow_after_delivery",
        pre_delivery_delay_ms: 700,
        delay_ms: 2200,
        on_attempt: 1,
      },
    };
  }

  async function submitPayload(payload) {
    const data = await api("/api/requests", { method: "POST", body: payload });
    state.selectedId = data.request.request_id;
    await refreshAll();
    return data.request;
  }

  function setConsumerResult(text, isError = false) {
    $("#consumer-result").innerHTML = `<pre style="${isError ? "color:var(--red)" : ""}">${escapeHtml(text)}</pre>`;
  }

  async function consumerAction(path, body, successText) {
    if (!state.selectedId) return;
    try {
      const data = await api(`/api/requests/${state.selectedId}${path}`, { method: "POST", body });
      setConsumerResult(successText(data));
      await refreshAll();
    } catch (err) {
      setConsumerResult(`${err.message}\n${JSON.stringify(err.data || {}, null, 2)}`, true);
      await refreshAll();
    }
  }

  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  async function waitForRequest(id, predicate, timeoutMs = 20000) {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const { request } = await api(`/api/requests/${id}`);
      if (predicate(request)) return request;
      await sleep(180);
    }
    throw new Error(`等待 ${id} 条件超时`);
  }

  async function runBothAndConsume(button) {
    if (state.busy) return;
    state.busy = true;
    button.disabled = true;
    button.textContent = "两条恢复路径运行中 …";
    try {
      const a = await submitPayload(scenarioPayload("reexecute"));
      const b = await submitPayload(scenarioPayload("adopt"));
      // submitPayload selects the second id; keep both IDs explicitly.
      const idA = a.request_id;
      const idB = b.request_id;

      await Promise.all([
        waitForRequest(idA, (r) => r.outputs.length >= 2, 8000),
        waitForRequest(idB, (r) => r.outputs.length >= 2, 8000),
      ]);
      await api(`/api/requests/${idA}/consumer/consume-all`, { method: "POST", body: {} });
      await api(`/api/requests/${idB}/consumer/consume-all`, { method: "POST", body: {} });

      await Promise.all([
        waitForRequest(idA, (r) => ["completed", "failed"].includes(r.status), 25000),
        waitForRequest(idB, (r) => ["completed", "failed"].includes(r.status), 25000),
      ]);
      const consumeA = await api(`/api/requests/${idA}/consumer/consume-all`, { method: "POST", body: {} });
      const consumeB = await api(`/api/requests/${idB}/consumer/consume-all`, { method: "POST", body: {} });
      state.selectedId = idA;
      setConsumerResult(
        `A 后续 seq=${JSON.stringify(consumeA.returned)}，审计 ok=${consumeA.audit.ok}\n` +
          `B 后续 seq=${JSON.stringify(consumeB.returned)}，审计 ok=${consumeB.audit.ok}\n` +
          `前序 seq=[1,2] 已在故障前按序确认，未被再次投递。`
      );
      await refreshAll();
    } catch (err) {
      setConsumerResult(`并发演示失败：${err.message}`, true);
    } finally {
      state.busy = false;
      button.disabled = false;
      button.textContent = "并发运行 A + B，并执行顺序消费";
    }
  }

  async function refreshAll() {
    await loadHealth();
    await loadRequests();
    // Store detail request for stage attempt rendering without a second cache.
    if (state.selectedId) {
      try {
        const { request } = await api(`/api/requests/${state.selectedId}`);
        state._detailRequest = request;
      } catch (_err) {
        state._detailRequest = null;
      }
    }
    await Promise.all([loadAuditAll(), loadDetail(), loadEvents()]);
  }

  function bindEvents() {
    $("#refresh-btn").addEventListener("click", refreshAll);
    $("#audit-all").addEventListener("click", loadAuditAll);

    $("#run-reexecute").addEventListener("click", async (event) => {
      event.target.disabled = true;
      try {
        await submitPayload(scenarioPayload("reexecute"));
      } finally {
        event.target.disabled = false;
      }
    });
    $("#run-adopt").addEventListener("click", async (event) => {
      event.target.disabled = true;
      try {
        await submitPayload(scenarioPayload("adopt"));
      } finally {
        event.target.disabled = false;
      }
    });
    $("#run-both").addEventListener("click", (event) => runBothAndConsume(event.currentTarget));

    $("#request-form").addEventListener("submit", async (event) => {
      event.preventDefault();
      const form = new FormData(event.currentTarget);
      const faultType = form.get("fault_type");
      const payload = {
        prompt: form.get("prompt") || "",
        stage_timeout_ms: Number(form.get("stage_timeout_ms")),
        work_units: Number(form.get("work_units")),
      };
      if (faultType && faultType !== "none") {
        payload.fault_type = faultType;
        payload.fault_stage = Number(form.get("fault_stage"));
        payload.fault_delay_ms = Number(form.get("fault_delay_ms"));
        payload.target_worker_id = form.get("target_worker_id") || undefined;
      }
      try {
        await submitPayload(payload);
      } catch (err) {
        alert(`提交失败：${err.message}`);
      }
    });

    $("#poll-one").addEventListener("click", () =>
      consumerAction("/consumer/poll", { max_messages: 1 }, (d) =>
        d.messages.length ? `已返回 seq=${d.messages[0].seq}` : "当前没有新的可返回输出"
      )
    );
    $("#ack-next").addEventListener("click", async () => {
      const req = state._detailRequest;
      if (!req) return;
      await consumerAction("/consumer/ack", { seq: req.next_ack_seq }, (d) =>
        d.idempotent ? `seq 已确认过；next=${d.next_ack_seq}` : `ACK 成功；next=${d.next_ack_seq}`
      );
    });
    $("#consume-available").addEventListener("click", () =>
      consumerAction("/consumer/consume-all", {}, (d) =>
        `返回并 ACK seq=${JSON.stringify(d.returned)}\n审计：${d.audit.ok ? "通过" : "异常"}`
      )
    );
    $("#ack-gap-test").addEventListener("click", () =>
      consumerAction("/consumer/ack", { seq: 99 }, () => "不应到达这里")
    );
  }

  bindEvents();
  refreshAll();
  setInterval(() => {
    if ($("#auto-refresh").checked && !state.busy) refreshAll();
    else if (!state.busy) loadHealth().then(loadRequests).then(loadDetail).then(loadAuditAll);
  }, 1000);
})();
