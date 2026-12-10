(() => {
  "use strict";

  const PRESETS = {
    email: {
      taskKey: "send_email",
      categoryLabel: "Send Update",
      primaryLabel: "Recipient",
      primaryPlaceholder: "e.g., product-team@company.com",
      secondaryLabel: "Title or note",
      secondaryPlaceholder: "Weekly launch recap",
    },
    report: {
      taskKey: "create_report",
      categoryLabel: "Create Summary",
      primaryLabel: "Summary title",
      primaryPlaceholder: "e.g., Quarterly Customer Insights",
      secondaryLabel: "Timeframe or scope",
      secondaryPlaceholder: "Past 30 days across all regions",
    },
    file: {
      taskKey: "process_file",
      categoryLabel: "Process File",
      primaryLabel: "File name",
      primaryPlaceholder: "e.g., campaign-assets.zip",
      secondaryLabel: "What to do",
      secondaryPlaceholder: "Organize and prepare for sharing",
    },
    custom: {
      taskKey: "custom_task",
      categoryLabel: "Custom Request",
      primaryLabel: "Request title",
      primaryPlaceholder: "e.g., Sync catalog items",
      secondaryLabel: "Notes",
      secondaryPlaceholder: "Optional instructions",
    },
  };

  const CARE_OPTIONS = {
    standard: { retries: 1, caption: "Quick follow-up" },
    careful: { retries: 3, caption: "Balanced follow-through" },
    persistent: { retries: 5, caption: "Extra persistence on interruptions" },
  };

  const STATUS_COPY = {
    queued: {
      label: "Scheduled",
      tagClass: "status-tag--queued",
      progressClass: "progress-fill--queued",
      statement: "Your request is lined up and will begin shortly.",
    },
    processing: {
      label: "Working",
      tagClass: "status-tag--processing",
      progressClass: "progress-fill--processing",
      statement: "Your request is currently being handled.",
    },
    completed: {
      label: "Done",
      tagClass: "status-tag--completed",
      progressClass: "progress-fill--completed",
      statement: "Completed smoothly.",
    },
    dead: {
      label: "Needs Review",
      tagClass: "status-tag--dead",
      progressClass: "progress-fill--dead",
      statement: "This request could not be completed automatically. You can review the details or try sending it again.",
    },
  };

  const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

  const state = {
    view: "workspace",
    previousView: "activity",
    preset: "email",
    dedupEnabled: true,
    requestToken: createUuid(),
    care: "careful",
    filter: "all",
    search: "",
    tasks: [],
    selectedId: null,
    knownIds: new Set(),
    toastTimer: null,
    pollTimer: null,
    isSubmitting: false,
  };

  const els = {
    topNavTrack: document.getElementById("top-nav-track"),
    topNavThumb: document.getElementById("top-nav-thumb"),
    navCountAll: document.getElementById("nav-count-all"),
    navCountReview: document.getElementById("nav-count-review"),
    topNewBtn: document.getElementById("top-new-btn"),

    views: {
      workspace: document.getElementById("view-workspace"),
      activity: document.getElementById("view-activity"),
      review: document.getElementById("view-review"),
      detail: document.getElementById("view-detail"),
    },

    presetGroup: document.getElementById("preset-group"),
    dynamicFields: document.getElementById("dynamic-fields"),
    primaryLabel: document.getElementById("primary-label"),
    primaryInput: document.getElementById("primary-input"),
    secondaryLabel: document.getElementById("secondary-label"),
    secondaryInput: document.getElementById("secondary-input"),
    dedupToggle: document.getElementById("dedup-toggle"),
    careTrack: document.getElementById("care-track"),
    careThumb: document.getElementById("care-thumb"),
    careCaption: document.getElementById("care-caption"),
    requestForm: document.getElementById("request-form"),
    submitBtn: document.getElementById("submit-btn"),
    submitLabel: document.getElementById("submit-label"),

    workspaceSummary: document.getElementById("workspace-summary"),
    workspaceRecentList: document.getElementById("workspace-recent-list"),
    workspaceReviewBanner: document.getElementById("workspace-review-banner"),
    workspaceReviewCopy: document.getElementById("workspace-review-copy"),
    gotoActivityBtn: document.getElementById("goto-activity-btn"),
    gotoReviewBtn: document.getElementById("goto-review-btn"),

    activitySubtitle: document.getElementById("activity-subtitle"),
    activityRefreshBtn: document.getElementById("activity-refresh-btn"),
    activityNewBtn: document.getElementById("activity-new-btn"),
    filterTrack: document.getElementById("filter-track"),
    filterThumb: document.getElementById("filter-thumb"),
    searchInput: document.getElementById("search-input"),
    lookupBtn: document.getElementById("lookup-btn"),
    activityList: document.getElementById("activity-list"),

    reviewList: document.getElementById("review-list"),
    reviewBackBtn: document.getElementById("review-back-btn"),

    detailBackBtn: document.getElementById("detail-back-btn"),
    detailCopyId: document.getElementById("detail-copy-id"),
    detailCategory: document.getElementById("detail-category"),
    detailTitle: document.getElementById("detail-title"),
    detailStatusTag: document.getElementById("detail-status-tag"),
    journeyFill: document.getElementById("journey-fill"),
    stepScheduled: document.getElementById("step-scheduled"),
    stepWorking: document.getElementById("step-working"),
    stepOutcome: document.getElementById("step-outcome"),
    stepOutcomeLabel: document.getElementById("step-outcome-label"),
    detailStatementText: document.getElementById("detail-statement-text"),
    factCreated: document.getElementById("fact-created"),
    factDuration: document.getElementById("fact-duration"),
    factReference: document.getElementById("fact-reference"),
    factOutcome: document.getElementById("fact-outcome"),
    detailEditBtn: document.getElementById("detail-edit-btn"),
    detailRetryBtn: document.getElementById("detail-retry-btn"),

    toast: document.getElementById("toast"),
    toastText: document.getElementById("toast-text"),
    toastAction: document.getElementById("toast-action"),
  };

  function createUuid() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
      return window.crypto.randomUUID();
    }
    return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
      const r = (Math.random() * 16) | 0;
      const v = c === "x" ? r : (r & 0x3) | 0x8;
      return v.toString(16);
    });
  }

  function escapeHtml(value) {
    return String(value)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function shortRef(id) {
    return String(id || "").slice(0, 8).toUpperCase();
  }

  function parseDate(iso) {
    if (!iso) return null;
    const normalized = /Z$|[+-]\d{2}:\d{2}$/.test(iso) ? iso : `${iso}Z`;
    const date = new Date(normalized);
    return Number.isNaN(date.getTime()) ? null : date;
  }

  function formatRelativeTime(iso) {
    const date = parseDate(iso);
    if (!date) return "Just now";
    const diffSec = Math.max(0, Math.floor((Date.now() - date.getTime()) / 1000));
    if (diffSec < 10) return "Just now";
    if (diffSec < 60) return `${diffSec}s ago`;
    const mins = Math.floor(diffSec / 60);
    if (mins < 60) return `${mins}m ago`;
    const hrs = Math.floor(mins / 60);
    if (hrs < 24) return `${hrs}h ago`;
    return `${Math.floor(hrs / 24)}d ago`;
  }

  function formatDuration(startIso, endIso) {
    const start = parseDate(startIso);
    const end = parseDate(endIso);
    if (!start) return "Pending";
    const finish = end || new Date();
    const ms = Math.max(0, finish.getTime() - start.getTime());
    if (ms < 1000) return `${ms} ms`;
    const sec = ms / 1000;
    if (sec < 60) return `${sec.toFixed(1)}s`;
    const mins = Math.floor(sec / 60);
    return `${mins}m ${Math.round(sec % 60)}s`;
  }

  function describeRequest(job) {
    const payload = job.payload || {};
    const task = String(payload.task || "").toLowerCase();

    let category = "Custom Request";
    if (task.includes("email")) category = "Send Update";
    else if (task.includes("report") || task.includes("summary")) category = "Create Summary";
    else if (task.includes("pdf")) category = "Generate Document";
    else if (task.includes("image")) category = "Optimize Image";
    else if (task.includes("export")) category = "Export Data";
    else if (task.includes("file")) category = "Process File";
    else if (payload.category) category = String(payload.category);

    const title =
      payload.title ||
      payload.subject ||
      payload.report_name ||
      payload.file_name ||
      (payload.recipient ? `Update for ${payload.recipient}` : "") ||
      (payload.to ? `Update for ${payload.to}` : "") ||
      (payload.user_id ? `${category} for member #${payload.user_id}` : "") ||
      category;

    const details =
      payload.recipient ||
      payload.to ||
      payload.scope ||
      payload.action ||
      payload.details ||
      payload.note ||
      "";

    return {
      category,
      title: String(title),
      subtitle: details ? `${category} · ${details}` : category,
    };
  }

  function positionThumb(trackEl, thumbEl, selector = ".is-active") {
    if (!trackEl || !thumbEl) return;
    const active = trackEl.querySelector(selector);
    if (!active || active.offsetWidth === 0) return;
    thumbEl.style.width = `${active.offsetWidth}px`;
    thumbEl.style.transform = `translateX(${active.offsetLeft}px)`;
  }

  function syncAllThumbs() {
    positionThumb(els.topNavTrack, els.topNavThumb, ".nav-pill-btn.is-active");
    positionThumb(els.careTrack, els.careThumb, ".seg-btn.is-active");
    positionThumb(els.filterTrack, els.filterThumb, ".seg-btn.is-active");
  }

  function navigateTo(viewName, options = {}) {
    const { detailId = null, updateHash = true } = options;

    if (viewName !== "detail") {
      state.previousView = viewName;
    }

    if (detailId) {
      state.selectedId = detailId;
    }

    state.view = viewName;

    Object.entries(els.views).forEach(([key, section]) => {
      const visible = key === viewName;
      section.hidden = !visible;
      section.classList.toggle("is-active", visible);
      if (visible) {
        section.style.animation = "none";
        void section.offsetWidth;
        section.style.animation = "";
      }
    });

    const navTarget = viewName === "detail" ? state.previousView : viewName;
    els.topNavTrack.querySelectorAll(".nav-pill-btn").forEach((btn) => {
      const active = btn.dataset.nav === navTarget;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", String(active));
    });

    if (updateHash) {
      const targetHash = viewName === "detail" && state.selectedId ? `#detail/${state.selectedId}` : `#${viewName}`;
      if (window.location.hash !== targetHash) {
        history.pushState(null, "", targetHash);
      }
    }

    requestAnimationFrame(syncAllThumbs);
    renderActiveView();
  }

  function showToast(message, actionLabel = null, onAction = null) {
    if (state.toastTimer) clearTimeout(state.toastTimer);

    els.toastText.textContent = message;
    if (actionLabel && typeof onAction === "function") {
      els.toastAction.hidden = false;
      els.toastAction.textContent = actionLabel;
      els.toastAction.onclick = () => {
        onAction();
        hideToast();
      };
    } else {
      els.toastAction.hidden = true;
      els.toastAction.onclick = null;
    }

    els.toast.hidden = false;
    requestAnimationFrame(() => els.toast.classList.add("is-visible"));
    state.toastTimer = setTimeout(hideToast, 4200);
  }

  function hideToast() {
    els.toast.classList.remove("is-visible");
    setTimeout(() => {
      if (!els.toast.classList.contains("is-visible")) {
        els.toast.hidden = true;
      }
    }, 260);
  }

  function applyPreset(presetKey, prefill = null) {
    const cfg = PRESETS[presetKey];
    if (!cfg) return;
    state.preset = presetKey;

    els.presetGroup.querySelectorAll(".preset-pill").forEach((btn) => {
      const active = btn.dataset.preset === presetKey;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-checked", String(active));
    });

    els.dynamicFields.classList.add("is-swapping");
    setTimeout(() => {
      els.primaryLabel.textContent = cfg.primaryLabel;
      els.primaryInput.placeholder = cfg.primaryPlaceholder;
      els.primaryInput.value = prefill?.primary || "";
      els.primaryInput.classList.remove("is-invalid");

      els.secondaryLabel.textContent = cfg.secondaryLabel;
      els.secondaryInput.placeholder = cfg.secondaryPlaceholder;
      els.secondaryInput.value = prefill?.secondary || "";

      els.dynamicFields.classList.remove("is-swapping");
      state.requestToken = createUuid();
    }, 140);
  }

  function setCare(careKey) {
    const cfg = CARE_OPTIONS[careKey];
    if (!cfg) return;
    state.care = careKey;
    els.careTrack.querySelectorAll(".seg-btn").forEach((btn) => {
      const active = btn.dataset.care === careKey;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-checked", String(active));
    });
    els.careCaption.textContent = cfg.caption;
    positionThumb(els.careTrack, els.careThumb, ".seg-btn.is-active");
  }

  function setFilter(filterKey) {
    state.filter = filterKey;
    els.filterTrack.querySelectorAll(".seg-btn").forEach((btn) => {
      const active = btn.dataset.filter === filterKey;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", String(active));
    });
    positionThumb(els.filterTrack, els.filterThumb, ".seg-btn.is-active");
    renderActivityView();
  }

  function buildCardElement(job, options = {}) {
    const { showReviewActions = false } = options;
    const info = describeRequest(job);
    const meta = STATUS_COPY[job.status] || STATUS_COPY.queued;
    const isNew = !state.knownIds.has(job.job_id);
    state.knownIds.add(job.job_id);

    const card = document.createElement("button");
    card.type = "button";
    card.className = `task-row${isNew ? " is-entering" : ""}`;
    card.innerHTML = `
      <div class="task-row-top">
        <div class="task-row-title-wrap">
          <span class="task-row-title">${escapeHtml(info.title)}</span>
          <span class="task-row-sub">${escapeHtml(info.subtitle)}</span>
        </div>
        <span class="status-tag ${meta.tagClass}">${escapeHtml(meta.label)}</span>
      </div>
      <div class="progress-track" aria-hidden="true">
        <div class="progress-fill ${meta.progressClass}"></div>
      </div>
      <div class="task-row-foot">
        <span class="tabular-nums">Ref ${escapeHtml(shortRef(job.job_id))}</span>
        <span class="tabular-nums">${escapeHtml(formatRelativeTime(job.updated_at || job.created_at))}</span>
      </div>
    `;

    card.addEventListener("click", () => {
      navigateTo("detail", { detailId: job.job_id });
    });

    if (!showReviewActions) return card;

    const wrapper = document.createElement("div");
    wrapper.className = "review-item";
    wrapper.appendChild(card);
    return wrapper;
  }

  function renderWorkspaceView() {
    const reviewCount = state.tasks.filter((t) => t.status === "dead").length;
    const activeCount = state.tasks.filter((t) => t.status === "queued" || t.status === "processing").length;

    if (els.workspaceSummary) {
      els.workspaceSummary.textContent =
        activeCount > 0
          ? `${activeCount} running`
          : state.tasks.length === 0
            ? "Ready to compile"
            : `${state.tasks.length} in history`;
    }

    if (els.workspaceRecentList) {
      if (state.tasks.length === 0) {
        els.workspaceRecentList.innerHTML = `
          <div class="empty-panel">
            <p class="empty-title">No requests yet</p>
            <p class="empty-copy">Fill in the form and press Send Request to begin.</p>
          </div>
        `;
      } else {
        const recent = state.tasks.slice(0, 4);
        const frag = document.createDocumentFragment();
        recent.forEach((job) => frag.appendChild(buildCardElement(job)));
        els.workspaceRecentList.replaceChildren(frag);
      }
    }

    if (els.workspaceReviewBanner && els.workspaceReviewCopy) {
      if (reviewCount > 0) {
        els.workspaceReviewBanner.hidden = false;
        els.workspaceReviewCopy.textContent =
          reviewCount === 1
            ? "1 request needs your review."
            : `${reviewCount} requests need your review.`;
      } else {
        els.workspaceReviewBanner.hidden = true;
      }
    }
  }

  function renderActivityView() {
    const query = state.search.trim().toLowerCase();
    const filtered = state.tasks.filter((job) => {
      if (state.filter === "active" && job.status !== "queued" && job.status !== "processing") return false;
      if (state.filter === "done" && job.status !== "completed") return false;
      if (state.filter === "review" && job.status !== "dead") return false;

      if (!query) return true;
      const info = describeRequest(job);
      return (
        job.job_id.toLowerCase().includes(query) ||
        info.title.toLowerCase().includes(query) ||
        info.subtitle.toLowerCase().includes(query)
      );
    });

    if (filtered.length === 0) {
      const title = state.tasks.length === 0 ? "No activity yet" : "Nothing matches this view";
      const copy =
        state.tasks.length === 0
          ? "Create your first request to start tracking progress here."
          : "Try choosing another filter or clearing your search.";

      els.activityList.innerHTML = `
        <div class="empty-panel">
          <p class="empty-title">${escapeHtml(title)}</p>
          <p class="empty-copy">${escapeHtml(copy)}</p>
          ${
            state.tasks.length === 0
              ? '<div class="empty-action"><button type="button" class="btn-black btn-black--sm" data-empty-new>New Request</button></div>'
              : ""
          }
        </div>
      `;
      const emptyBtn = els.activityList.querySelector("[data-empty-new]");
      if (emptyBtn) {
        emptyBtn.addEventListener("click", () => {
          navigateTo("workspace");
          setTimeout(() => els.primaryInput.focus(), 200);
        });
      }
      return;
    }

    const frag = document.createDocumentFragment();
    filtered.forEach((job) => frag.appendChild(buildCardElement(job)));
    els.activityList.replaceChildren(frag);
  }

  function renderReviewView() {
    const items = state.tasks.filter((job) => job.status === "dead");
    if (items.length === 0) {
      els.reviewList.innerHTML = `
        <div class="empty-panel">
          <p class="empty-title">Everything is clear</p>
          <p class="empty-copy">No requests currently need your attention.</p>
          <div class="empty-action">
            <button type="button" class="btn-black btn-black--sm" id="review-empty-create">Create Request</button>
          </div>
        </div>
      `;
      const btn = document.getElementById("review-empty-create");
      if (btn) {
        btn.addEventListener("click", () => {
          navigateTo("workspace");
          setTimeout(() => els.primaryInput.focus(), 200);
        });
      }
      return;
    }

    const frag = document.createDocumentFragment();
    items.forEach((job) => frag.appendChild(buildCardElement(job)));
    els.reviewList.replaceChildren(frag);
  }

  function renderDetailView() {
    const job = state.tasks.find((item) => item.job_id === state.selectedId);
    if (!job) {
      navigateTo(state.previousView || "activity");
      return;
    }

    const info = describeRequest(job);
    const meta = STATUS_COPY[job.status] || STATUS_COPY.queued;

    els.detailCategory.textContent = info.category;
    els.detailTitle.textContent = info.title;
    els.detailStatusTag.textContent = meta.label;
    els.detailStatusTag.className = `status-tag ${meta.tagClass}`;
    els.detailCopyId.dataset.fullId = job.job_id;
    els.detailStatementText.textContent = meta.statement;

    els.stepScheduled.className = "journey-step";
    els.stepWorking.className = "journey-step";
    els.stepOutcome.className = "journey-step";

    if (job.status === "queued") {
      els.stepScheduled.classList.add("is-current");
      els.stepOutcomeLabel.textContent = "Done";
      els.journeyFill.style.width = "0%";
      els.detailRetryBtn.hidden = true;
    } else if (job.status === "processing") {
      els.stepScheduled.classList.add("is-complete");
      els.stepWorking.classList.add("is-current");
      els.stepOutcomeLabel.textContent = "Done";
      els.journeyFill.style.width = "50%";
      els.detailRetryBtn.hidden = true;
    } else if (job.status === "completed") {
      els.stepScheduled.classList.add("is-complete");
      els.stepWorking.classList.add("is-complete");
      els.stepOutcome.classList.add("is-complete");
      els.stepOutcomeLabel.textContent = "Done";
      els.journeyFill.style.width = "100%";
      els.detailRetryBtn.hidden = true;
    } else {
      els.stepScheduled.classList.add("is-complete");
      els.stepWorking.classList.add("is-complete");
      els.stepOutcome.classList.add("is-current");
      els.stepOutcomeLabel.textContent = "Needs Review";
      els.journeyFill.style.width = "100%";
      els.detailRetryBtn.hidden = false;
    }

    els.factCreated.textContent = formatRelativeTime(job.created_at);
    els.factDuration.textContent =
      job.status === "queued"
        ? "Waiting"
        : formatDuration(job.started_at || job.created_at, job.completed_at);
    els.factReference.textContent = shortRef(job.job_id);
    els.factOutcome.textContent = meta.label;
  }

  function renderActiveView() {
    const reviewCount = state.tasks.filter((t) => t.status === "dead").length;
    els.navCountAll.textContent = String(state.tasks.length);
    els.navCountReview.textContent = String(reviewCount);
    els.navCountReview.hidden = reviewCount === 0;

    if (state.view === "workspace") renderWorkspaceView();
    else if (state.view === "activity") renderActivityView();
    else if (state.view === "review") renderReviewView();
    else if (state.view === "detail") renderDetailView();

    requestAnimationFrame(syncAllThumbs);
  }

  async function fetchRequests() {
    try {
      const [jobsRes, dlqRes] = await Promise.all([
        fetch("/jobs?limit=80"),
        fetch("/dlq"),
      ]);

      const merged = new Map();
      if (jobsRes.ok) {
        const data = await jobsRes.json();
        for (const item of data.jobs || []) {
          merged.set(item.job_id, item);
        }
      }
      if (dlqRes.ok) {
        const dlqData = await dlqRes.json();
        for (const entry of dlqData.jobs || []) {
          if (!merged.has(entry.job_id)) {
            merged.set(entry.job_id, {
              job_id: entry.job_id,
              status: "dead",
              payload: entry.payload || {},
              retry_count: entry.retry_count || 0,
              max_retries: entry.retry_count || 0,
              created_at: entry.failed_at,
              updated_at: entry.failed_at,
              started_at: null,
              completed_at: null,
              last_error: entry.last_error || null,
            });
          }
        }
      }

      state.tasks = Array.from(merged.values()).sort((a, b) => {
        const da = parseDate(a.created_at)?.getTime() || 0;
        const db = parseDate(b.created_at)?.getTime() || 0;
        return db - da;
      });

      renderActiveView();
      scheduleNextPoll();
    } catch {
      renderActiveView();
      scheduleNextPoll(8000);
    }
  }

  function scheduleNextPoll(overrideMs = null) {
    if (state.pollTimer) clearTimeout(state.pollTimer);
    const hasActive = state.tasks.some((t) => t.status === "queued" || t.status === "processing");
    const delay = overrideMs ?? (hasActive ? 2000 : 8000);
    state.pollTimer = setTimeout(fetchRequests, delay);
  }

  function buildPayloadFromForm() {
    const cfg = PRESETS[state.preset];
    const primary = els.primaryInput.value.trim();
    const secondary = els.secondaryInput.value.trim();

    const payload = {
      task: cfg.taskKey,
      category: cfg.categoryLabel,
    };

    if (state.preset === "email") {
      payload.recipient = primary;
      payload.title = secondary || `Update for ${primary}`;
      if (secondary) payload.subject = secondary;
    } else if (state.preset === "report") {
      payload.title = primary;
      payload.report_name = primary;
      if (secondary) payload.scope = secondary;
    } else if (state.preset === "file") {
      payload.title = primary;
      payload.file_name = primary;
      if (secondary) payload.action = secondary;
    } else {
      payload.title = primary;
      if (secondary) payload.details = secondary;
    }

    return payload;
  }

  async function sendRequest(payload, maxRetries, idempotencyKey) {
    const res = await fetch("/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        payload,
        max_retries: maxRetries,
        idempotency_key: idempotencyKey,
      }),
    });

    if (res.status === 202) {
      const created = await res.json();
      await fetchRequests();
      showToast("Request started", "View Details", () => {
        navigateTo("detail", { detailId: created.job_id });
      });
      return true;
    }

    if (res.status === 409) {
      const conflict = await res.json();
      const existingId = conflict?.detail?.job_id;
      showToast(
        "This request was already sent",
        existingId ? "Open Request" : null,
        existingId ? () => navigateTo("detail", { detailId: existingId }) : null
      );
      return false;
    }

    throw new Error("Request failed");
  }

  async function lookupById(id) {
    try {
      const res = await fetch(`/jobs/${encodeURIComponent(id)}`);
      if (!res.ok) {
        showToast("No request matched that reference ID");
        return;
      }
      const job = await res.json();
      const idx = state.tasks.findIndex((t) => t.job_id === job.job_id);
      if (idx >= 0) state.tasks[idx] = job;
      else state.tasks.unshift(job);
      navigateTo("detail", { detailId: job.job_id });
    } catch {
      showToast("Unable to look up that request right now");
    }
  }

  function prefillComposerFromJob(job) {
    const payload = job.payload || {};
    const task = String(payload.task || "").toLowerCase();
    let presetKey = "custom";
    let primary = payload.title || "";
    let secondary = payload.details || "";

    if (task.includes("email")) {
      presetKey = "email";
      primary = payload.recipient || payload.to || "";
      secondary = payload.subject || payload.title || "";
    } else if (task.includes("report")) {
      presetKey = "report";
      primary = payload.report_name || payload.title || "";
      secondary = payload.scope || "";
    } else if (task.includes("file") || task.includes("pdf") || task.includes("image")) {
      presetKey = "file";
      primary = payload.file_name || payload.title || "";
      secondary = payload.action || "";
    }

    navigateTo("workspace");
    applyPreset(presetKey, { primary, secondary });
    setTimeout(() => els.primaryInput.focus(), 200);
  }

  function handleHashRoute() {
    const hash = window.location.hash.replace(/^#/, "");
    if (!hash || hash === "workspace") {
      navigateTo("workspace", { updateHash: false });
    } else if (hash === "activity") {
      navigateTo("activity", { updateHash: false });
    } else if (hash === "review") {
      navigateTo("review", { updateHash: false });
    } else if (hash.startsWith("detail/")) {
      const id = hash.slice("detail/".length);
      navigateTo("detail", { detailId: id, updateHash: false });
    }
  }

  function wireEvents() {
    document.querySelectorAll("[data-nav]").forEach((btn) => {
      btn.addEventListener("click", () => {
        navigateTo(btn.dataset.nav);
      });
    });

    els.topNewBtn.addEventListener("click", () => {
      navigateTo("workspace");
      setTimeout(() => els.primaryInput.focus(), 180);
    });

    if (els.gotoActivityBtn) {
      els.gotoActivityBtn.addEventListener("click", () => navigateTo("activity"));
    }
    if (els.gotoReviewBtn) {
      els.gotoReviewBtn.addEventListener("click", () => navigateTo("review"));
    }
    els.reviewBackBtn.addEventListener("click", () => navigateTo("workspace"));
    els.activityNewBtn.addEventListener("click", () => {
      navigateTo("workspace");
      setTimeout(() => els.primaryInput.focus(), 180);
    });
    els.activityRefreshBtn.addEventListener("click", () => {
      fetchRequests();
      showToast("Activity updated");
    });

    els.detailBackBtn.addEventListener("click", () => {
      navigateTo(state.previousView || "activity");
    });

    els.detailCopyId.addEventListener("click", async () => {
      const id = els.detailCopyId.dataset.fullId;
      if (!id) return;
      try {
        await navigator.clipboard.writeText(id);
        showToast("Reference copied");
      } catch {
        showToast(`Reference: ${id}`);
      }
    });

    els.detailEditBtn.addEventListener("click", () => {
      const job = state.tasks.find((item) => item.job_id === state.selectedId);
      if (job) prefillComposerFromJob(job);
    });

    els.detailRetryBtn.addEventListener("click", async () => {
      const job = state.tasks.find((item) => item.job_id === state.selectedId);
      if (!job) return;
      const nextPayload = { ...(job.payload || {}) };
      delete nextPayload.fail;
      try {
        await sendRequest(nextPayload, job.max_retries ?? 3, createUuid());
      } catch {
        showToast("Could not send request right now");
      }
    });

    els.presetGroup.addEventListener("click", (e) => {
      const btn = e.target.closest(".preset-pill");
      if (btn) applyPreset(btn.dataset.preset);
    });

    els.primaryInput.addEventListener("input", () => {
      els.primaryInput.classList.remove("is-invalid");
      state.requestToken = createUuid();
    });

    els.secondaryInput.addEventListener("input", () => {
      state.requestToken = createUuid();
    });

    els.dedupToggle.addEventListener("click", () => {
      state.dedupEnabled = !state.dedupEnabled;
      els.dedupToggle.classList.toggle("is-on", state.dedupEnabled);
      els.dedupToggle.setAttribute("aria-checked", String(state.dedupEnabled));
    });

    els.careTrack.addEventListener("click", (e) => {
      const btn = e.target.closest(".seg-btn");
      if (btn) setCare(btn.dataset.care);
    });

    els.requestForm.addEventListener("submit", async (e) => {
      e.preventDefault();
      if (state.isSubmitting) return;

      const primary = els.primaryInput.value.trim();
      if (!primary) {
        els.primaryInput.classList.add("is-invalid");
        els.primaryInput.focus();
        showToast(`Please enter ${PRESETS[state.preset].primaryLabel.toLowerCase()}`);
        return;
      }

      state.isSubmitting = true;
      els.submitBtn.disabled = true;
      els.submitLabel.textContent = "Sending...";

      try {
        const payload = buildPayloadFromForm();
        const retries = CARE_OPTIONS[state.care].retries;
        const key = state.dedupEnabled ? state.requestToken : null;
        await sendRequest(payload, retries, key);
      } catch {
        showToast("Unable to send request right now");
      } finally {
        state.isSubmitting = false;
        els.submitBtn.disabled = false;
        els.submitLabel.textContent = "Send Request";
      }
    });

    els.filterTrack.addEventListener("click", (e) => {
      const btn = e.target.closest(".seg-btn");
      if (btn) setFilter(btn.dataset.filter);
    });

    els.searchInput.addEventListener("input", () => {
      state.search = els.searchInput.value;
      els.lookupBtn.hidden = !UUID_RE.test(state.search.trim());
      renderActivityView();
    });

    els.searchInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && UUID_RE.test(els.searchInput.value.trim())) {
        e.preventDefault();
        lookupById(els.searchInput.value.trim());
      }
    });

    els.lookupBtn.addEventListener("click", () => {
      const id = els.searchInput.value.trim();
      if (UUID_RE.test(id)) lookupById(id);
    });

    window.addEventListener("hashchange", handleHashRoute);
    window.addEventListener("resize", syncAllThumbs);
    window.addEventListener("load", syncAllThumbs);
  }

  function init() {
    setCare(state.care);
    setFilter(state.filter);
    wireEvents();
    handleHashRoute();
    requestAnimationFrame(syncAllThumbs);
    fetchRequests();
  }

  init();
})();
