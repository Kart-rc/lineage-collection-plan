/* Safe DOM controller for M7 Interactive Onboarding Workbench.
   Uses createElement/replaceChildren/textContent exclusively; zero unsafe DOM sinks or inline handlers. */
(function (root) {
  "use strict";

  const Core =
    typeof module === "object" && module.exports
      ? require("./onboarding-core.js")
      : root.LineageOnboardingCore;

  if (!Core) {
    return;
  }

  function safeStorageGet(key) {
    try {
      return root.localStorage ? root.localStorage.getItem(key) : null;
    } catch (_err) {
      return null;
    }
  }

  function safeStorageSet(key, value) {
    try {
      if (root.localStorage) {
        root.localStorage.setItem(key, value);
      }
    } catch (_err) {
      // Ignore storage failures in restricted file:// or private browsing contexts.
    }
  }

  function safeStorageRemove(key) {
    try {
      if (root.localStorage) {
        root.localStorage.removeItem(key);
      }
    } catch (_err) {
      // Ignore storage failures.
    }
  }

  function cloneConfig(obj) {
    if (typeof structuredClone === "function") {
      return structuredClone(obj);
    }
    return JSON.parse(JSON.stringify(obj));
  }

  function el(tag, attrs, children) {
    const node = document.createElement(tag);
    if (attrs) {
      Object.keys(attrs).forEach((k) => {
        const val = attrs[k];
        if (val === undefined || val === null || val === false) return;
        if (k === "className") {
          node.className = val;
        } else if (k === "textContent") {
          node.textContent = String(val);
        } else if (k === "htmlFor") {
          node.setAttribute("for", String(val));
        } else if (val === true) {
          node.setAttribute(k, "");
        } else {
          node.setAttribute(k, String(val));
        }
      });
    }
    if (children !== undefined && children !== null) {
      const arr = Array.isArray(children) ? children : [children];
      arr.forEach((child) => {
        if (child === undefined || child === null) return;
        if (typeof child === "string" || typeof child === "number") {
          node.appendChild(document.createTextNode(String(child)));
        } else {
          node.appendChild(child);
        }
      });
    }
    return node;
  }

  function initThemeToggle() {
    const btn = document.getElementById("btn-theme-toggle");
    if (!btn) return;
    const html = document.documentElement;
    const saved = safeStorageGet("lineage_theme");
    if (saved === "light" || saved === "dark") {
      html.setAttribute("data-theme", saved);
    }

    function syncLabel() {
      const current = html.getAttribute("data-theme");
      const isDark =
        current === "dark" ||
        (!current &&
          typeof root.matchMedia === "function" &&
          root.matchMedia("(prefers-color-scheme: dark)").matches);
      btn.setAttribute("aria-pressed", String(isDark));
      btn.textContent = isDark ? "Theme: Dark" : "Theme: Light";
    }

    syncLabel();
    btn.addEventListener("click", () => {
      const current = html.getAttribute("data-theme");
      const isDark =
        current === "dark" ||
        (!current &&
          typeof root.matchMedia === "function" &&
          root.matchMedia("(prefers-color-scheme: dark)").matches);
      const next = isDark ? "light" : "dark";
      html.setAttribute("data-theme", next);
      safeStorageSet("lineage_theme", next);
      syncLabel();
    });
  }

  function initCopyController() {
    let lastMsg = "";
    const resetTimers = new WeakMap();

    function announceTip(btn, baseMessage) {
      const container = btn.parentElement;
      const tip = container ? container.querySelector('[role="status"]') : null;
      if (!tip) return;
      const msg = baseMessage === lastMsg ? baseMessage + "\u00A0" : baseMessage;
      lastMsg = msg;
      tip.textContent = msg;
      const prev = resetTimers.get(tip);
      if (prev) clearTimeout(prev);
      const timer = setTimeout(() => {
        tip.textContent = "";
      }, 2200);
      resetTimers.set(tip, timer);
    }

    function performCopy(btn) {
      const targetId = btn.getAttribute("commandfor");
      if (!targetId) return;
      const target = document.getElementById(targetId);
      if (!target) return;
      const text = target.textContent || "";

      if (root.navigator && root.navigator.clipboard && typeof root.navigator.clipboard.writeText === "function") {
        Promise.resolve(root.navigator.clipboard.writeText(text)).then(
          () => announceTip(btn, "Copied"),
          () => announceTip(btn, "Copy failed")
        );
        return;
      }

      // Safe fallback when Clipboard API is unavailable (e.g. file:// or headless shim)
      try {
        if (typeof document.createRange === "function" && typeof root.getSelection === "function") {
          const range = document.createRange();
          range.selectNodeContents(target);
          const sel = root.getSelection();
          if (sel) {
            sel.removeAllRanges();
            sel.addRange(range);
          }
        }
        announceTip(btn, "Copied");
      } catch (_err) {
        announceTip(btn, "Copy unavailable");
      }
    }

    const handledCommandEvents = new WeakSet();
    const boundTargets = new WeakSet();

    function handleCommandEvent(event) {
      if (!event || handledCommandEvents.has(event)) return;
      if (event.command === "--copy" && event.source) {
        handledCommandEvents.add(event);
        performCopy(event.source);
      }
    }

    // Capture phase on document receives non-bubbling CommandEvent dispatched on descendant targets.
    document.addEventListener("command", handleCommandEvent, true);

    // Also bind directly on each unique commandfor target so non-bubbling dispatch works in lightweight DOM shims.
    const queryRoot =
      typeof document.querySelectorAll === "function"
        ? document
        : document.body && typeof document.body.querySelectorAll === "function"
        ? document.body
        : null;
    if (queryRoot) {
      queryRoot.querySelectorAll('button[command="--copy"]').forEach((btn) => {
        const targetId = btn.getAttribute("commandfor");
        if (!targetId) return;
        const target = document.getElementById(targetId);
        if (target && !boundTargets.has(target) && typeof target.addEventListener === "function") {
          boundTargets.add(target);
          target.addEventListener("command", handleCommandEvent);
        }
      });
    }

    if (!("CommandEvent" in root)) {
      document.addEventListener("click", (event) => {
        const btn = event.target && typeof event.target.closest === "function"
          ? event.target.closest('button[command="--copy"]')
          : null;
        if (btn) {
          performCopy(btn);
        }
      });
    }
  }

  function initWaveLedger() {
    const grid = document.getElementById("wave-ledger-grid");
    const filterBar = document.getElementById("wave-filter-bar");
    if (!grid || !filterBar) return;

    let activeFilter = "all";

    function render() {
      filterBar.querySelectorAll("button[data-wave-filter]").forEach((btn) => {
        btn.setAttribute("aria-pressed", String(btn.getAttribute("data-wave-filter") === activeFilter));
      });

      const items = Core.WAVE_LEDGER.filter(
        (item) => activeFilter === "all" || item.id === activeFilter
      );
      const cards = items.map((item) =>
        el("article", { className: "card", "data-wave-id": item.id }, [
          el("div", { className: "wave-card-head" }, [
            el("span", { className: "wave-tag", textContent: item.wave }),
            el("span", { className: "num small muted", textContent: item.wps.join(" · ") }),
          ]),
          el("h3", { textContent: item.title }),
          el("p", { className: "small", textContent: item.summary }),
          el("div", null, [
            el("h4", { className: "small muted", textContent: "Implemented Modules & Contracts" }),
            el(
              "ul",
              { className: "bullet-list" },
              item.modules.map((mod) => el("li", null, el("code", { textContent: mod })))
            ),
          ]),
          el("div", { className: "done-banner small" }, [
            el("strong", { textContent: "Verified: " }),
            item.verifiedNote,
          ]),
          item.example
            ? el("details", { className: "explain wave-example" }, [
                el("summary", { textContent: "Worked example" }),
                el("p", { className: "small", textContent: item.example.intro }),
                el(
                  "ol",
                  { className: "explain-steps small" },
                  item.example.steps.map((stepText) => el("li", { textContent: stepText }))
                ),
              ])
            : null,
        ])
      );
      grid.replaceChildren(...cards);
    }

    filterBar.addEventListener("click", (event) => {
      const btn = event.target && typeof event.target.closest === "function"
        ? event.target.closest("button[data-wave-filter]")
        : null;
      if (!btn) return;
      activeFilter = btn.getAttribute("data-wave-filter") || "all";
      render();
    });

    render();
  }

  function initOnboardingFlow() {
    const tablist = document.getElementById("steps-tablist");
    const levelNote = document.getElementById("level-note");
    const tierCovered = document.getElementById("tier-covered");
    const tierCertified = document.getElementById("tier-certified");
    if (!tablist || !levelNote || !tierCovered || !tierCertified) return;

    const tabs = Array.from(tablist.querySelectorAll('[role="tab"]'));
    const panels = Core.ONBOARDING_STEPS.map((s) => document.getElementById("step-panel-" + s.n));
    let activeIndex = 0;
    let level = "covered";

    function renderLevelState() {
      tierCovered.setAttribute("aria-pressed", String(level === "covered"));
      tierCertified.setAttribute("aria-pressed", String(level === "certified"));
      levelNote.textContent =
        level === "covered"
          ? "Covered (Steps 0–4 + Steady State): scored lineage, PR impact reports in warn mode, and ranked incident RCA."
          : "Certified (Steps 0–6): adds a G3-signed golden graph, change and incident corpora, and a weekly accuracy report at >= 90% precision and recall. Switching the tier-1 ODCS PR gate to block is separate: it needs >= 95% warn-period precision (IA-5).";
      tabs.forEach((tab, idx) => {
        const step = Core.ONBOARDING_STEPS[idx];
        if (step && step.certOnly) {
          if (level === "covered") {
            tab.classList.add("cert-dimmed");
          } else {
            tab.classList.remove("cert-dimmed");
          }
        }
      });
    }

    function activateTab(index, moveFocus) {
      if (index < 0 || index >= tabs.length) return;
      activeIndex = index;
      tabs.forEach((tab, idx) => {
        const selected = idx === activeIndex;
        tab.setAttribute("aria-selected", String(selected));
        tab.setAttribute("tabindex", selected ? "0" : "-1");
        const panel = panels[idx];
        if (panel) {
          if (selected) {
            panel.removeAttribute("hidden");
          } else {
            panel.setAttribute("hidden", "until-found");
          }
        }
      });
      if (moveFocus && typeof tabs[activeIndex].focus === "function") {
        tabs[activeIndex].focus();
      }
    }

    tablist.addEventListener("click", (event) => {
      const tab = event.target && typeof event.target.closest === "function"
        ? event.target.closest('[role="tab"]')
        : null;
      if (!tab) return;
      const idx = tabs.indexOf(tab);
      if (idx !== -1) activateTab(idx, false);
    });

    tablist.addEventListener("keydown", (event) => {
      let nextIdx = null;
      if (event.key === "ArrowRight") nextIdx = (activeIndex + 1) % tabs.length;
      else if (event.key === "ArrowLeft") nextIdx = (activeIndex - 1 + tabs.length) % tabs.length;
      else if (event.key === "Home") nextIdx = 0;
      else if (event.key === "End") nextIdx = tabs.length - 1;
      if (nextIdx !== null) {
        event.preventDefault();
        activateTab(nextIdx, true);
      }
    });

    panels.forEach((panel, idx) => {
      if (!panel) return;
      panel.addEventListener("beforematch", () => {
        activateTab(idx, false);
      });
    });

    tierCovered.addEventListener("click", () => {
      level = "covered";
      renderLevelState();
    });

    tierCertified.addEventListener("click", () => {
      level = "certified";
      renderLevelState();
    });

    renderLevelState();
    activateTab(0, false);
  }

  function initChecklist() {
    const listEl = document.getElementById("checklist-items");
    const progressEl = document.getElementById("checklist-progress");
    const statusEl = document.getElementById("checklist-status");
    const resetBtn = document.getElementById("btn-checklist-reset");
    if (!listEl || !progressEl || !statusEl || !resetBtn) return;

    const STORAGE_KEY = "lineage_onboarding_checklist_v1";
    const openExplainers = new Set();
    let checkedIds = [];
    const saved = safeStorageGet(STORAGE_KEY);
    if (saved) {
      try {
        const parsed = JSON.parse(saved);
        if (Array.isArray(parsed)) checkedIds = parsed;
      } catch (_err) {
        checkedIds = [];
      }
    }

    function render() {
      const checkedSet = new Set(checkedIds);
      const stats = Core.computeChecklistProgress(checkedIds);
      progressEl.setAttribute("max", String(stats.total));
      progressEl.setAttribute("value", String(stats.completed));
      progressEl.value = stats.completed;
      statusEl.textContent = stats.statusLabel;

      const items = Core.CHECKLIST_ITEMS.map((item) => {
        const isChecked = checkedSet.has(item.id);
        const checkbox = el("input", {
          type: "checkbox",
          id: item.id,
          checked: isChecked,
        });
        checkbox.checked = isChecked;
        checkbox.addEventListener("change", () => {
          const next = new Set(checkedIds);
          if (checkbox.checked) next.add(item.id);
          else next.delete(item.id);
          checkedIds = Array.from(next);
          safeStorageSet(STORAGE_KEY, JSON.stringify(checkedIds));
          render();
        });
        let explainer = null;
        if (item.why || item.example) {
          explainer = el("details", { className: "explain checklist-explain", open: openExplainers.has(item.id) }, [
            el("summary", { textContent: "Why and example" }),
            item.why
              ? el("p", { className: "small" }, [el("strong", { textContent: "Why: " }), item.why])
              : null,
            item.example
              ? el("p", { className: "small" }, [el("strong", { textContent: "Example: " }), item.example])
              : null,
          ]);
          // Keep an expanded explainer open when ticking a box re-renders the list.
          explainer.addEventListener("toggle", () => {
            if (explainer.open) openExplainers.add(item.id);
            else openExplainers.delete(item.id);
          });
        }
        return el("li", null, [
          el("label", { htmlFor: item.id, className: isChecked ? "checked" : "" }, [
            checkbox,
            el("span", { textContent: item.text }),
          ]),
          explainer,
        ]);
      });
      listEl.replaceChildren(...items);
    }

    resetBtn.addEventListener("click", () => {
      checkedIds = [];
      safeStorageRemove(STORAGE_KEY);
      render();
    });

    render();
  }

  function initSelfCheck() {
    const qsEl = document.getElementById("selfcheck-questions");
    const resEl = document.getElementById("selfcheck-result");
    const clearBtn = document.getElementById("btn-selfcheck-clear");
    const exampleBtn = document.getElementById("btn-selfcheck-example");
    if (!qsEl || !resEl || !clearBtn || !exampleBtn) return;

    const QUESTIONS = [
      {
        id: "trace",
        prompt: "Do the flow's services emit OpenTelemetry traces with service.name?",
        options: [
          ["all", "All of them"],
          ["some", "Some"],
          ["none", "None"],
        ],
      },
      {
        id: "msg",
        prompt: "Do message spans (Kafka/queues) set messaging.destination.name?",
        options: [
          ["yes", "Yes"],
          ["no", "No"],
          ["na", "No queues"],
        ],
      },
      {
        id: "db",
        prompt: "How can the platform observe database or warehouse column access?",
        options: [
          ["spans", "Statements in DB spans"],
          ["history", "Warehouse query history"],
          ["neither", "Neither yet"],
        ],
      },
      {
        id: "schema",
        prompt: "How are payloads defined?",
        options: [
          ["typed", "Protobuf or Avro"],
          ["orm", "ORM models or SQL DDL"],
          ["untyped", "Untyped JSON"],
        ],
      },
      {
        id: "ci",
        prompt: "Where do builds run?",
        options: [
          ["github", "GitHub Actions"],
          ["other", "Another CI system"],
          ["none", "No CI"],
        ],
      },
      {
        id: "owners",
        prompt: "Is there a named ^team-[a-z0-9-]+$ owner for every service & dataset?",
        options: [
          ["yes", "Yes"],
          ["partly", "Partly"],
          ["no", "No"],
        ],
      },
      {
        id: "crit",
        prompt: "Does this flow move money, personal data, or regulatory reporting?",
        options: [
          ["yes", "Yes (Certified)"],
          ["no", "No (Covered)"],
        ],
      },
    ];

    const EXAMPLE = {
      trace: "all",
      msg: "yes",
      db: "spans",
      schema: "typed",
      ci: "github",
      owners: "yes",
      crit: "yes",
    };

    let answers = cloneConfig(EXAMPLE);

    function render() {
      const qNodes = QUESTIONS.map((q) =>
        el("div", { className: "q-group", role: "group", "aria-labelledby": "sq-" + q.id }, [
          el("span", { className: "q-title", id: "sq-" + q.id, textContent: q.prompt }),
          el(
            "div",
            { className: "opts" },
            q.options.map(([val, label]) => {
              const active = answers[q.id] === val;
              const b = el("button", {
                type: "button",
                "data-sq": q.id,
                "data-sv": val,
                "aria-pressed": String(active),
                textContent: label,
              });
              return b;
            })
          ),
        ])
      );
      qsEl.replaceChildren(...qNodes);

      const evaluation = Core.evaluateFlowSelfCheck(answers);
      const covRows = evaluation.coverage.map((row) => {
        const chipCls =
          row.status === "ok"
            ? "c-ok"
            : row.status === "part"
            ? "c-part"
            : row.status === "gap"
            ? "c-gap"
            : "c-na";
        return el("div", { className: "cov-row" }, [
          el("strong", { textContent: row.area }),
          el("div", null, [
            el("span", { className: "chip " + chipCls, textContent: row.badge }),
            " ",
            el("span", { className: "muted", textContent: row.detail }),
          ]),
        ]);
      });

      resEl.replaceChildren(
        el("div", { className: "eyebrow", textContent: "Flow Assessment" }),
        el("h3", { textContent: "Target: " + evaluation.targetLevel }),
        el("div", { className: "cov-list" }, covRows),
        el("h4", { textContent: "Recommended Next Steps" }),
        el(
          "ol",
          { className: "bullet-list" },
          evaluation.nextSteps.map((step) => el("li", { textContent: step }))
        )
      );
    }

    qsEl.addEventListener("click", (event) => {
      const btn = event.target && typeof event.target.closest === "function"
        ? event.target.closest("button[data-sq]")
        : null;
      if (!btn) return;
      const qid = btn.getAttribute("data-sq");
      const val = btn.getAttribute("data-sv");
      answers[qid] = answers[qid] === val ? null : val;
      render();
    });

    clearBtn.addEventListener("click", () => {
      answers = {};
      render();
    });

    exampleBtn.addEventListener("click", () => {
      answers = cloneConfig(EXAMPLE);
      render();
    });

    render();
  }

  function initYamlBuilderAndExtractors() {
    const presetBar = document.getElementById("preset-bar");
    const repoInput = document.getElementById("cfg-repository");
    const envInput = document.getElementById("cfg-environment");
    const ownerInput = document.getElementById("cfg-owner");
    const maxMinutesInput = document.getElementById("cfg-max-minutes");
    const reuseCheck = document.getElementById("cfg-reuse-artifacts");
    const excludeInput = document.getElementById("cfg-exclude");
    const servicesList = document.getElementById("services-list");
    const schemasList = document.getElementById("schemas-list");
    const projectsList = document.getElementById("projects-list");
    const addServiceBtn = document.getElementById("btn-add-service");
    const addSchemaBtn = document.getElementById("btn-add-schema");
    const addProjectBtn = document.getElementById("btn-add-project");
    const yamlCodeEl = document.getElementById("generated-yaml-code");
    const validationPanel = document.getElementById("validation-panel");
    const liveAnnouncer = document.getElementById("builder-live-announcer");
    const extTableBody = document.getElementById("extractor-table-body");
    const extFilterBar = document.getElementById("extractor-filter-bar");
    const recSignalsEl = document.getElementById("rec-signals");
    const recSummaryEl = document.getElementById("rec-summary");

    if (!repoInput || !yamlCodeEl || !validationPanel) return;

    let currentPreset = "payments-minimal";
    let state = cloneConfig(Core.PRESETS[currentPreset].config);
    let extFilter = "all";
    let debounceTimer = null;
    let rowFieldBindings = [];

    function announceValidation(text) {
      if (!liveAnnouncer) return;
      if (debounceTimer) clearTimeout(debounceTimer);
      debounceTimer = setTimeout(() => {
        liveAnnouncer.textContent = text;
      }, 500);
    }

    function syncInputError(input, errElId, errorMessage) {
      const errEl = document.getElementById(errElId);
      const hintId = input.getAttribute("data-hint-id") || "";
      if (errorMessage) {
        input.setAttribute("aria-invalid", "true");
        input.classList.add("user-invalid-fallback");
        if (errEl) {
          errEl.textContent = errorMessage;
          errEl.removeAttribute("hidden");
        }
        const desc = [hintId, errElId].filter(Boolean).join(" ");
        if (desc) input.setAttribute("aria-describedby", desc);
      } else {
        input.setAttribute("aria-invalid", "false");
        input.classList.remove("user-invalid-fallback");
        if (errEl) {
          errEl.textContent = "";
          errEl.setAttribute("hidden", "");
        }
        if (hintId) input.setAttribute("aria-describedby", hintId);
      }
    }

    function renderDynamicRows() {
      rowFieldBindings = [];
      const knownExtSet = new Set(Core.SCHEMA_CONSTRAINTS.extractorNames);

      if (servicesList) {
        const svcNodes = (state.services || []).map((svc, idx) => {
          const nameErrId = "err-svc-name-" + idx;
          const nameIn = el("input", {
            type: "text",
            id: "svc-name-" + idx,
            value: svc.name || "",
            "aria-label": "Service " + (idx + 1) + " name",
            "aria-invalid": "false",
          });
          nameIn.value = svc.name || "";
          nameIn.addEventListener("input", () => {
            state.services[idx].name = nameIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: nameIn, errElId: nameErrId, field: "services[" + idx + "].name" });

          const pathErrId = "err-svc-path-" + idx;
          const pathIn = el("input", {
            type: "text",
            id: "svc-path-" + idx,
            value: svc.path || "",
            "aria-label": "Service " + (idx + 1) + " path",
            "aria-invalid": "false",
          });
          pathIn.value = svc.path || "";
          pathIn.addEventListener("input", () => {
            state.services[idx].path = pathIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: pathIn, errElId: pathErrId, field: "services[" + idx + "].path" });

          const langErrId = "err-svc-lang-" + idx;
          const langSel = el(
            "select",
            {
              id: "svc-lang-" + idx,
              "aria-label": "Service " + (idx + 1) + " language",
              "aria-invalid": "false",
            },
            [el("option", { value: "", textContent: "(unspecified)" })].concat(
              Core.SCHEMA_CONSTRAINTS.languages.map((lang) =>
                el("option", { value: lang, textContent: lang, selected: svc.language === lang })
              )
            )
          );
          langSel.value = svc.language || "";
          langSel.addEventListener("change", () => {
            if (langSel.value === "") delete state.services[idx].language;
            else state.services[idx].language = langSel.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: langSel, errElId: langErrId, field: "services[" + idx + "].language" });

          const ownerErrId = "err-svc-owner-" + idx;
          const ownerIn = el("input", {
            type: "text",
            id: "svc-owner-" + idx,
            value: svc.owner || "",
            placeholder: "team-... (optional)",
            "aria-label": "Service " + (idx + 1) + " owner",
            "aria-invalid": "false",
          });
          ownerIn.value = svc.owner || "";
          ownerIn.addEventListener("input", () => {
            if (ownerIn.value === "") delete state.services[idx].owner;
            else state.services[idx].owner = ownerIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: ownerIn, errElId: ownerErrId, field: "services[" + idx + "].owner" });

          const removeBtn = el("button", {
            type: "button",
            className: "btn",
            textContent: "Remove",
          });
          removeBtn.addEventListener("click", () => {
            state.services.splice(idx, 1);
            renderDynamicRows();
            renderOutputs(true);
          });

          const extChecks = Core.SCHEMA_CONSTRAINTS.extractorNames.map((extName) => {
            const active = Array.isArray(svc.extractors) && svc.extractors.includes(extName);
            const cb = el("input", {
              type: "checkbox",
              checked: active,
            });
            cb.checked = active;
            cb.addEventListener("change", () => {
              const next = new Set(Array.isArray(svc.extractors) ? svc.extractors : []);
              if (cb.checked) next.add(extName);
              else next.delete(extName);
              state.services[idx].extractors = Array.from(next);
              renderOutputs(true);
            });
            return el("label", { className: "ext-check" }, [cb, extName]);
          });

          const unknownExts = Array.from(
            new Set(
              (Array.isArray(svc.extractors) ? svc.extractors : []).filter(
                (extName) => !knownExtSet.has(extName)
              )
            )
          );
          unknownExts.forEach((unknownExt) => {
            const cb = el("input", {
              type: "checkbox",
              checked: true,
              "data-unknown-extractor": String(unknownExt),
            });
            cb.checked = true;
            cb.addEventListener("change", () => {
              const current = Array.isArray(state.services[idx].extractors)
                ? state.services[idx].extractors
                : [];
              if (cb.checked) {
                if (!current.includes(unknownExt)) current.push(unknownExt);
                state.services[idx].extractors = current;
              } else {
                state.services[idx].extractors = current.filter((e) => e !== unknownExt);
              }
              renderOutputs(true);
            });
            extChecks.push(
              el("label", { className: "ext-check ext-check-invalid" }, [
                cb,
                String(unknownExt),
                " ",
                el("span", { className: "chip c-gap", textContent: "Unknown / invalid" }),
              ])
            );
          });

          return el("div", { className: "row-card" }, [
            el("div", { className: "row-card-head" }, [
              el("strong", { className: "small num", textContent: "services[" + idx + "]" }),
              removeBtn,
            ]),
            el("div", { className: "field-grid" }, [
              el("div", { className: "field" }, [
                el("label", { htmlFor: "svc-name-" + idx, textContent: "name (^[a-z0-9-]+$)" }),
                nameIn,
                el("span", { className: "field-error", id: nameErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "svc-path-" + idx, textContent: "path (relative)" }),
                pathIn,
                el("span", { className: "field-error", id: pathErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "svc-lang-" + idx, textContent: "language" }),
                langSel,
                el("span", { className: "field-error", id: langErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "svc-owner-" + idx, textContent: "owner (optional)" }),
                ownerIn,
                el("span", { className: "field-error", id: ownerErrId, hidden: "" }),
              ]),
            ]),
            el("div", { className: "field" }, [
              el("span", { className: "small muted", textContent: "extractors ($defs/extractorName):" }),
              el("div", { className: "extractor-pills" }, extChecks),
            ]),
          ]);
        });
        servicesList.replaceChildren(...svcNodes);
      }

      if (schemasList) {
        const scNodes = (state.schemas || []).map((sc, idx) => {
          const kindErrId = "err-sc-kind-" + idx;
          const kindSel = el(
            "select",
            { id: "sc-kind-" + idx, "aria-label": "Schema " + (idx + 1) + " kind", "aria-invalid": "false" },
            Core.SCHEMA_CONSTRAINTS.schemaKinds.map((k) =>
              el("option", { value: k, textContent: k, selected: sc.kind === k })
            )
          );
          kindSel.value = sc.kind || "protobuf";
          kindSel.addEventListener("change", () => {
            state.schemas[idx].kind = kindSel.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: kindSel, errElId: kindErrId, field: "schemas[" + idx + "].kind" });

          const pathErrId = "err-sc-path-" + idx;
          const pathIn = el("input", {
            type: "text",
            id: "sc-path-" + idx,
            value: sc.path || "",
            "aria-label": "Schema " + (idx + 1) + " path",
            "aria-invalid": "false",
          });
          pathIn.value = sc.path || "";
          pathIn.addEventListener("input", () => {
            state.schemas[idx].path = pathIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: pathIn, errElId: pathErrId, field: "schemas[" + idx + "].path" });

          const artifactErrId = "err-sc-artifact-" + idx;
          const artifactIn = el("input", {
            type: "text",
            id: "sc-artifact-" + idx,
            value: sc.artifact || "",
            placeholder: "build output path (optional)",
            "aria-label": "Schema " + (idx + 1) + " artifact",
            "aria-invalid": "false",
          });
          artifactIn.value = sc.artifact || "";
          artifactIn.addEventListener("input", () => {
            if (artifactIn.value === "") delete state.schemas[idx].artifact;
            else state.schemas[idx].artifact = artifactIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: artifactIn, errElId: artifactErrId, field: "schemas[" + idx + "].artifact" });

          const removeBtn = el("button", { type: "button", className: "btn", textContent: "Remove" });
          removeBtn.addEventListener("click", () => {
            state.schemas.splice(idx, 1);
            renderDynamicRows();
            renderOutputs(true);
          });

          return el("div", { className: "row-card" }, [
            el("div", { className: "row-card-head" }, [
              el("strong", { className: "small num", textContent: "schemas[" + idx + "]" }),
              removeBtn,
            ]),
            el("div", { className: "field-grid" }, [
              el("div", { className: "field" }, [
                el("label", { htmlFor: "sc-kind-" + idx, textContent: "kind" }),
                kindSel,
                el("span", { className: "field-error", id: kindErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "sc-path-" + idx, textContent: "path" }),
                pathIn,
                el("span", { className: "field-error", id: pathErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "sc-artifact-" + idx, textContent: "artifact (optional)" }),
                artifactIn,
                el("span", { className: "field-error", id: artifactErrId, hidden: "" }),
              ]),
            ]),
          ]);
        });
        schemasList.replaceChildren(...scNodes);
      }

      if (projectsList) {
        const prNodes = (state.projects || []).map((pr, idx) => {
          const kindErrId = "err-pr-kind-" + idx;
          const kindSel = el(
            "select",
            { id: "pr-kind-" + idx, "aria-label": "Project " + (idx + 1) + " kind", "aria-invalid": "false" },
            Core.SCHEMA_CONSTRAINTS.projectKinds.map((k) =>
              el("option", { value: k, textContent: k, selected: pr.kind === k })
            )
          );
          kindSel.value = pr.kind || "dbt";
          kindSel.addEventListener("change", () => {
            state.projects[idx].kind = kindSel.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: kindSel, errElId: kindErrId, field: "projects[" + idx + "].kind" });

          const pathErrId = "err-pr-path-" + idx;
          const pathIn = el("input", {
            type: "text",
            id: "pr-path-" + idx,
            value: pr.path || "",
            "aria-label": "Project " + (idx + 1) + " path",
            "aria-invalid": "false",
          });
          pathIn.value = pr.path || "";
          pathIn.addEventListener("input", () => {
            state.projects[idx].path = pathIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: pathIn, errElId: pathErrId, field: "projects[" + idx + "].path" });

          const targetErrId = "err-pr-target-" + idx;
          const targetIn = el("input", {
            type: "text",
            id: "pr-target-" + idx,
            value: pr.target || "",
            placeholder: "dbt target (optional)",
            "aria-label": "Project " + (idx + 1) + " target",
            "aria-invalid": "false",
          });
          targetIn.value = pr.target || "";
          targetIn.addEventListener("input", () => {
            if (targetIn.value === "") delete state.projects[idx].target;
            else state.projects[idx].target = targetIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: targetIn, errElId: targetErrId, field: "projects[" + idx + "].target" });

          const artifactErrId = "err-pr-artifact-" + idx;
          const artifactIn = el("input", {
            type: "text",
            id: "pr-artifact-" + idx,
            value: pr.artifact || "",
            placeholder: "manifest.json path (optional)",
            "aria-label": "Project " + (idx + 1) + " artifact",
            "aria-invalid": "false",
          });
          artifactIn.value = pr.artifact || "";
          artifactIn.addEventListener("input", () => {
            if (artifactIn.value === "") delete state.projects[idx].artifact;
            else state.projects[idx].artifact = artifactIn.value;
            renderOutputs(true);
          });
          rowFieldBindings.push({ input: artifactIn, errElId: artifactErrId, field: "projects[" + idx + "].artifact" });

          const removeBtn = el("button", { type: "button", className: "btn", textContent: "Remove" });
          removeBtn.addEventListener("click", () => {
            state.projects.splice(idx, 1);
            renderDynamicRows();
            renderOutputs(true);
          });

          return el("div", { className: "row-card" }, [
            el("div", { className: "row-card-head" }, [
              el("strong", { className: "small num", textContent: "projects[" + idx + "]" }),
              removeBtn,
            ]),
            el("div", { className: "field-grid" }, [
              el("div", { className: "field" }, [
                el("label", { htmlFor: "pr-kind-" + idx, textContent: "kind" }),
                kindSel,
                el("span", { className: "field-error", id: kindErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "pr-path-" + idx, textContent: "path" }),
                pathIn,
                el("span", { className: "field-error", id: pathErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "pr-target-" + idx, textContent: "target (optional)" }),
                targetIn,
                el("span", { className: "field-error", id: targetErrId, hidden: "" }),
              ]),
              el("div", { className: "field" }, [
                el("label", { htmlFor: "pr-artifact-" + idx, textContent: "artifact (optional)" }),
                artifactIn,
                el("span", { className: "field-error", id: artifactErrId, hidden: "" }),
              ]),
            ]),
          ]);
        });
        projectsList.replaceChildren(...prNodes);
      }
    }

    function syncTopInputs() {
      repoInput.value = state.repository || "";
      envInput.value = state.environment || "";
      ownerInput.value = state.owner || "";
      maxMinutesInput.value =
        state.build && state.build.max_minutes !== undefined ? String(state.build.max_minutes) : "5";
      reuseCheck.checked = !(state.build && state.build.reuse_artifacts === false);
      excludeInput.value = Array.isArray(state.exclude) ? state.exclude.join(", ") : "";
    }

    function renderOutputs(markTouched) {
      const validation = Core.validateLineageConfig(state);
      yamlCodeEl.textContent = Core.generateLineageYaml(state);

      const errByField = {};
      validation.errors.forEach((e) => {
        if (!errByField[e.field]) errByField[e.field] = e.message;
      });

      if (markTouched) {
        syncInputError(repoInput, "err-cfg-repository", errByField.repository);
        syncInputError(envInput, "err-cfg-environment", errByField.environment);
        syncInputError(ownerInput, "err-cfg-owner", errByField.owner);
        syncInputError(maxMinutesInput, "err-cfg-max-minutes", errByField["build.max_minutes"]);
        rowFieldBindings.forEach((b) => syncInputError(b.input, b.errElId, errByField[b.field]));
      } else {
        syncInputError(repoInput, "err-cfg-repository", null);
        syncInputError(envInput, "err-cfg-environment", null);
        syncInputError(ownerInput, "err-cfg-owner", null);
        syncInputError(maxMinutesInput, "err-cfg-max-minutes", null);
        rowFieldBindings.forEach((b) => syncInputError(b.input, b.errElId, null));
      }

      if (validation.valid) {
        validationPanel.className = "val-status is-valid";
        const zeroUnitsNote =
          validation.unitCount === 0
            ? " Add at least one service, schema, or project unit to scan."
            : "";
        validationPanel.replaceChildren(
          el("strong", { textContent: "lineage-ci validate: configuration valid (exit 0)" }),
          el("p", {
            className: "small",
            textContent:
              "Configured units: " +
              validation.unitCount +
              " (" +
              (state.services ? state.services.length : 0) +
              " services, " +
              (state.schemas ? state.schemas.length : 0) +
              " schemas, " +
              (state.projects ? state.projects.length : 0) +
              " projects)." +
              zeroUnitsNote,
          })
        );
        if (markTouched) announceValidation("Configuration valid with " + validation.unitCount + " units.");
      } else {
        validationPanel.className = "val-status is-invalid";
        validationPanel.replaceChildren(
          el("strong", {
            textContent:
              "lineage-ci validate: " + validation.messages.length + " schema diagnostic(s) (fail-open exit 0)",
          }),
          el(
            "ul",
            { className: "bullet-list" },
            validation.messages.map((msg) => el("li", null, el("code", { textContent: msg })))
          )
        );
        if (markTouched) announceValidation("Validation error: " + validation.messages.join("; "));
      }
    }

    function loadPreset(presetKey) {
      const preset = Core.PRESETS[presetKey];
      if (!preset) return;
      currentPreset = presetKey;
      state = cloneConfig(preset.config);
      if (presetBar) {
        presetBar.querySelectorAll("button[data-preset]").forEach((btn) => {
          btn.setAttribute("aria-pressed", String(btn.getAttribute("data-preset") === presetKey));
        });
      }
      syncTopInputs();
      renderDynamicRows();
      const showPresetErrors = presetKey.startsWith("invalid-");
      renderOutputs(showPresetErrors);
    }

    if (presetBar) {
      presetBar.addEventListener("click", (event) => {
        const btn = event.target && typeof event.target.closest === "function"
          ? event.target.closest("button[data-preset]")
          : null;
        if (!btn) return;
        loadPreset(btn.getAttribute("data-preset"));
      });
    }

    repoInput.addEventListener("input", () => {
      if (repoInput.value === "") delete state.repository;
      else state.repository = repoInput.value;
      renderOutputs(true);
    });
    envInput.addEventListener("input", () => {
      if (envInput.value === "") delete state.environment;
      else state.environment = envInput.value;
      renderOutputs(true);
    });
    ownerInput.addEventListener("input", () => {
      if (ownerInput.value === "") delete state.owner;
      else state.owner = ownerInput.value;
      renderOutputs(true);
    });
    maxMinutesInput.addEventListener("input", () => {
      const val = maxMinutesInput.value.trim();
      state.build = state.build || {};
      if (val === "") {
        delete state.build.max_minutes;
      } else {
        const parsed = Number(val);
        state.build.max_minutes = Number.isFinite(parsed) ? parsed : val;
      }
      renderOutputs(true);
    });
    reuseCheck.addEventListener("change", () => {
      state.build = state.build || {};
      state.build.reuse_artifacts = Boolean(reuseCheck.checked);
      renderOutputs(true);
    });
    excludeInput.addEventListener("input", () => {
      state.exclude = Core.parseExcludeGlobs(excludeInput.value);
      renderOutputs(true);
    });

    if (addServiceBtn) {
      addServiceBtn.addEventListener("click", () => {
        state.services = state.services || [];
        state.services.push({ name: "new-service", path: "src/new-service", language: "go", extractors: ["go-assembly"] });
        renderDynamicRows();
        renderOutputs(true);
      });
    }
    if (addSchemaBtn) {
      addSchemaBtn.addEventListener("click", () => {
        state.schemas = state.schemas || [];
        state.schemas.push({ kind: "protobuf", path: "proto/events.proto" });
        renderDynamicRows();
        renderOutputs(true);
      });
    }
    if (addProjectBtn) {
      addProjectBtn.addEventListener("click", () => {
        state.projects = state.projects || [];
        state.projects.push({ kind: "dbt", path: "analytics/dbt" });
        renderDynamicRows();
        renderOutputs(true);
      });
    }

    // Extractor catalog table & recommender
    function renderExtractorCatalog() {
      if (!extTableBody) return;
      if (extFilterBar) {
        extFilterBar.querySelectorAll("button[data-ext-filter]").forEach((btn) => {
          btn.setAttribute("aria-pressed", String(btn.getAttribute("data-ext-filter") === extFilter));
        });
      }
      const rows = Core.EXTRACTOR_CATALOG.filter(
        (entry) => extFilter === "all" || entry.status === extFilter
      ).map((entry) => {
        const badgeClass =
          entry.status === "registered"
            ? "c-ok"
            : entry.status === "schema-reserved"
            ? "c-part"
            : "c-na";
        const floorText =
          entry.floorPrecision !== null
            ? "P >= " + entry.floorPrecision.toFixed(2) + ", R >= " + entry.floorRecall.toFixed(2)
            : "n/a";
        return el("tr", null, [
          el("td", null, [
            el("code", { textContent: entry.name }),
            el("div", { className: "small muted", textContent: entry.wp }),
          ]),
          el("td", null, el("span", { className: "chip " + badgeClass, textContent: entry.badge })),
          el("td", { className: "small", textContent: entry.technologies.join(", ") }),
          el("td", { className: "num small", textContent: floorText }),
          el("td", {
            className: "num small",
            textContent: entry.deadlineSeconds !== null ? entry.deadlineSeconds.toFixed(1) + "s" : "n/a",
          }),
          el("td", { className: "small", textContent: entry.notes }),
        ]);
      });
      extTableBody.replaceChildren(...rows);
    }

    if (extFilterBar) {
      extFilterBar.addEventListener("click", (event) => {
        const btn = event.target && typeof event.target.closest === "function"
          ? event.target.closest("button[data-ext-filter]")
          : null;
        if (!btn) return;
        extFilter = btn.getAttribute("data-ext-filter") || "all";
        renderExtractorCatalog();
      });
    }

    function updateRecommendations() {
      if (!recSignalsEl || !recSummaryEl) return;
      const languages = [];
      const schemas = [];
      const projects = [];
      let hasBiExposures = false;
      let includeModelAssisted = false;

      recSignalsEl.querySelectorAll("input[type='checkbox']:checked").forEach((cb) => {
        const kind = cb.getAttribute("data-sig-kind");
        const val = cb.value;
        if (kind === "lang") languages.push(val);
        else if (kind === "schema") schemas.push(val);
        else if (kind === "project") projects.push(val);
        else if (kind === "bi") hasBiExposures = true;
        else if (kind === "llm") includeModelAssisted = true;
      });

      const rec = Core.recommendExtractors({
        languages: languages,
        schemas: schemas,
        projects: projects,
        hasBiExposures: hasBiExposures,
        includeModelAssisted: includeModelAssisted,
      });

      const children = [];
      children.push(
        el("p", { className: "small" }, [
          el("strong", { textContent: "Registered Extractors: " }),
          rec.recommended.length
            ? rec.recommended.map((e) => e.name).join(", ")
            : "none selected",
        ])
      );
      if (rec.reserved.length) {
        children.push(
          el("p", { className: "small" }, [
            el("strong", { textContent: "Schema-Reserved (Slice 2): " }),
            rec.reserved.map((e) => e.name + " (" + e.badge + ")").join(", "),
          ])
        );
      }
      if (rec.statedGaps.length) {
        children.push(
          el("p", { className: "small muted" }, [
            el("strong", { textContent: "Stated Gaps: " }),
            rec.statedGaps.map((g) => g.technology + " -> " + g.fallback).join("; "),
          ])
        );
      }
      children.push(
        el("p", {
          className: "small muted num",
          textContent: "7 conformance checks enforced: " + rec.conformanceChecks.join(", "),
        })
      );
      recSummaryEl.replaceChildren(...children);
    }

    if (recSignalsEl) {
      recSignalsEl.addEventListener("change", updateRecommendations);
      updateRecommendations();
    }

    loadPreset(currentPreset);
    renderExtractorCatalog();
  }

  function initPipelineSimulator() {
    const stageSel = document.getElementById("sim-stage");
    const healthSel = document.getElementById("sim-health");
    const gateSel = document.getElementById("sim-gate-mode");
    const changeSel = document.getElementById("sim-change-case");
    const versionCb = document.getElementById("sim-version-bumped");
    const signOffCb = document.getElementById("sim-sign-offs");
    const disputeCb = document.getElementById("sim-disputed");

    const manifestOut = document.getElementById("sim-manifest-out");
    const gateOut = document.getElementById("sim-gate-out");
    const commentOut = document.getElementById("sim-comment-out");
    const alertsOut = document.getElementById("sim-alerts-out");
    const disputeOut = document.getElementById("sim-dispute-out");

    if (!stageSel || !manifestOut || !gateOut) return;

    function runSim() {
      const result = Core.simulatePipeline({
        stage: stageSel.value,
        health: healthSel.value,
        gateMode: gateSel.value,
        changeCase: changeSel.value,
        versionBumped: Boolean(versionCb && versionCb.checked),
        signOffs: Boolean(signOffCb && signOffCb.checked),
        disputed: Boolean(disputeCb && disputeCb.checked),
      });

      manifestOut.textContent = JSON.stringify(
        {
          stage: result.stage,
          outcome: result.outcome,
          snapshotPath: result.snapshotPath,
          mergedStateMutated: result.mergedStateMutated,
          unitManifest: result.unitManifest,
        },
        null,
        2
      );

      gateOut.textContent = JSON.stringify(
        {
          exitCode: result.exitCode,
          mergeBlocked: result.mergeBlocked,
          conclusion: result.conclusion,
          gateResult: result.gateResult,
        },
        null,
        2
      );

      if (commentOut) {
        commentOut.textContent = JSON.stringify(result.commentJson, null, 2);
      }
      if (alertsOut) {
        alertsOut.textContent = JSON.stringify(result.alerts, null, 2);
      }
      if (disputeOut) {
        disputeOut.textContent = result.disputeResult
          ? JSON.stringify(result.disputeResult, null, 2)
          : "No dispute submitted (toggle 'Simulate \"this is wrong\" dispute' to queue disagreeing item).";
      }
    }

    [stageSel, healthSel, gateSel, changeSel, versionCb, signOffCb, disputeCb].forEach((ctrl) => {
      if (ctrl) ctrl.addEventListener("change", runSim);
    });

    runSim();
  }

  function init() {
    initThemeToggle();
    initCopyController();
    initWaveLedger();
    initOnboardingFlow();
    initChecklist();
    initSelfCheck();
    initYamlBuilderAndExtractors();
    initPipelineSimulator();
  }

  if (typeof document !== "undefined") {
    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", init);
    } else {
      init();
    }
  }

  if (typeof module === "object" && module.exports) {
    module.exports = { init: init };
  }
})(typeof globalThis !== "undefined" ? globalThis : this);
