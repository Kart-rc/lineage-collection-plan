/* Ask Antigravity — Shared interactive Q&A drawer for all site/*.html pages.
   Builds all DOM nodes safely via createElement and textContent only. */
(function () {
  "use strict";

  const PAGE_STARTERS = {
    "index.html": [
      "Which guide should an application team start with to onboard a new repository?",
      "What is implemented across Waves 0–5 today versus what still needs human gate sign-off?",
      "How does the local Docker twin map to the target AWS architecture?"
    ],
    "lineage-onboarding-guide.html": [
      "What are the required fields in .lineage.yaml and how does lineage-ci validate them?",
      "What is the difference between a Covered flow and a Certified flow?",
      "Why does lineage-ci fail open when the lineage platform or Kafka is unreachable?"
    ],
    "lineage-components.html": [
      "How do static CI snapshots and runtime OTLP rollups merge into one bitemporal graph?",
      "Why are Kafka producer and consumer hops joined on topic name instead of trace links?",
      "How does the daily reconciler route static-only and runtime-only disagreements?"
    ],
    "lineage-plan-walkthrough.html": [
      "How does noisy-OR confidence move an edge from candidate to probable to confirmed?",
      "What happens when a PR renames a tier-1 field in warn mode versus block mode?",
      "Why do dormant edges stay in history after 30 days without runtime evidence?"
    ],
    "lineage-readiness-brief.html": [
      "What are the three hard-zero invariants enforced at release gate G4?",
      "How do flag-gated latent edges work with must-not-flow rules?",
      "Which external inputs or holdout requirements remain open before G4 approval?"
    ],
    "lineage-starter-kit.html": [
      "How do I run the first local checks and collector capture on the reference slice?",
      "What assumptions and top risks does the 30-day starter kit validate first?",
      "How does the twin isolate lineage Kafka and Neo4j from the demo services?"
    ],
    "element-lineage-blueprint.html": [
      "Why does ADR-002 own the thin lineage core and feed vendor catalogs as projections?",
      "How are DIRECT vs INDIRECT element dependencies stored without fanning out columns?",
      "How does the 4-term deterministic RCA score rank candidate root causes?"
    ]
  };

  function getPageFilename() {
    const raw = (window.location.pathname || "").split("/").pop();
    return raw && raw.endsWith(".html") ? raw : "index.html";
  }

  function getActiveSectionTitle() {
    const headings = Array.from(document.querySelectorAll("main h1, main h2, main h3, h1, h2, h3"))
      .filter((el) => !el.closest("dialog.ag-ask-drawer"));
    if (!headings.length) return document.title || getPageFilename();
    let best = headings[0];
    for (const h of headings) {
      const rect = h.getBoundingClientRect();
      if (rect.top <= 160) {
        best = h;
      } else {
        break;
      }
    }
    return (best.textContent || "").trim().slice(0, 140);
  }

  function extractPageExcerpt() {
    const root = document.querySelector("main") || document.body;
    if (!root) return "";
    const parts = [];
    const blocks = root.querySelectorAll("h1, h2, h3, p, li");
    for (const el of blocks) {
      if (el.closest("dialog.ag-ask-drawer")) continue;
      const text = (el.textContent || "").replace(/\s+/g, " ").trim();
      if (text) parts.push(text);
      if (parts.join("\n").length > 3500) break;
    }
    return parts.join("\n").slice(0, 3500);
  }

  function buildCopyablePrompt(ctx, question) {
    const lines = [
      `@[site/${ctx.page}]`,
      `Page: ${ctx.title || ctx.page}`,
    ];
    if (ctx.section) lines.push(`Section: ${ctx.section}`);
    if (ctx.selection) lines.push(`Selected text:\n> ${ctx.selection}`);
    lines.push(`\nQuestion: ${question}`);
    return lines.join("\n");
  }

  function searchCurrentPageOffline(question, selection) {
    const query = `${question} ${selection || ""}`.toLowerCase();
    const terms = Array.from(new Set(
      (query.match(/[a-z0-9][a-z0-9_-]{1,}/g) || []).filter(
        (w) => !["what", "when", "where", "which", "does", "with", "from", "this", "that", "have", "about", "into"].includes(w)
      )
    ));
    const root = document.querySelector("main") || document.body;
    if (!root) return [];
    const sections = [];
    let currentHeading = document.title || getPageFilename();
    let currentLines = [];
    const nodes = root.querySelectorAll("h1, h2, h3, h4, p, li, tr");
    for (const node of nodes) {
      if (node.closest("dialog.ag-ask-drawer")) continue;
      const text = (node.textContent || "").replace(/\s+/g, " ").trim();
      if (!text) continue;
      if (/^H[1-4]$/.test(node.tagName)) {
        if (currentLines.length) {
          sections.push({ heading: currentHeading, body: currentLines.join(" ") });
          currentLines = [];
        }
        currentHeading = text;
      } else {
        currentLines.push(text);
      }
    }
    if (currentLines.length) {
      sections.push({ heading: currentHeading, body: currentLines.join(" ") });
    }
    const scored = [];
    for (const sec of sections) {
      const hay = `${sec.heading} ${sec.body}`.toLowerCase();
      let score = 0;
      for (const term of terms) {
        if (hay.includes(term)) score += sec.heading.toLowerCase().includes(term) ? 2.5 : 1;
      }
      if (score > 0) scored.push({ score, heading: sec.heading, body: sec.body.slice(0, 420) });
    }
    scored.sort((a, b) => b.score - a.score);
    return scored.slice(0, 3);
  }

  // Runtime probe for discrete display transitions (Firefox 129+ parses allow-discrete
  // without transitioning display — modern-web-guidance: animate-to-from-top-layer).
  let supportsDisplayTransition;
  function canTransitionDisplay() {
    if (supportsDisplayTransition !== undefined) return supportsDisplayTransition;
    if (!window.CSS || typeof window.CSS.supports !== "function" || !window.CSS.supports("transition-behavior", "allow-discrete") || !document.body) {
      return false;
    }
    const probe = document.createElement("div");
    probe.style.cssText = "transition: display 1s allow-discrete !important; display: block;";
    document.body.appendChild(probe);
    window.getComputedStyle(probe).display;
    probe.style.display = "none";
    supportsDisplayTransition = window.getComputedStyle(probe).display === "block";
    probe.remove();
    return supportsDisplayTransition;
  }

  function supportsTopLayerExit() {
    return Boolean(window.CSS && typeof window.CSS.supports === "function" && window.CSS.supports("overlay", "auto") && canTransitionDisplay());
  }

  function supportsPopover() {
    return typeof HTMLElement !== "undefined" && Object.hasOwn(HTMLElement.prototype, "popover");
  }

  function appendInlineFormatted(container, text) {
    const pattern = /(\*\*[^*]+\*\*|`[^`]+`|\[[^\]]+\]\((https?:\/\/[^)\s]+)\))/g;
    let last = 0;
    let match;
    while ((match = pattern.exec(text)) !== null) {
      if (match.index > last) {
        container.appendChild(document.createTextNode(text.slice(last, match.index)));
      }
      const token = match[0];
      if (token.startsWith("**") && token.endsWith("**")) {
        const strong = document.createElement("strong");
        strong.textContent = token.slice(2, -2);
        container.appendChild(strong);
      } else if (token.startsWith("`") && token.endsWith("`")) {
        const code = document.createElement("code");
        code.textContent = token.slice(1, -1);
        container.appendChild(code);
      } else if (match[2]) {
        const label = token.slice(1, token.indexOf("]("));
        let safeHref = null;
        try {
          const parsed = new URL(match[2]);
          if (parsed.protocol === "http:" || parsed.protocol === "https:") {
            safeHref = parsed.href;
          }
        } catch (_) {
          safeHref = null;
        }
        if (safeHref) {
          const link = document.createElement("a");
          link.href = safeHref;
          link.target = "_blank";
          link.rel = "noopener noreferrer";
          link.textContent = label;
          container.appendChild(link);
        } else {
          container.appendChild(document.createTextNode(label));
        }
      }
      last = pattern.lastIndex;
    }
    if (last < text.length) {
      container.appendChild(document.createTextNode(text.slice(last)));
    }
  }

  function renderMarkdownSafely(container, markdown) {
    container.replaceChildren();
    const lines = String(markdown || "").replace(/\r\n/g, "\n").split("\n");
    let inFence = false;
    let fenceBuf = [];
    let listEl = null;

    function flushList() {
      listEl = null;
    }

    for (const line of lines) {
      if (line.trim().startsWith("```")) {
        flushList();
        if (inFence) {
          const pre = document.createElement("pre");
          const code = document.createElement("code");
          code.textContent = fenceBuf.join("\n");
          pre.appendChild(code);
          container.appendChild(pre);
          fenceBuf = [];
          inFence = false;
        } else {
          inFence = true;
        }
        continue;
      }
      if (inFence) {
        fenceBuf.push(line);
        continue;
      }
      const trimmed = line.trim();
      if (!trimmed) {
        flushList();
        continue;
      }
      if (trimmed.startsWith("### ")) {
        flushList();
        const h = document.createElement("h4");
        appendInlineFormatted(h, trimmed.slice(4));
        container.appendChild(h);
        continue;
      }
      if (trimmed.startsWith("## ")) {
        flushList();
        const h = document.createElement("h3");
        appendInlineFormatted(h, trimmed.slice(3));
        container.appendChild(h);
        continue;
      }
      if (/^[-*]\s+/.test(trimmed)) {
        if (!listEl) {
          listEl = document.createElement("ul");
          container.appendChild(listEl);
        }
        const li = document.createElement("li");
        appendInlineFormatted(li, trimmed.replace(/^[-*]\s+/, ""));
        listEl.appendChild(li);
        continue;
      }
      flushList();
      const p = document.createElement("p");
      appendInlineFormatted(p, trimmed);
      container.appendChild(p);
    }
    if (inFence && fenceBuf.length) {
      const pre = document.createElement("pre");
      const code = document.createElement("code");
      code.textContent = fenceBuf.join("\n");
      pre.appendChild(code);
      container.appendChild(pre);
    }
  }

  function initWidget() {
    if (document.getElementById("ag-ask-drawer")) return;

    const page = getPageFilename();
    const storageKey = `ag-ask-thread:${page}`;
    const state = {
      apiBase: window.location.protocol.startsWith("http") ? "" : "http://127.0.0.1:8765",
      backend: "offline",
      models: ["flash", "pro", "flash_lite"],
      selection: "",
      busy: false,
      messages: [],
    };

    try {
      const saved = JSON.parse(window.sessionStorage.getItem(storageKey) || "[]");
      if (Array.isArray(saved)) state.messages = saved;
    } catch (_) {
      state.messages = [];
    }

    function persistMessages() {
      try {
        window.sessionStorage.setItem(storageKey, JSON.stringify(state.messages.slice(-20)));
      } catch (_) {
        // Ignore storage quota errors in private browsing.
      }
    }

    // Floating launcher button
    const fab = document.createElement("button");
    fab.type = "button";
    fab.id = "ag-ask-fab";
    fab.className = "ag-ask-fab";
    fab.setAttribute("aria-haspopup", "dialog");
    fab.setAttribute("aria-controls", "ag-ask-drawer");

    const fabDot = document.createElement("span");
    fabDot.className = "ag-ask-fab-dot";
    fabDot.dataset.mode = "offline";
    fabDot.setAttribute("aria-hidden", "true");

    const fabLabel = document.createElement("span");
    fabLabel.textContent = "Ask Antigravity";

    const fabKbd = document.createElement("kbd");
    fabKbd.className = "ag-ask-fab-kbd";
    fabKbd.textContent = navigator.platform && navigator.platform.includes("Mac") ? "⌘K" : "Ctrl+K";

    fab.append(fabDot, fabLabel, fabKbd);

    // Quick selection chip
    const selChip = document.createElement("button");
    selChip.type = "button";
    selChip.className = "ag-ask-selection-chip";
    selChip.hidden = true;
    selChip.textContent = "Ask Antigravity about selection";

    // Non-modal top-layer <dialog popover="manual"> (Rule 2 in modern-web-guidance: dialog)
    const dialog = document.createElement("dialog");
    dialog.id = "ag-ask-drawer";
    dialog.className = "ag-ask-drawer";
    if (supportsPopover()) {
      dialog.setAttribute("popover", "manual");
    }
    dialog.setAttribute("aria-labelledby", "ag-ask-title");

    // Header
    const header = document.createElement("div");
    header.className = "ag-ask-header";

    const titleWrap = document.createElement("div");
    titleWrap.className = "ag-ask-title-wrap";
    const titleEl = document.createElement("h2");
    titleEl.id = "ag-ask-title";
    titleEl.className = "ag-ask-title";
    titleEl.textContent = "Ask Antigravity";

    const statusPill = document.createElement("span");
    statusPill.className = "ag-ask-status-pill";
    const statusDot = document.createElement("span");
    statusDot.className = "ag-ask-status-dot";
    statusDot.dataset.state = "offline";
    statusDot.setAttribute("aria-hidden", "true");
    const statusText = document.createElement("span");
    statusText.textContent = "Checking local Antigravity bridge...";
    statusPill.append(statusDot, statusText);
    titleWrap.append(titleEl, statusPill);

    const headerActions = document.createElement("div");
    headerActions.className = "ag-ask-header-actions";
    const clearBtn = document.createElement("button");
    clearBtn.type = "button";
    clearBtn.className = "ag-ask-icon-btn";
    clearBtn.textContent = "Clear";
    const closeBtn = document.createElement("button");
    closeBtn.type = "button";
    closeBtn.className = "ag-ask-icon-btn";
    closeBtn.setAttribute("aria-label", "Close Ask Antigravity");
    closeBtn.textContent = "Close";
    headerActions.append(clearBtn, closeBtn);
    header.append(titleWrap, headerActions);

    // Context strip
    const ctxStrip = document.createElement("div");
    ctxStrip.className = "ag-ask-context";
    const ctxRow = document.createElement("div");
    ctxRow.className = "ag-ask-context-row";
    const ctxPage = document.createElement("span");
    ctxPage.className = "ag-ask-context-code";
    ctxPage.textContent = `site/${page}`;
    const ctxSection = document.createElement("span");
    ctxSection.textContent = "";
    ctxRow.append(ctxPage, ctxSection);

    const selBox = document.createElement("div");
    selBox.className = "ag-ask-selection-box";
    selBox.hidden = true;
    const selText = document.createElement("span");
    selText.className = "ag-ask-selection-text";
    const selClear = document.createElement("button");
    selClear.type = "button";
    selClear.className = "ag-ask-icon-btn";
    selClear.textContent = "Drop";
    selClear.setAttribute("aria-label", "Clear selected text context");
    selBox.append(selText, selClear);
    ctxStrip.append(ctxRow, selBox);

    // Messages area
    const messagesEl = document.createElement("div");
    messagesEl.className = "ag-ask-messages";

    // Composer form
    const form = document.createElement("form");
    form.className = "ag-ask-composer";

    const qLabel = document.createElement("label");
    qLabel.className = "ag-ask-label";
    qLabel.htmlFor = "ag-ask-input";
    qLabel.textContent = "Question about this page or the lineage platform";

    const textarea = document.createElement("textarea");
    textarea.id = "ag-ask-input";
    textarea.className = "ag-ask-textarea";
    textarea.placeholder = "Ask anything about this diagram, schema, work package, or AWS setup...";
    textarea.required = true;
    textarea.autofocus = true;

    const controls = document.createElement("div");
    controls.className = "ag-ask-controls";

    const modelWrap = document.createElement("label");
    modelWrap.className = "ag-ask-label";
    modelWrap.htmlFor = "ag-ask-model";
    modelWrap.textContent = "Model ";
    const modelSelect = document.createElement("select");
    modelSelect.id = "ag-ask-model";
    modelSelect.className = "ag-ask-select";
    for (const [val, label] of [["flash", "Flash"], ["pro", "Pro"], ["flash_lite", "Flash Lite"]]) {
      const opt = document.createElement("option");
      opt.value = val;
      opt.textContent = label;
      modelSelect.appendChild(opt);
    }
    modelWrap.appendChild(modelSelect);

    const submitRow = document.createElement("div");
    submitRow.className = "ag-ask-submit-row";
    const copyPromptBtn = document.createElement("button");
    copyPromptBtn.type = "button";
    copyPromptBtn.className = "ag-ask-icon-btn";
    copyPromptBtn.textContent = "Copy for Antigravity";
    const sendBtn = document.createElement("button");
    sendBtn.type = "submit";
    sendBtn.className = "ag-ask-btn-primary";
    sendBtn.textContent = "Ask";
    submitRow.append(copyPromptBtn, sendBtn);
    controls.append(modelWrap, submitRow);

    const liveStatus = document.createElement("div");
    liveStatus.className = "ag-ask-live";
    liveStatus.setAttribute("role", "status");
    liveStatus.setAttribute("aria-live", "polite");

    form.append(qLabel, textarea, controls, liveStatus);
    dialog.append(header, ctxStrip, messagesEl, form);
    document.body.append(fab, selChip, dialog);

    function isOpen() {
      return supportsPopover() ? dialog.matches(":popover-open") : dialog.open;
    }

    function openDrawer() {
      ctxSection.textContent = getActiveSectionTitle();
      if (!isOpen()) {
        dialog.removeAttribute("data-closing");
        if (supportsPopover()) {
          dialog.showPopover();
        } else {
          dialog.show();
        }
      }
      probeHealth();
      textarea.focus();
    }

    async function closeDrawer() {
      if (!isOpen()) return;
      if (!supportsTopLayerExit()) {
        dialog.setAttribute("data-closing", "");
        const animations = typeof dialog.getAnimations === "function" ? dialog.getAnimations({ subtree: true }) : [];
        if (animations.length > 0) {
          await Promise.race([
            Promise.allSettled(animations.map((a) => a.finished)),
            new Promise((r) => window.setTimeout(r, 400)),
          ]);
        }
        if (!dialog.hasAttribute("data-closing")) return;
        dialog.removeAttribute("data-closing");
      }
      if (supportsPopover()) {
        dialog.hidePopover();
      } else {
        dialog.close();
      }
      fab.focus();
    }

    function updateSelectionUI(text) {
      state.selection = (text || "").trim().slice(0, 1200);
      if (state.selection) {
        selText.textContent = state.selection;
        selBox.hidden = false;
        selChip.hidden = isOpen();
      } else {
        selText.textContent = "";
        selBox.hidden = true;
        selChip.hidden = true;
      }
    }

    async function copyText(text, label) {
      try {
        await navigator.clipboard.writeText(text);
        liveStatus.textContent = label || "Copied grounded prompt for Antigravity.";
      } catch (_) {
        liveStatus.textContent = "Clipboard unavailable — copy directly from the message box.";
      }
    }

    function renderMessages() {
      messagesEl.replaceChildren();
      if (!state.messages.length) {
        const empty = document.createElement("div");
        empty.className = "ag-ask-empty";
        const intro = document.createElement("p");
        intro.textContent =
          "Ask questions directly about this page, highlight any text to include it as context, or pick a starter prompt:";
        const starters = document.createElement("div");
        starters.className = "ag-ask-starters";
        for (const q of PAGE_STARTERS[page] || PAGE_STARTERS["index.html"]) {
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "ag-ask-starter-btn";
          btn.textContent = q;
          btn.addEventListener("click", () => {
            textarea.value = q;
            submitQuestion(q);
          });
          starters.appendChild(btn);
        }
        empty.append(intro, starters);
        messagesEl.appendChild(empty);
        return;
      }

      for (const msg of state.messages) {
        const card = document.createElement("article");
        card.className = "ag-ask-msg";
        card.dataset.role = msg.role;

        const meta = document.createElement("div");
        meta.className = "ag-ask-msg-meta";
        const who = document.createElement("span");
        who.textContent = msg.role === "user" ? "You" : (msg.label || "Antigravity");
        const tag = document.createElement("span");
        tag.textContent = msg.meta || "";
        meta.append(who, tag);

        const body = document.createElement("div");
        body.className = "ag-ask-msg-body";
        if (msg.role === "user") {
          const p = document.createElement("p");
          p.textContent = msg.text;
          body.appendChild(p);
        } else {
          renderMarkdownSafely(body, msg.text);
        }

        card.append(meta, body);

        if (msg.copyPrompt) {
          const actions = document.createElement("div");
          actions.className = "ag-ask-msg-actions";
          const copyBtn = document.createElement("button");
          copyBtn.type = "button";
          copyBtn.className = "ag-ask-icon-btn";
          copyBtn.textContent = "Copy prompt for Antigravity";
          copyBtn.addEventListener("click", () => copyText(msg.copyPrompt, "Copied grounded prompt — paste into Antigravity."));
          actions.appendChild(copyBtn);
          card.appendChild(actions);
        }

        messagesEl.appendChild(card);
      }
      messagesEl.scrollTop = messagesEl.scrollHeight;
    }

    async function probeHealth() {
      try {
        const resp = await window.fetch(`${state.apiBase}/api/ask/health`, { method: "GET" });
        if (!resp.ok) throw new Error("unhealthy");
        const data = await resp.json();
        state.backend = data.backend || "local_docs";
        if (state.backend === "antigravity_ls") {
          statusDot.dataset.state = "online";
          fabDot.dataset.mode = "online";
          statusText.textContent = "Connected to local Antigravity";
        } else if (state.backend === "gemini_api") {
          statusDot.dataset.state = "online";
          fabDot.dataset.mode = "online";
          statusText.textContent = "Connected to Gemini API bridge";
        } else {
          statusDot.dataset.state = "online";
          fabDot.dataset.mode = "online";
          statusText.textContent = "Connected: Local repo docs bridge";
        }
      } catch (_) {
        state.backend = "offline";
        statusDot.dataset.state = "offline";
        fabDot.dataset.mode = "offline";
        statusText.textContent = "Offline page mode (run lineage-site for live Antigravity)";
      }
    }

    async function pollConversation(conversationId, assistantMsg) {
      const deadline = Date.now() + 90_000;
      while (Date.now() < deadline) {
        await new Promise((r) => window.setTimeout(r, 1500));
        try {
          const resp = await window.fetch(`${state.apiBase}/api/ask/conversations/${encodeURIComponent(conversationId)}`);
          if (!resp.ok) break;
          const data = await resp.json();
          if (data.runState === "RUN_STATE_IDLE") {
            assistantMsg.meta = `antigravity · ${conversationId.slice(0, 8)}`;
            assistantMsg.text = data.answer
              || (data.summary
                ? `${data.summary}\n\nOpen conversation \`${conversationId}\` in Antigravity to view the full thread.`
                : `Antigravity finished conversation \`${conversationId}\`. Open it in Antigravity to view the full response.`);
            persistMessages();
            renderMessages();
            liveStatus.textContent = "Antigravity responded.";
            return;
          }
        } catch (_) {
          break;
        }
      }
      assistantMsg.meta = `antigravity · ${conversationId.slice(0, 8)}`;
      assistantMsg.text =
        `Antigravity is still working on conversation \`${conversationId}\`. You can follow it live in the Antigravity app.`;
      persistMessages();
      renderMessages();
      liveStatus.textContent = "Conversation running in Antigravity.";
    }

    async function submitQuestion(rawQuestion) {
      const question = String(rawQuestion || "").trim();
      if (!question || state.busy) return;

      const ctx = {
        page,
        title: document.title || page,
        section: getActiveSectionTitle(),
        selection: state.selection,
        pageExcerpt: extractPageExcerpt(),
        model: modelSelect.value,
      };
      const groundedPrompt = buildCopyablePrompt(ctx, question);

      state.messages.push({ role: "user", text: question, meta: ctx.section ? ctx.section.slice(0, 32) : page });
      textarea.value = "";
      state.busy = true;
      sendBtn.disabled = true;
      liveStatus.textContent = "Asking Antigravity...";
      renderMessages();

      try {
        const resp = await window.fetch(`${state.apiBase}/api/ask`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ question, ...ctx }),
        });
        if (!resp.ok) {
          throw new Error(`HTTP ${resp.status}`);
        }
        const data = await resp.json();
        if (data.status === "running" && data.conversationId) {
          const msg = {
            role: "assistant",
            label: "Antigravity",
            meta: `running · ${String(data.conversationId).slice(0, 8)}`,
            text: `Started Antigravity conversation \`${data.conversationId}\`...\n\nWaiting for response...`,
            copyPrompt: groundedPrompt,
          };
          state.messages.push(msg);
          persistMessages();
          renderMessages();
          await pollConversation(data.conversationId, msg);
        } else {
          state.messages.push({
            role: "assistant",
            label: data.backend === "gemini_api" ? "Antigravity (Gemini)" : "Repo Docs Bridge",
            meta: data.backend || "bridge",
            text: data.answer || "No response returned.",
            copyPrompt: groundedPrompt,
          });
          persistMessages();
          renderMessages();
          liveStatus.textContent = "Answer ready.";
        }
      } catch (_) {
        // Offline / file:// graceful fallback: search current page + provide copyable Antigravity prompt.
        const hits = searchCurrentPageOffline(question, state.selection);
        const lines = [
          "The local Antigravity bridge is not running on `http://127.0.0.1:8765`.",
          "",
          "Start it from the repo root for live answers directly here:",
          "```sh\n.venv/bin/python scripts/serve_site.py\n```",
        ];
        if (hits.length) {
          lines.push("", "### Matching sections on this page");
          for (const h of hits) {
            lines.push(`- **${h.heading}:** ${h.body}`);
          }
        }
        state.messages.push({
          role: "assistant",
          label: "Offline Page Helper",
          meta: "local page search",
          text: lines.join("\n"),
          copyPrompt: groundedPrompt,
        });
        persistMessages();
        renderMessages();
        liveStatus.textContent = "Offline fallback shown — copy prompt or start lineage-site.";
      } finally {
        state.busy = false;
        sendBtn.disabled = false;
      }
    }

    fab.addEventListener("click", () => {
      if (isOpen()) closeDrawer();
      else openDrawer();
    });
    closeBtn.addEventListener("click", () => closeDrawer());
    clearBtn.addEventListener("click", () => {
      state.messages = [];
      persistMessages();
      renderMessages();
      liveStatus.textContent = "Cleared thread for this page.";
    });
    selClear.addEventListener("click", () => updateSelectionUI(""));
    selChip.addEventListener("click", () => {
      selChip.hidden = true;
      openDrawer();
    });
    copyPromptBtn.addEventListener("click", () => {
      const q = textarea.value.trim() || "Explain this section in detail.";
      const prompt = buildCopyablePrompt(
        { page, title: document.title || page, section: getActiveSectionTitle(), selection: state.selection },
        q
      );
      copyText(prompt, "Copied grounded prompt — paste directly into Antigravity.");
    });

    form.addEventListener("submit", (event) => {
      event.preventDefault();
      submitQuestion(textarea.value);
    });

    textarea.addEventListener("keydown", (event) => {
      if ((event.metaKey || event.ctrlKey) && event.key === "Enter") {
        event.preventDefault();
        submitQuestion(textarea.value);
      }
    });

    dialog.addEventListener("keydown", (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        closeDrawer();
      }
    });

    document.addEventListener("keydown", (event) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        if (isOpen()) closeDrawer();
        else openDrawer();
      }
    });

    document.addEventListener("selectionchange", () => {
      const sel = window.getSelection();
      if (!sel || sel.isCollapsed) return;
      const anchor = sel.anchorNode;
      if (anchor && anchor.parentElement && anchor.parentElement.closest("dialog.ag-ask-drawer")) return;
      const text = sel.toString().trim();
      if (text.length >= 6) {
        updateSelectionUI(text);
      }
    });

    renderMessages();
    probeHealth();
  }

  if (typeof module !== "undefined" && module.exports) {
    module.exports = { buildCopyablePrompt, renderMarkdownSafely, searchCurrentPageOffline };
  }

  if (typeof document !== "undefined") {
    if (document.readyState === "loading") {
      document.addEventListener("DOMContentLoaded", initWidget);
    } else {
      initWidget();
    }
  }
})();
