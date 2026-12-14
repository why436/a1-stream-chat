/* app.js — WebSocket 客户端与 UI 渲染
 *
 * 设计原则：浏览器只做「渲染 + 事件转发」，不产生任何权威数据。
 * 用户消息也要等服务端 message:user 回显后才上屏，保证顺序与 id 唯一正确。
 * 所有用户内容一律用 textContent 写入（防 XSS），前端不含任何 API Key。
 */
(() => {
  'use strict';

  const $ = (id) => document.getElementById(id);
  const els = {
    sessionList: $('session-list'),
    sessionCount: $('session-count'),
    newSessionBtn: $('new-session-btn'),
    currentTitle: $('current-title'),
    sessionIdLabel: $('session-id-label'),
    modeBadge: $('mode-badge'),
    connIndicator: $('conn-indicator'),
    connText: $('conn-text'),
    themeBtn: $('theme-btn'),
    aiStatus: $('ai-status'),
    aiStatusText: $('ai-status-text'),
    aiStatusDetail: $('ai-status-detail'),
    messages: $('messages'),
    emptyHint: $('empty-hint'),
    scrollBottom: $('scroll-bottom'),
    input: $('input'),
    sendBtn: $('send-btn'),
    sendLabel: $('send-label'),
    charCount: $('char-count'),
    errorToast: $('error-toast'),
  };

  const state = {
    ws: null,
    connected: false,
    reconnectAttempts: 0,
    sessionId: null,
    sessions: [],
    pendingCreate: false,
    autoScroll: true,
    aiGenerating: false,
    bubbles: new Map(), // message_id -> { el, bubble, meta, placeholder, finalized }
    idleTimer: null,
    toastTimer: null,
    idleTimeout: 30,
    lastActivity: Date.now(),
    // 与服务端 awaiting_user_reply 闩锁同步：本轮已主动询问后不再显示倒计时
    idleAsked: false,
    // 运行模式来自 hello 帧；模拟模式下所有 AI 气泡都会打「非真实 AI」标签
    isMock: true,
    mockReason: '',
    // 上游错误后保持明确的失败状态，直到下一次用户发言 / 新一轮生成
    errorActive: false,
  };

  const MAX_LEN = 2000;

  const ERROR_TITLES = {
    AI_AUTH_FAILED: 'API Key 无效或未授权',
    AI_INSUFFICIENT_BALANCE: '模型账户余额不足',
    AI_RATE_LIMIT: '请求过于频繁 / 达到并发上限',
    AI_TIMEOUT: '模型请求超时',
    AI_CONNECTION_FAILED: '无法连接模型服务',
    AI_BAD_REQUEST: '模型名或请求参数有误',
    AI_EMPTY_REPLY: '模型未返回可见文本',
    AI_STREAM_UNSUPPORTED: '上游未返回 SSE 流式响应',
    AI_UPSTREAM_5XX: '模型服务暂时不可用',
    AI_UPSTREAM_ERROR: '大模型服务不可用',
    AI_INTERNAL_ERROR: '服务端生成异常',
    EMPTY_MESSAGE: '消息不能为空',
    MESSAGE_TOO_LONG: '消息过长',
    SESSION_NOT_FOUND: '会话不存在',
    BAD_FRAME: '无效数据帧',
  };

  // ---------------- 工具 ----------------
  function wsUrl() {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    return `${proto}//${location.host}/ws`;
  }

  function send(obj) {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify(obj));
      return true;
    }
    showToast('连接尚未就绪，请稍候…');
    return false;
  }

  function formatTime(iso) {
    if (!iso) return '';
    const d = new Date(iso);
    if (isNaN(d.getTime())) return '';
    return d.toLocaleTimeString('zh-CN', { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
  }

  function showToast(text, duration = 4200) {
    els.errorToast.textContent = text;
    els.errorToast.hidden = false;
    clearTimeout(state.toastTimer);
    state.toastTimer = setTimeout(() => { els.errorToast.hidden = true; }, duration);
  }

  function setConn(kind, text) {
    els.connIndicator.className = `conn conn-${kind}`;
    els.connText.textContent = text;
  }

  function setAIStatus(status, text, detail) {
    els.aiStatus.dataset.state = status;
    els.aiStatusText.textContent = text;
    els.aiStatusDetail.textContent = detail || '';
  }

  function scheduleIdle() {
    clearTimeout(state.idleTimer);
    state.idleTimer = setTimeout(() => {
      if (!state.aiGenerating && !state.errorActive) setAIStatus('idle', '等待输入');
    }, 2200);
  }

  // v2：把服务端的空闲阈值可视化，演示「AI 主动开口」时不必盲等
  function resetIdleCountdown() {
    state.lastActivity = Date.now();
    updateIdleDetail();
  }

  function updateIdleDetail() {
    if (!state.connected) { els.aiStatusDetail.textContent = '连接断开'; return; }
    const modeLabel = state.isMock ? '模拟模式（非真实 AI）' : 'API 模式';
    if (state.errorActive) {
      els.aiStatusDetail.textContent = `${modeLabel} · 上次生成失败，见上方提示`;
      return;
    }
    if (state.aiGenerating) {
      els.aiStatusDetail.textContent = `${modeLabel} · AI 正在生成`;
      return;
    }
    if (state.idleAsked) {
      els.aiStatusDetail.textContent = `${modeLabel} · 已主动询问，等你回复`;
      return;
    }
    const elapsed = (Date.now() - state.lastActivity) / 1000;
    const remain = Math.max(0, Math.ceil(state.idleTimeout - elapsed));
    els.aiStatusDetail.textContent = `${modeLabel} · 沉默 ${remain}s 后 AI 将主动开口`;
  }

  function scrollToBottomIfNeeded() {
    if (state.autoScroll) els.messages.scrollTop = els.messages.scrollHeight;
  }

  // ---------------- 消息气泡 ----------------
  function createBubble(id, role, opts = {}) {
    const key = String(id);
    if (state.bubbles.has(key)) return state.bubbles.get(key);

    const el = document.createElement('div');
    el.className = `message ${role}`;
    el.dataset.messageId = key;

    const avatar = document.createElement('div');
    avatar.className = 'avatar';
    avatar.textContent = role === 'ai' ? 'AI' : '我';

    const wrap = document.createElement('div');
    wrap.className = 'bubble-wrap';

    const bubble = document.createElement('div');
    bubble.className = 'bubble';

    const meta = document.createElement('div');
    meta.className = 'message-meta';
    const time = document.createElement('span');
    time.className = 'time';
    time.textContent = opts.time || formatTime(opts.iso) || formatTime(new Date().toISOString());
    meta.appendChild(time);

    wrap.append(bubble, meta);
    el.append(avatar, wrap);
    els.messages.appendChild(el);

    const rec = { el, bubble, meta, placeholder: false, finalized: false };
    state.bubbles.set(key, rec);
    els.emptyHint.hidden = true;
    return rec;
  }

  function ensureBubble(id) {
    return createBubble(id, 'ai', {});
  }

  function addTag(rec, text, cls) {
    const exists = Array.from(rec.meta.querySelectorAll('.tag')).some((t) => t.textContent === text);
    if (exists) return;
    const tag = document.createElement('span');
    tag.className = `tag ${cls || ''}`.trim();
    tag.textContent = text;
    rec.meta.appendChild(tag);
  }

  // 模拟模式的每条 AI 消息都显式标注，绝不把占位文本伪装成真实模型回复
  function markMock(rec) {
    if (state.isMock) addTag(rec, '模拟 · 非真实 AI', 'mock');
  }

  function showThinking(rec) {
    if (rec.finalized || rec.placeholder) return;
    rec.placeholder = true;
    rec.bubble.textContent = '';
    const label = document.createElement('span');
    label.className = 'thinking-text';
    label.textContent = '正在思考';
    const typing = document.createElement('span');
    typing.className = 'typing';
    for (let i = 0; i < 3; i += 1) typing.appendChild(document.createElement('i'));
    rec.bubble.append(label, typing);
  }

  function appendDelta(rec, delta) {
    if (rec.finalized) return;
    if (rec.placeholder) {
      rec.bubble.textContent = '';
      rec.placeholder = false;
    }
    rec.bubble.appendChild(document.createTextNode(delta));
    rec.bubble.querySelectorAll('.caret').forEach((n) => n.remove());
    const caret = document.createElement('span');
    caret.className = 'caret';
    rec.bubble.appendChild(caret);
  }

  function finalizeBubble(rec, content) {
    rec.bubble.textContent = (content && content.length) ? content : '（本条未生成文本）';
    rec.placeholder = false;
    rec.finalized = true;
    scrollToBottomIfNeeded();
  }

  function renderStoredMessage(msg) {
    const role = msg.role === 'user' ? 'user' : 'ai';
    const rec = createBubble(msg.id, role, { iso: msg.created_at });
    rec.bubble.textContent = msg.content || '（本条未生成文本）';

    if (role === 'ai') markMock(rec);
    const trigger = (msg.meta && msg.meta.trigger) || '';
    if (trigger === 'greeting') addTag(rec, 'AI 主动发起', 'proactive');
    if (trigger === 'idle') addTag(rec, 'AI 主动询问', 'proactive');
    if (msg.meta && typeof msg.meta.chunks === 'number') addTag(rec, `流式 ${msg.meta.chunks} 块`, '');
    if (msg.meta && msg.meta.error_code) addTag(rec, '生成失败', 'error');
    if (msg.status === 'interrupted') addTag(rec, '已中断 · 已保留', 'interrupted');
    if (msg.status === 'streaming') {
      // 重连时服务端仍在生成：显示动态输入状态，后续 chunk 会继续追加
      rec.bubble.textContent = msg.content || '';
      const caret = document.createElement('span');
      caret.className = 'caret';
      rec.bubble.appendChild(caret);
    } else {
      rec.finalized = true;
    }
  }

  function clearMessages() {
    state.bubbles.clear();
    els.messages.innerHTML = '';
    els.messages.appendChild(els.emptyHint);
    els.emptyHint.hidden = false;
    state.autoScroll = true;
    els.scrollBottom.hidden = true;
    els.messages.scrollTop = 0;
  }

  // 会话是渲染状态的边界：旧会话的「生成中 / 失败 / 已问过」绝不能带进新会话，
  // 否则 A 会话残留的状态栏与发送按钮会显示在 B 会话界面上。
  function resetViewState() {
    clearMessages();
    state.aiGenerating = false;
    state.errorActive = false;
    state.idleAsked = false;
    updateSendButton();
  }

  // ---------------- 会话列表 ----------------
  function renderSessions() {
    els.sessionList.innerHTML = '';
    els.sessionCount.textContent = String(state.sessions.length);

    if (!state.sessions.length) {
      const empty = document.createElement('div');
      empty.className = 'session-empty';
      empty.textContent = '暂无会话，点击上方按钮新建';
      els.sessionList.appendChild(empty);
      return;
    }

    state.sessions.forEach((s) => {
      const item = document.createElement('div');
      item.className = `session-item${s.id === state.sessionId ? ' active' : ''}`;
      item.setAttribute('role', 'listitem');
      item.title = s.title;

      const icon = document.createElement('div');
      icon.className = 's-icon';
      icon.textContent = '◈';

      const body = document.createElement('div');
      body.className = 's-body';
      const title = document.createElement('div');
      title.className = 's-title';
      title.textContent = s.title;
      const meta = document.createElement('div');
      meta.className = 's-meta';
      meta.textContent = `${s.message_count} 条 · ${s.preview || '暂无消息'}`;
      body.append(title, meta);

      const del = document.createElement('button');
      del.className = 's-delete';
      del.type = 'button';
      del.title = '删除会话';
      del.textContent = '×';
      del.addEventListener('click', (e) => {
        e.stopPropagation();
        if (!window.confirm(`删除会话「${s.title}」及其全部消息？`)) return;
        send({ type: 'session:delete', session_id: s.id });
        if (state.sessionId === s.id) {
          state.sessionId = null;
          clearMessages();
          els.currentTitle.textContent = '正在选择会话…';
          els.sessionIdLabel.textContent = '';
        }
      });

      item.append(icon, body, del);
      item.addEventListener('click', () => switchSession(s.id));
      els.sessionList.appendChild(item);
    });
  }

  function switchSession(id) {
    state.sessionId = id;
    const s = state.sessions.find((x) => x.id === id);
    els.currentTitle.textContent = s ? s.title : '会话';
    els.sessionIdLabel.textContent = `session_id: ${id.slice(0, 12)}…`;
    renderSessions();
    resetViewState();
    setAIStatus('idle', '正在加载历史…');
    send({ type: 'session:switch', session_id: id });
  }

  // ---------------- 输入与发送按钮 ----------------
  function updateSendButton() {
    if (state.aiGenerating) {
      els.sendLabel.textContent = '插话发送';
      els.sendBtn.classList.add('interrupting');
      els.input.placeholder = 'AI 正在回复… 直接输入即可插话，旧回复会立即停下并保留';
    } else {
      els.sendLabel.textContent = '发送';
      els.sendBtn.classList.remove('interrupting');
      els.input.placeholder = '输入消息… AI 正在回复时也可以直接插话';
    }
  }

  function autoResize() {
    els.input.style.height = 'auto';
    els.input.style.height = `${Math.min(els.input.scrollHeight, 132)}px`;
  }

  function sendMessage() {
    const text = els.input.value;
    if (!text.trim()) { showToast('消息不能为空'); return; }
    if (!state.sessionId) { showToast('请先选择或新建一个会话'); return; }
    if (!send({ type: 'message:send', session_id: state.sessionId, content: text })) return;
    els.input.value = '';
    autoResize();
    els.charCount.textContent = `0 / ${MAX_LEN}`;
    state.autoScroll = true;
    els.scrollBottom.hidden = true;
  }

  // ---------------- WebSocket 帧分发 ----------------
  // 帧归属双保险：服务端 broadcast 只发给「当前仍绑定该会话」的连接并统一补
  // session_id；前端再校验一次，切会话 / 重连瞬间的在途旧帧一律丢弃。
  // 没有 session_id 的帧只有两类：全局帧（hello / pong / session:list /
  // session:created）与针对本连接的命令错误（_error），它们不携带会话内容。
  function handle(frame, ws) {
    const type = frame.type;
    const d = frame.data || {};

    // 旧 WebSocket 实例的残留帧（重连后旧 onmessage 仍可能触发）
    if (ws && state.ws !== ws) return;
    // 会话帧必须属于当前正在展示的会话，否则「画的是 A、显示的是 B」
    const frameSid = d.session_id ? String(d.session_id) : null;
    if (frameSid && frameSid !== state.sessionId) return;

    switch (type) {
      case 'hello': {
        const mock = d.mode === 'mock';
        state.isMock = mock;
        state.mockReason = d.mock_reason || '';
        state.errorActive = false;
        els.modeBadge.textContent = mock
          ? (state.mockReason.includes('未配置') ? '本地模拟 · 未配置 API Key' : '本地模拟 · 已强制')
          : `API · ${d.model}`;
        els.modeBadge.className = `badge badge-mode ${mock ? 'mock' : 'api'}`;
        els.modeBadge.title = `${d.note || ''}${state.mockReason ? `（原因：${state.mockReason}）` : ''}`;
        state.idleTimeout = Number(d.idle_timeout) || 30;
        setAIStatus('idle', '等待输入', mock
          ? '未配置 API Key · 占位降级流 · 未调用大模型'
          : `${d.provider_label || d.provider || '模型服务'} · 真实流式 API`);
        resetIdleCountdown();
        break;
      }
      case 'pong':
        break;
      case 'session:list': {
        state.sessions = d.sessions || [];
        if (state.sessionId && !state.sessions.some((s) => s.id === state.sessionId)) {
          state.sessionId = null;
          resetViewState();
        }
        renderSessions();
        if (!state.sessionId && state.sessions.length) {
          switchSession(state.sessions[0].id);
        } else if (!state.sessions.length && !state.pendingCreate) {
          state.pendingCreate = true;
          send({ type: 'session:create' });
        }
        break;
      }
      case 'session:created':
        state.pendingCreate = false;
        send({ type: 'session:list' });
        switchSession(d.session.id);
        break;
      case 'history':
        if (d.session_id !== state.sessionId) return; // 丢弃乱序到达的旧会话历史
        clearMessages();
        (d.messages || []).forEach(renderStoredMessage);
        state.idleAsked = Boolean(d.awaiting_user_reply);
        setAIStatus('idle', '历史已加载');
        scrollToBottomIfNeeded();
        break;
      case 'message:user':
        if (state.bubbles.has(String(d.message.id))) return;
        state.idleAsked = false; // 用户开口 → 解除本轮闩锁
        state.errorActive = false;
        {
          const rec = createBubble(d.message.id, 'user', { iso: d.message.created_at });
          rec.bubble.textContent = d.message.content;
          rec.finalized = true;
          scrollToBottomIfNeeded();
        }
        break;
      case 'ai:proactive': {
        const rec = ensureBubble(d.message_id);
        const isIdle = d.trigger === 'idle';
        const label = isIdle ? 'AI 主动询问' : 'AI 主动发起';
        addTag(rec, label, 'proactive');
        markMock(rec);
        if (isIdle) state.idleAsked = true; // 本轮只问一次，界面同步收起倒计时
        setAIStatus('thinking', isIdle ? 'AI 主动询问中…' : 'AI 主动发起对话…');
        break;
      }
      case 'ai:status': {
        const s = d.status;
        if (s === 'thinking') {
          state.aiGenerating = true;
          state.errorActive = false;
          setAIStatus('thinking', 'AI 正在思考…');
          showThinking(ensureBubble(d.message_id));
        } else if (s === 'streaming') {
          state.aiGenerating = true;
          setAIStatus('streaming', 'AI 正在回复…');
        } else if (s === 'done') {
          state.aiGenerating = false;
          setAIStatus('done', '回复完成');
          scheduleIdle();
        } else if (s === 'interrupted') {
          setAIStatus('interrupted', '回复被打断 · 已生成部分已保留');
          scheduleIdle();
        }
        updateSendButton();
        break;
      }
      case 'ai:chunk':
        appendDelta(ensureBubble(d.message_id), d.delta);
        scrollToBottomIfNeeded();
        break;
      case 'ai:done': {
        const doneRec = ensureBubble(d.message_id);
        finalizeBubble(doneRec, d.content);
        markMock(doneRec);
        if (typeof d.chunks === 'number') {
          const seconds = (Number(d.elapsed_ms || 0) / 1000).toFixed(1);
          addTag(doneRec, `流式 ${d.chunks} 块 · ${seconds}s`, '');
        }
        state.aiGenerating = false;
        state.errorActive = false;
        setAIStatus('done', '回复完成');
        updateSendButton();
        scheduleIdle();
        break;
      }
      case 'ai:interrupted': {
        const rec = ensureBubble(d.message_id);
        finalizeBubble(rec, d.content);
        markMock(rec);
        addTag(rec, '已中断 · 已保留', 'interrupted');
        state.aiGenerating = false;
        setAIStatus('interrupted', '回复被打断 · 已生成部分已保留');
        updateSendButton();
        break;
      }
      case 'error': {
        const title = ERROR_TITLES[d.code] || d.code || '发生错误';
        const parts = [title];
        if (d.message) parts.push(d.message);
        if (d.hint) parts.push(`处理建议：${d.hint}`);
        showToast(parts.join('\n'), 10000);
        setAIStatus('error', `生成失败 · ${title}`);
        state.aiGenerating = false;
        state.errorActive = true;
        updateSendButton();
        if (d.message_id) addTag(ensureBubble(d.message_id), '生成失败', 'error');
        break;
      }
      default:
        console.warn('未知帧类型', type);
    }

    // 用户发言或 AI 说完都会重置服务端空闲计时，前端倒计时与之保持一致
    if (['ai:done', 'ai:interrupted', 'message:user', 'history'].includes(type)) {
      resetIdleCountdown();
    }
  }

  // ---------------- 连接与重连 ----------------
  function connect() {
    const ws = new WebSocket(wsUrl());
    state.ws = ws;

    ws.onopen = () => {
      state.connected = true;
      state.reconnectAttempts = 0;
      setConn('ok', '已连接');
      send({ type: 'session:list' });
      if (state.sessionId) send({ type: 'session:switch', session_id: state.sessionId });
    };

    ws.onmessage = (event) => {
      let frame;
      try { frame = JSON.parse(event.data); } catch (err) {
        console.error('无法解析服务端帧', event.data);
        return;
      }
      try { handle(frame, ws); } catch (err) { console.error('处理帧失败', frame, err); }
    };

    ws.onclose = () => {
      state.connected = false;
      state.aiGenerating = false;
      updateSendButton();
      setConn('down', '已断开 · 重连中');
      setAIStatus('idle', '连接断开，正在重连');
      scheduleReconnect();
    };

    ws.onerror = () => { /* onclose 随后触发，统一在 onclose 处理 */ };
  }

  function scheduleReconnect() {
    const attempt = state.reconnectAttempts;
    const delay = Math.min(1000 * (2 ** attempt), 8000);
    state.reconnectAttempts = Math.min(attempt + 1, 4);
    setConn('down', `${Math.round(delay / 1000)}s 后重连`);
    setTimeout(connect, delay);
  }

  // ---------------- 事件绑定与初始化 ----------------
  function initTheme() {
    const saved = localStorage.getItem('alchemyst-theme');
    const prefersDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
    document.documentElement.dataset.theme = saved || (prefersDark ? 'dark' : 'light');
    els.themeBtn.addEventListener('click', () => {
      const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
      document.documentElement.dataset.theme = next;
      localStorage.setItem('alchemyst-theme', next);
    });
  }

  function bindEvents() {
    els.newSessionBtn.addEventListener('click', () => {
      state.pendingCreate = true;
      send({ type: 'session:create' });
    });
    els.sendBtn.addEventListener('click', sendMessage);
    els.input.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) {
        e.preventDefault();
        sendMessage();
      }
    });
    els.input.addEventListener('input', () => {
      els.charCount.textContent = `${els.input.value.length} / ${MAX_LEN}`;
      autoResize();
    });
    els.messages.addEventListener('scroll', () => {
      const gap = els.messages.scrollHeight - els.messages.scrollTop - els.messages.clientHeight;
      state.autoScroll = gap < 120;
      els.scrollBottom.hidden = state.autoScroll;
    });
    els.scrollBottom.addEventListener('click', () => {
      state.autoScroll = true;
      els.scrollBottom.hidden = true;
      els.messages.scrollTop = els.messages.scrollHeight;
    });
    // 心跳：保持长连接活跃，也便于观察 pong
    setInterval(() => { if (state.connected) send({ type: 'ping' }); }, 25000);
    // 空闲倒计时每秒刷新
    setInterval(updateIdleDetail, 1000);
  }

  initTheme();
  bindEvents();
  updateSendButton();
  setConn('pending', '连接中');
  connect();
})();
