/** Parallel Tavern v1.2.3 — full fetch wrapper chain dispatch, deferred candidate commits, request-local routing. */

import * as stScript from '/script.js';
import { getStreamingReply, oai_settings } from '/scripts/openai.js';
import { extractReasoningFromData, extractReasoningSignatureFromData, parseReasoningFromString } from '/scripts/reasoning.js';
import { getRegexedString, regex_placement } from '/scripts/extensions/regex/engine.js';
import { compressRequest } from '/scripts/request-compression.js';

const EXT_ID = 'parallel-tavern';
const SETTINGS_KEY = 'parallel_tavern';
const PT_WRAPPER_FLAG = Symbol.for('__PARALLEL_TAVERN_FETCH__');
const PT_BYPASS_OUTER = Symbol.for('__PARALLEL_TAVERN_BYPASS_OUTER__');
const PT_CHAIN_CURSOR = Symbol.for('__PARALLEL_TAVERN_CHAIN_CURSOR__');

const GENERATE_ENDPOINTS = [
  '/api/backends/chat-completions/generate',
  '/api/backends/text-completions/generate',
  '/api/novelai/generate',
  '/api/kobold/generate',
];

const defaultSettings = {
  enabled: true,
  parallelCount: 2,          // 默认 2x（可在左下角 ☰ 菜单或扩展面板随时改 1~6）
  staggerMs: 350,            // 并发副请求错峰间隔毫秒（降低反代瞬时并发锁死概率）
  allowSwitchWhileGen: true, // 允许在生成期间切换角色卡并转入后台运行
  notifyOnBgFinish: true,    // 后台角色生成落盘后弹出通知
};

const runtime = {
  fgJob: null,
  jobs: new Map(),
  switching: false,
  fetchHooked: false,
  baseFetch: null,
  innerFetch: null,
  innerChain: [],
  activeLayerCursor: null,
  innerInFlightUrls: new Map(),
};

function getCtx() {
  return globalThis.SillyTavern?.getContext?.();
}

function getSettings() {
  const ctx = getCtx();
  if (!ctx?.extensionSettings) return { ...defaultSettings };
  if (!ctx.extensionSettings[SETTINGS_KEY]) {
    ctx.extensionSettings[SETTINGS_KEY] = { ...defaultSettings };
  }
  return Object.assign({}, defaultSettings, ctx.extensionSettings[SETTINGS_KEY]);
}

function saveSettings(patch) {
  const ctx = getCtx();
  if (!ctx?.extensionSettings) return;
  ctx.extensionSettings[SETTINGS_KEY] = {
    ...getSettings(),
    ...patch,
  };
  ctx.saveSettingsDebounced?.();
  syncOptionsMenuItem();
  syncSettingsInputs();
}

function isTargetGenerateUrl(urlStr) {
  if (!urlStr) return false;
  return GENERATE_ENDPOINTS.some((ep) => urlStr.includes(ep));
}

function makeJobId() {
  return `pt_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
}

function cloneSafe(val) {
  try {
    return structuredClone(val);
  } catch {
    return JSON.parse(JSON.stringify(val ?? null));
  }
}

function isJobInForegroundChat(job) {
  const ctx = getCtx();
  if (!ctx) return false;
  if (job.isGroup) {
    return Boolean(ctx.groupId && String(ctx.groupId) === String(job.groupId));
  }
  if (ctx.groupId) return false;
  const curChar = ctx.characters?.[ctx.characterId];
  if (!curChar) return false;
  return curChar.avatar === job.avatar && curChar.chat === job.fileName;
}

/**
 * 提取与清洗模型生成的正文与思考块（兼容 <thinking> 标签正则、推理块自动分离、AI_OUTPUT 正则）
 */
function finalizeGeneratedPayload(rawText, rawReasoning, charName) {
  const ctx = getCtx();
  let text = String(rawText ?? '');
  let reasoning = String(rawReasoning ?? '');

  const pu = ctx?.powerUserSettings;
  // 1. 若开启了酒馆原生 auto_parse reasoning，优先分离推理块
  if (!reasoning && pu?.reasoning?.auto_parse && pu?.reasoning?.prefix && pu?.reasoning?.suffix) {
    try {
      const parsed = parseReasoningFromString(text, { strict: Boolean(pu.reasoning.strict ?? true) });
      if (parsed && parsed.reasoning) {
        reasoning = parsed.reasoning;
        text = parsed.content;
      }
    } catch {
      // ignore
    }
  }

  // 2. 若文本开头自带 <thinking>...</thinking> 且预设里有剔除正则，先把其中的内容备份到 reasoning 思考栏，避免正则剔除后思考内容丢失
  if (!reasoning) {
    const thinkMatch = text.match(/^\s*<thinking\b[^>]*>([\s\S]*?)<\/thinking\s*>/i);
    if (thinkMatch && thinkMatch[1]?.trim()) {
      reasoning = thinkMatch[1].trim();
    }
  }

  if (typeof stScript.cleanUpMessage === 'function') {
    try {
      text = stScript.cleanUpMessage({
        getMessage: text,
        isImpersonate: false,
        isContinue: false,
        displayIncompleteSentences: false,
      });
    } catch {
      // fallback
    }
  } else {
    try {
      text = getRegexedString(text, regex_placement.AI_OUTPUT, { characterOverride: charName });
    } catch {
      // fallback
    }
  }

  if (reasoning) {
    try {
      reasoning = getRegexedString(reasoning, regex_placement.REASONING, { characterOverride: charName });
    } catch {
      // fallback
    }
  }

  if (pu?.trim_spaces) {
    text = text.trim();
    reasoning = reasoning.trim();
  }

  return { text, reasoning };
}

/**
 * 解析 SSE 流
 */
async function consumeSseReadable(readable, onEventData) {
  const reader = readable.pipeThrough(new TextDecoderStream('utf-8')).getReader();
  let buffer = '';
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += value;
      const chunks = buffer.split(/\r\n\r\n|\r\r|\n\n/g);
      buffer = chunks.pop() ?? '';
      for (const eventChunk of chunks) {
        const lines = eventChunk.split(/\r\n|\r|\n/g);
        let dataBuf = '';
        for (const line of lines) {
          if (line.startsWith('data:')) {
            dataBuf += (line.slice(5).startsWith(' ') ? line.slice(6) : line.slice(5)) + '\n';
          }
        }
        if (!dataBuf) continue;
        if (dataBuf.endsWith('\n')) dataBuf = dataBuf.slice(0, -1);
        if (dataBuf === '[DONE]') return;
        onEventData(dataBuf);
      }
    }
  } finally {
    try { reader.releaseLock(); } catch { /* ignore */ }
  }
}

/**
 * 将单个 SSE 事件应用到分支，返回本次是否有「真实有效字符进展」（用于喂狗，忽略假流式空 delta 心跳包！）
 */
function applyStreamEventToBranch(job, branch, rawData) {
  let parsed;
  try {
    parsed = JSON.parse(rawData);
  } catch {
    return false;
  }
  if (!parsed || typeof parsed !== 'object') return false;

  if (parsed.error) {
    const errText = typeof parsed.error === 'string' ? parsed.error : (parsed.error.message || JSON.stringify(parsed.error));
    throw new Error(errText);
  }

  const prevTextLen = branch.text.length;
  const prevReasonLen = branch.reasoning.length;

  if (job.mainApi === 'openai') {
    const stateObj = {
      reasoning: branch.reasoning,
      images: [],
      signature: branch.signature || '',
      toolSignatures: {},
    };
    const chunk = getStreamingReply(parsed, stateObj, {
      chatCompletionSource: job.chatCompletionSource,
    });
    branch.reasoning = stateObj.reasoning || '';
    if (stateObj.signature) branch.signature = stateObj.signature;
    if (typeof chunk === 'string' && chunk) {
      if (!branch.firstTokenAt) branch.firstTokenAt = Date.now();
      branch.text += chunk;
    }
  } else {
    const chunk = parsed?.choices?.[0]?.text ?? parsed?.content ?? parsed?.token ?? '';
    const rChunk = parsed?.choices?.[0]?.reasoning ?? parsed?.choices?.[0]?.thinking ?? '';
    if (rChunk) branch.reasoning += rChunk;
    if (chunk) {
      if (!branch.firstTokenAt) branch.firstTokenAt = Date.now();
      branch.text += chunk;
    }
  }

  return branch.text.length > prevTextLen || branch.reasoning.length > prevReasonLen;
}

function applyNonStreamJsonToBranch(job, branch, json) {
  if (!json || typeof json !== 'object') return;
  if (json.error) {
    const msg = typeof json.error === 'string' ? json.error : (json.error.message || json.response || 'API Error');
    throw new Error(msg);
  }
  const text = stScript.extractMessageFromData(json, job.mainApi) || '';
  const reasoning = extractReasoningFromData(json, {
    mainApi: job.mainApi,
    chatCompletionSource: job.chatCompletionSource,
  }) || '';
  const sig = extractReasoningSignatureFromData(json, {
    mainApi: job.mainApi,
    chatCompletionSource: job.chatCompletionSource,
  });
  branch.firstTokenAt = Date.now();
  branch.text = text;
  branch.reasoning = reasoning;
  if (sig) branch.signature = sig;
}

/**
 * 修正时间戳类型：酒馆原生 `gen_started` / `gen_finished` 必须存 ISO 字符串（与 `JSON.stringify(new Date())` 一致），
 * 且以该分支真正发出请求的时间 `branch.actualFetchStartedAt || branch.startedAt` 计算生成耗时，避免错峰排队时间污染计时器。
 */
async function buildSwipeRecord(job, branch, cleanText, cleanReasoning) {
  const ctx = getCtx();
  const realStartMs = branch.actualFetchStartedAt || branch.startedAt;
  const realFinishMs = Math.max(realStartMs, branch.finishedAt || Date.now());
  const startedIso = new Date(realStartMs).toISOString();
  const finishedIso = new Date(realFinishMs).toISOString();
  const sendDate = typeof ctx?.humanizedDateTime === 'function'
    ? ctx.humanizedDateTime()
    : new Date(realFinishMs).toISOString();
  const ttft = branch.firstTokenAt ? Math.max(0, branch.firstTokenAt - realStartMs) : null;
  const reasoningDuration = cleanReasoning && branch.firstTokenAt
    ? Math.max(0, branch.firstTokenAt - realStartMs)
    : null;

  let tokenCount = 0;
  if (ctx?.powerUserSettings?.message_token_count_enabled && typeof ctx.getTokenCountAsync === 'function') {
    try {
      tokenCount = await ctx.getTokenCountAsync((cleanReasoning || '') + cleanText, 0);
    } catch {
      tokenCount = 0;
    }
  }

  const extra = {
    api: job.chatCompletionSource || job.mainApi,
    model: job.model || '',
    reasoning: cleanReasoning || '',
    reasoning_duration: reasoningDuration,
    reasoning_type: cleanReasoning ? 'model' : null,
    reasoning_signature: branch.signature || null,
    time_to_first_token: ttft,
  };
  if (tokenCount > 0) extra.token_count = tokenCount;

  return {
    mes: cleanText,
    send_date: sendDate,
    gen_started: startedIso,
    gen_finished: finishedIso,
    extra,
  };
}

/**
 * 确保消息的 `swipes`、`swipe_info`、`variables` 三个数组严格等长对齐！
 * 原因：酒馆助手 (TavernHelper / MVU) 与 ST-Prompt-Template 会按 `swipes.length` 映射 `variables` 和 `swipe_info`，
 * 若长度不一致或未标记 `chatMetadata.tainted = true`，向右滑动时会发生槽位错位甚至触发 `PRISTINE_GREETING` 循环覆盖第 0 页！
 */
function ensureMessageSwipesArray(msg, baseVarSnapshot = null) {
  if (!Array.isArray(msg.swipes) || msg.swipes.length === 0) {
    msg.swipes = [String(msg.mes ?? '')];
  }
  if (typeof msg.swipe_id !== 'number' || Number.isNaN(msg.swipe_id)) {
    msg.swipe_id = Math.max(0, msg.swipes.length - 1);
  }
  msg.swipe_id = Math.max(0, Math.min(msg.swipe_id, msg.swipes.length - 1));

  if (!Array.isArray(msg.swipe_info)) {
    msg.swipe_info = [];
  }
  while (msg.swipe_info.length < msg.swipes.length) {
    const idx = msg.swipe_info.length;
    msg.swipe_info.push({
      send_date: msg.send_date,
      gen_started: msg.gen_started,
      gen_finished: msg.gen_finished,
      extra: idx === msg.swipe_id ? (cloneSafe(msg.extra) || {}) : {},
    });
  }

  if (Array.isArray(msg.variables)) {
    const fallbackVar = baseVarSnapshot ?? msg.variables[0] ?? {};
    while (msg.variables.length < msg.swipes.length) {
      msg.variables.push(cloneSafe(fallbackVar) || {});
    }
  }
}

/**
 * 安全地往目标消息追加或填充一条候选 Swipe，绝不篡改当前正在展示的 `swipe_id`（除非当前槽位本身是空占位 `...`）
 */
function appendRecordToMessageObject(targetMsg, record, { baseVarSnapshot = null, allowReplacePlaceholder = false, syncActiveIfPlaceholder = true } = {}) {
  ensureMessageSwipesArray(targetMsg, baseVarSnapshot);

  const placeholderIdx = allowReplacePlaceholder
    ? targetMsg.swipes.findIndex((s) => s === '...' || s === '')
    : -1;

  if (placeholderIdx !== -1) {
    targetMsg.swipes[placeholderIdx] = record.mes;
    targetMsg.swipe_info[placeholderIdx] = {
      send_date: record.send_date,
      gen_started: record.gen_started,
      gen_finished: record.gen_finished,
      extra: cloneSafe(record.extra),
    };
    if (Array.isArray(targetMsg.variables) && !targetMsg.variables[placeholderIdx]) {
      targetMsg.variables[placeholderIdx] = cloneSafe(baseVarSnapshot ?? targetMsg.variables[0] ?? {}) || {};
    }
    if (syncActiveIfPlaceholder && (targetMsg.swipe_id === placeholderIdx || targetMsg.mes === '...' || targetMsg.mes === '')) {
      targetMsg.swipe_id = placeholderIdx;
      targetMsg.mes = record.mes;
      targetMsg.send_date = record.send_date;
      targetMsg.gen_started = record.gen_started;
      targetMsg.gen_finished = record.gen_finished;
      targetMsg.extra = cloneSafe(record.extra);
      return { slotIdx: placeholderIdx, updatedActive: true };
    }
    return { slotIdx: placeholderIdx, updatedActive: false };
  }

  targetMsg.swipes.push(record.mes);
  targetMsg.swipe_info.push({
    send_date: record.send_date,
    gen_started: record.gen_started,
    gen_finished: record.gen_finished,
    extra: cloneSafe(record.extra),
  });
  if (Array.isArray(targetMsg.variables)) {
    targetMsg.variables.push(cloneSafe(baseVarSnapshot ?? targetMsg.variables[targetMsg.swipe_id] ?? targetMsg.variables[0] ?? {}) || {});
  }
  return { slotIdx: targetMsg.swipes.length - 1, updatedActive: false };
}

/**
 * 标记聊天为 `tainted = true`：
 * 极其关键！否则如果用户在第 0 楼（开场白）并发重 Roll 出多条回复，酒馆原生的 `getOverswipeBehavior(0)`
 * 看到 `!chat_metadata.tainted` 会返回 `PRISTINE_GREETING`，向右滑动到末尾时不会重 Roll，或者在 `syncMesToSwipe` 时跳过保存导致覆盖！
 */
function markForegroundChatTainted(ctx) {
  if (ctx?.chatMetadata && !ctx.chatMetadata.tainted) {
    ctx.chatMetadata.tainted = true;
  }
}

/**
 * 冲刷前台任务暂存的并发副分支结果：
 * 为什么主分支还在前台流式吐字时，副分支跑完了不能立刻 `targetMsg.swipes.push`？
 * 因为原版酒馆 `StreamingProcessor` 在流式结束瞬间会执行 `syncMesToSwipe(messageId)`，直接把主分支文本写进 `message.swipes[message.swipe_id]`！
 * 如果副分支提前 push 进了 `swipes` 且解锁了翻页按钮，用户一旦在主分支结束前向右滑切到了副分支（`swipe_id` 变成了副分支下标），
 * 主分支流式以及后续 `MESSAGE_RECEIVED` 脚本就会把主分支的文本强行覆盖到副分支槽位上，把刚生成的副分支彻底抹掉！
 *
 * 因此：只要主分支还在前台运行（`!job.detached && !job.primarySettledInTavern`），先跑完的副分支统一进入 `job.pendingRecords` 队列安全暂存；
 * 一旦主分支 `GENERATION_ENDED` 落定（或用户切卡剥离到了后台），立刻按分支序号一次性写入，彻底根除滑动覆盖 Bug！
 */
function isNativeGenerationBusy() {
  const processor = getCtx()?.streamingProcessor;
  // Some clients retain the completed processor object. Its existence alone is not a lock.
  return stScript.isGenerating() || Boolean(processor && !processor.isFinished && !processor.isStopped);
}

async function flushPendingForegroundRecords(job) {
  if (!job.pendingRecords || job.pendingRecords.length === 0) return;
  if (job.flushingPending) return;
  if (isJobInForegroundChat(job) && (isNativeGenerationBusy())) return;
  job.flushingPending = true;

  try {
    const ctx = getCtx();
    // 按 branchIndex 升序排列，保证 #2、#3 顺序稳定
    job.pendingRecords.sort((a, b) => a.branchIndex - b.branchIndex);

    // 如果等待期间用户已经切到了别的卡，把暂存队列直接刷进后台快照并落盘
    if (!ctx?.chat || !isJobInForegroundChat(job)) {
      const items = job.pendingRecords.splice(0, job.pendingRecords.length);
      for (const { record } of items) {
        const chatArr = job.chatSnapshot;
        let snapMsg = chatArr[job.targetMesId];
        if (!snapMsg || snapMsg.is_user) {
          snapMsg = {
            name: job.charName,
            is_user: false,
            is_system: false,
            send_date: record.send_date,
            gen_started: record.gen_started,
            gen_finished: record.gen_finished,
            mes: record.mes,
            swipe_id: 0,
            swipes: [record.mes],
            swipe_info: [{
              send_date: record.send_date,
              gen_started: record.gen_started,
              gen_finished: record.gen_finished,
              extra: cloneSafe(record.extra),
            }],
            extra: cloneSafe(record.extra),
          };
          chatArr.push(snapMsg);
          job.targetMesId = chatArr.length - 1;
        } else {
          appendRecordToMessageObject(snapMsg, record, {
            baseVarSnapshot: job.baseVarSnapshot,
            allowReplacePlaceholder: true,
            syncActiveIfPlaceholder: true,
          });
        }
      }
      await saveDetachedJobSnapshot(job);
      return;
    }

    // 仍在当前前台聊天：确认主分支已经完全停止（`!stScript.isGenerating()`）
    const items = job.pendingRecords.splice(0, job.pendingRecords.length);
    markForegroundChatTainted(ctx);

    for (const { record } of items) {
      let targetMsg = ctx.chat[job.targetMesId];
      if (!targetMsg || targetMsg.is_user) {
        // 主分支报错未创建楼层，由副分支兜底创建 AI 楼层
        const newMsg = {
          name: job.charName,
          is_user: false,
          is_system: false,
          send_date: record.send_date,
          gen_started: record.gen_started,
          gen_finished: record.gen_finished,
          mes: record.mes,
          swipe_id: 0,
          swipes: [record.mes],
          swipe_info: [{
            send_date: record.send_date,
            gen_started: record.gen_started,
            gen_finished: record.gen_finished,
            extra: cloneSafe(record.extra),
          }],
          extra: cloneSafe(record.extra),
        };
        if (job.baseVarSnapshot) {
          newMsg.variables = [cloneSafe(job.baseVarSnapshot)];
        }
        ctx.chat.push(newMsg);
        job.targetMesId = ctx.chat.length - 1;
        ctx.addOneMessage?.(newMsg);
      } else {
        // 若主分支失败留下了 '...' 空槽则原地替换，否则安全 push 到尾部新槽位
        const { updatedActive } = appendRecordToMessageObject(targetMsg, record, {
          baseVarSnapshot: job.baseVarSnapshot,
          allowReplacePlaceholder: !stScript.isGenerating(),
          syncActiveIfPlaceholder: !stScript.isGenerating(),
        });
        if (updatedActive) {
          ctx.updateMessageBlock?.(job.targetMesId, targetMsg, { rerenderMessage: true });
          try { ctx.eventSource?.emit?.('TH_REQUEST_RENDER_MESSAGE', job.targetMesId); } catch { /* ignore */ }
        }
      }
    }

    // 同步更新页码与左右箭头（`.swipes_visible` / `.last_swipe`）
    if (!stScript.isGenerating()) {
      ctx.swipe?.show?.();
      ctx.swipe?.refresh?.(true, false);
      await ctx.saveChat?.();
    } else {
      updateCounterDomOnly(job.targetMesId, ctx.chat[job.targetMesId]);
    }
  } finally {
    job.flushingPending = false;
  }
}

function updateCounterDomOnly(mesId, msg) {
  if (!msg?.swipes) return;
  const mesEl = document.querySelector(`#chat > .mes[mesid="${mesId}"]`);
  const counter = mesEl?.querySelector('.swipes-counter');
  if (counter) {
    counter.hidden = false;
    counter.removeAttribute('hidden');
    counter.textContent = `${(msg.swipe_id ?? 0) + 1}\u200b/\u200b${msg.swipes.length}`;
  }
}

/**
 * 将已完成的分支写入聊天（前台暂存/落座 或 后台独立写入存档）
 */
async function commitBranchResult(job, branch) {
  if (branch.committed) return;
  if (branch.isPrimary && !job.detached) {
    branch.committed = true;
    return;
  }

  const { text, reasoning } = finalizeGeneratedPayload(branch.text, branch.reasoning, job.charName);
  if (!text && !reasoning) {
    branch.committed = true;
    return;
  }

  branch.committed = true;
  const record = await buildSwipeRecord(job, branch, text, reasoning);
  const ctx = getCtx();

  // 情况 A：目标聊天当前就在前台！
  if (ctx?.chat && isJobInForegroundChat(job)) {
    job.pendingRecords.push({ branchIndex: branch.index, record });
    if (!isNativeGenerationBusy()) {
      job.primarySettledInTavern = true;
      await flushPendingForegroundRecords(job);
    }
    renderDock();
    return;
  }

  // 情况 B：目标聊天在后台！写入快照并独立调用 /api/chats/save 原子落盘
  const chatArr = job.chatSnapshot;
  let snapMsg = chatArr[job.targetMesId];

  if (!snapMsg || snapMsg.is_user) {
    snapMsg = {
      name: job.charName,
      is_user: false,
      is_system: false,
      send_date: record.send_date,
      gen_started: record.gen_started,
      gen_finished: record.gen_finished,
      mes: record.mes,
      swipe_id: 0,
      swipes: [record.mes],
      swipe_info: [{
        send_date: record.send_date,
        gen_started: record.gen_started,
        gen_finished: record.gen_finished,
        extra: cloneSafe(record.extra),
      }],
      extra: cloneSafe(record.extra),
    };
    if (job.baseVarSnapshot) {
      snapMsg.variables = [cloneSafe(job.baseVarSnapshot)];
    }
    chatArr.push(snapMsg);
    job.targetMesId = chatArr.length - 1;
  } else {
    appendRecordToMessageObject(snapMsg, record, {
      baseVarSnapshot: job.baseVarSnapshot,
      allowReplacePlaceholder: true,
      syncActiveIfPlaceholder: true,
    });
  }

  await saveDetachedJobSnapshot(job);
}

async function saveDetachedJobSnapshot(job) {
  while (job.saving) {
    await new Promise((r) => setTimeout(r, 80));
  }
  job.saving = true;
  try {
    const ctx = getCtx();
    const headers = ctx?.getRequestHeaders?.() ?? stScript.getRequestHeaders();
    const chatHeader = {
      chat_metadata: { ...job.metadataSnapshot, tainted: true },
      user_name: 'unused',
      character_name: 'unused',
    };

    if (job.isGroup && job.groupId) {
      const grp = ctx?.groups?.find((g) => String(g.id) === String(job.groupId));
      const chatId = grp?.chat_id || job.fileName;
      if (!chatId) return;
      const req = await compressRequest({
        method: 'POST',
        headers,
        body: JSON.stringify({
          id: chatId,
          chat: [chatHeader, ...job.chatSnapshot],
          force: true,
        }),
      });
      const res = await runtime.baseFetch.call(window, '/api/chats/group/save', req);
      if (!res.ok) throw new Error(`Group save HTTP ${res.status}`);
    } else {
      if (!job.avatar || !job.fileName) return;
      const req = await compressRequest({
        method: 'POST',
        cache: 'no-cache',
        headers,
        body: JSON.stringify({
          ch_name: job.charName,
          file_name: job.fileName,
          chat: [chatHeader, ...job.chatSnapshot],
          avatar_url: job.avatar,
          force: true,
        }),
      });
      const res = await runtime.baseFetch.call(window, '/api/chats/save', req);
      if (!res.ok) throw new Error(`Chat save HTTP ${res.status}`);
      const charObj = ctx?.characters?.find((c) => c.avatar === job.avatar);
      if (charObj) charObj.date_last_chat = Date.now();
    }
  } catch (err) {
    console.error(`[${EXT_ID}] 后台保存失败 (${job.charName}):`, err);
  } finally {
    job.saving = false;
  }
}

/**
 * 运行一条并发副请求：
 * 调用 `callInnerFetch` 并携带 `PT_BYPASS_OUTER` 标记，使得下层防截断脚本在 `await readRequestBody` 后回调 `outerWrapper` 时
 * 能凭借 `init[PT_BYPASS_OUTER]` 精确直达 `baseFetch`，多路并发互不干扰！
 */
async function runSecondaryBranch(job, branch, delayMs = 0) {
  if (delayMs > 0) {
    await new Promise((r) => setTimeout(r, delayMs));
    if (branch.abortController.signal.aborted || branch.status !== 'running') {
      onJobBranchSettled(job);
      return;
    }
  }

  branch.actualFetchStartedAt = Date.now();

  const ctx = getCtx();
  const headers = ctx?.getRequestHeaders?.() ?? stScript.getRequestHeaders();
  const bodyClone = cloneSafe(job.requestBodyObj);

  if (bodyClone && typeof bodyClone === 'object') {
    if ('n' in bodyClone) delete bodyClone.n;
    if (typeof bodyClone.seed === 'number' && bodyClone.seed >= 0) {
      bodyClone.seed = bodyClone.seed + branch.index;
    }
  }

  try {
    const subInit = {
      method: 'POST',
      headers,
      cache: 'no-cache',
      body: JSON.stringify(bodyClone),
      signal: branch.abortController.signal,
      [PT_BYPASS_OUTER]: true,
    };

    const response = await callInnerFetch(window, job.endpointUrl, subInit);

    if (!response.ok) {
      const errTxt = await response.text().catch(() => '');
      throw new Error(`HTTP ${response.status} ${errTxt.slice(0, 100)}`);
    }


    if (job.isStream && response.body) {
      await consumeSseReadable(response.body, (rawData) => {
        applyStreamEventToBranch(job, branch, rawData);
        renderDockThrottled();
      });
    } else {
      const json = await response.json();
      applyNonStreamJsonToBranch(job, branch, json);
    }

    branch.finishedAt = Date.now();
    branch.status = 'done';
    await commitBranchResult(job, branch);
  } catch (err) {
    if (branch.abortController.signal.aborted || err?.name === 'AbortError') {
      branch.status = 'aborted';
    } else {
      console.warn(`[${EXT_ID}] 并发分支 #${branch.index + 1} 失败:`, err);
      branch.status = 'error';
      branch.errorMsg = err?.message || String(err);
    }
  } finally {
    onJobBranchSettled(job);
  }
}

function onJobBranchSettled(job) {
  const stillRunning = job.branches.some((b) => b.status === 'running');
  renderDock();
  if (stillRunning || job.finishedAll) return;

  job.finishedAll = true;
  if (runtime.fgJob === job) {
    runtime.fgJob = null;
  }

  // 若还有因时序留在暂存区的记录，兜底冲刷
  if (job.pendingRecords?.length > 0 && (job.detached || job.primarySettledInTavern || !stScript.isGenerating())) {
    void flushPendingForegroundRecords(job);
  }

  const doneCount = job.branches.filter((b) => b.status === 'done').length;
  const errCount = job.branches.filter((b) => b.status === 'error').length;

  if (job.detached) {
    if (doneCount > 0 && getSettings().notifyOnBgFinish && globalThis.toastr) {
      globalThis.toastr.success(
        `「${job.charName}」后台已生成 ${doneCount} 条回复并保存，点击右上角卡片可切回`,
        '后台生成完成',
        { timeOut: 4000 },
      );
    } else if (doneCount === 0 && errCount > 0 && globalThis.toastr) {
      globalThis.toastr.error(
        `「${job.charName}」后台生成失败：${job.branches.find((b) => b.errorMsg)?.errorMsg || '请求超时/中断'}`,
        '后台生成错误',
      );
    }
    renderDock();
    setTimeout(() => {
      const cur = runtime.jobs.get(job.id);
      if (cur && cur.finishedAll) {
        runtime.jobs.delete(job.id);
        renderDock();
      }
    }, 12000);
  } else {
    if (job.branches.length > 1 && doneCount > 1 && globalThis.toastr) {
      globalThis.toastr.info(`已收到 ${doneCount} 条回复${job.pendingRecords?.length ? "，正在等待安全写入" : "，可左右翻阅"}`, '并发生成完毕', { timeOut: 2200 });
    }
    if (errCount > 0 && globalThis.toastr) {
      globalThis.toastr.warning(`本轮 ${doneCount}/${job.branches.length} 路返回，${errCount} 路失败：${job.branches.find(b => b.errorMsg)?.errorMsg || '连接中断'}`, '并发未全部成功');
    }

    const ctx = getCtx();
    if (ctx && isJobInForegroundChat(job) && !stScript.isGenerating()) {
      ctx.swipe?.show?.();
      ctx.swipe?.refresh?.(true, false);
      void ctx.saveChat?.();
    }
    setTimeout(() => {
      if (!job.pendingRecords?.length && !job.flushingPending) runtime.jobs.delete(job.id);
      renderDock();
    }, 2200);
  }
}

/**
 * 读取/附加链式穿透游标：
 * innerChain = [baseFetch, layer1, layer2, ..., layerN]
 * - 每次挂载新拦截器时，顺序压入 innerChain，绝不丢弃旧拦截器；
 * - 外部调用 window.fetch 或本插件发起并发分支时，统一从链顶 layerN 开始向下逐层穿透；
 * - 当 layerK 内部调用它保存的 `origFetch`（即 outerWrapper）时：
 *   1) 若带有 PT_CHAIN_CURSOR（覆盖 `{ ...init }`、原样传递 init、异步 await 后回调等场景），精准进入下一层 layer(K-1)；
 *   2) 若未带游标但处于同步调用栈（`activeLayerCursor`），同样精准进入下一层 layer(K-1)；
 *   3) 直到 layer0（`baseFetch`）真正发出网络请求，所有扩展与预设脚本钩子 100% 完整执行，互不跳过。
 */
function readChainCursor(input, init) {
  if (init && typeof init === 'object' && typeof init[PT_CHAIN_CURSOR] === 'number') {
    return init[PT_CHAIN_CURSOR];
  }
  if (input && typeof input === 'object' && typeof input[PT_CHAIN_CURSOR] === 'number') {
    return input[PT_CHAIN_CURSOR];
  }
  return null;
}

function attachChainCursor(input, init, cursor) {
  let nextInit = init;
  if (nextInit && typeof nextInit === 'object') {
    nextInit[PT_BYPASS_OUTER] = true;
    nextInit[PT_CHAIN_CURSOR] = cursor;
  } else if (input instanceof Request) {
    input[PT_BYPASS_OUTER] = true;
    input[PT_CHAIN_CURSOR] = cursor;
    nextInit = { [PT_BYPASS_OUTER]: true, [PT_CHAIN_CURSOR]: cursor };
  } else {
    nextInit = { [PT_BYPASS_OUTER]: true, [PT_CHAIN_CURSOR]: cursor };
  }
  return nextInit;
}

function stripChainMarkers(init) {
  if (!init || typeof init !== 'object') return init;
  if (PT_CHAIN_CURSOR in init || PT_BYPASS_OUTER in init) {
    const clean = { ...init };
    delete clean[PT_CHAIN_CURSOR];
    delete clean[PT_BYPASS_OUTER];
    return clean;
  }
  return init;
}

function dispatchFetchLayer(thisArg, input, init, layerIndex) {
  const chain = runtime.innerChain;
  const idx = Math.max(0, Math.min(layerIndex, chain.length - 1));
  const target = chain[idx] || runtime.baseFetch;

  if (idx <= 0) {
    return target.call(thisArg ?? window, input, stripChainMarkers(init));
  }

  const nextCursor = idx - 1;
  const urlKey = typeof input === 'string'
    ? input
    : (input instanceof URL ? input.href : (input && typeof input.url === 'string' ? input.url : ''));

  const markedInit = attachChainCursor(input, init, nextCursor);
  const prevCursor = runtime.activeLayerCursor;
  runtime.activeLayerCursor = nextCursor;
  runtime.innerInFlightUrls.set(urlKey, (runtime.innerInFlightUrls.get(urlKey) || 0) + 1);

  let result;
  try {
    result = target.call(thisArg ?? window, input, markedInit);
  } catch (err) {
    runtime.activeLayerCursor = prevCursor;
    const c = (runtime.innerInFlightUrls.get(urlKey) || 1) - 1;
    if (c <= 0) runtime.innerInFlightUrls.delete(urlKey);
    else runtime.innerInFlightUrls.set(urlKey, c);
    throw err;
  }
  runtime.activeLayerCursor = prevCursor;

  const dec = () => {
    const c = (runtime.innerInFlightUrls.get(urlKey) || 1) - 1;
    if (c <= 0) runtime.innerInFlightUrls.delete(urlKey);
    else runtime.innerInFlightUrls.set(urlKey, c);
  };

  if (result && typeof result.finally === 'function') {
    return result.finally(dec);
  }
  dec();
  return result;
}

/**
 * 调用下层完整 fetch 包装链（从链顶开始逐层向下穿透，确保所有扩展与预设脚本钩子全部执行）
 */
function callInnerFetch(thisArg, input, init) {
  const topIdx = Math.max(0, runtime.innerChain.length - 1);
  return dispatchFetchLayer(thisArg, input, init, topIdx);
}

function installPersistentOuterFetchHook() {
  if (runtime.fetchHooked) return;
  runtime.fetchHooked = true;

  const nativeFetch = window.fetch.bind(window);
  runtime.baseFetch = nativeFetch;
  runtime.innerFetch = nativeFetch;
  runtime.innerChain = [nativeFetch];

  const outerWrapper = async function ptOuterFetch(input, init) {
    // 1. 链式逐层穿透：当任一内层钩子（如 Cocktail / LittleWhiteBox / 预设防截断脚本）
    // 处理完请求并回调它保存的 `origFetch`（即本 outerWrapper）时，
    // 按 PT_CHAIN_CURSOR 精确交给下一层钩子继续执行，绝不跳过中间任何预设脚本或扩展！
    const explicitCursor = readChainCursor(input, init);
    if (explicitCursor !== null) {
      return dispatchFetchLayer(this ?? window, input, init, explicitCursor);
    }
    if (typeof runtime.activeLayerCursor === 'number') {
      return dispatchFetchLayer(this ?? window, input, init, runtime.activeLayerCursor);
    }
    if (
      Boolean(init && init[PT_BYPASS_OUTER]) ||
      Boolean(input && typeof input === 'object' && input[PT_BYPASS_OUTER])
    ) {
      return runtime.baseFetch.call(this ?? window, input, stripChainMarkers(init));
    }

    const settings = getSettings();
    const urlStr = typeof input === 'string'
      ? input
      : (input instanceof URL ? input.href : (input && typeof input.url === 'string' ? input.url : ''));

    // 兜底：若下层脚本既丢弃了 init 引用又新造了无标记 Request（极罕见），用按 URL 计数的 inFlight 兜底防死循环
    if (!isTargetGenerateUrl(urlStr)) {
      if ((runtime.innerInFlightUrls.get(urlStr) || 0) > 0 && runtime.innerChain.length > 1) {
        return runtime.baseFetch.call(this ?? window, input, init);
      }
      return callInnerFetch(this ?? window, input, init);
    }

    if (!settings.enabled) {
      return callInnerFetch(this ?? window, input, init);
    }

    // 读取原始请求体（支持 string 或 Request）
    let rawBodyStr;
    if (typeof init?.body === 'string') {
      rawBodyStr = init.body;
    } else if (input instanceof Request) {
      try { rawBodyStr = await input.clone().text(); } catch { /* ignore */ }
    }
    if (!rawBodyStr) {
      return callInnerFetch(this ?? window, input, init);
    }

    let bodyObj;
    try {
      bodyObj = JSON.parse(rawBodyStr);
    } catch {
      return callInnerFetch(this ?? window, input, init);
    }

    const reqType = bodyObj?.type || 'normal';
    if (['quiet', 'impersonate'].includes(reqType) || bodyObj?.json_schema) {
      return callInnerFetch(this ?? window, input, init);
    }

    const ctx = getCtx();
    if (!ctx?.chat) {
      return callInnerFetch(this ?? window, input, init);
    }

    const isGroup = Boolean(ctx.groupId);
    const chid = ctx.characterId;
    const charObj = !isGroup && chid !== undefined ? ctx.characters?.[chid] : null;
    const grpObj = isGroup ? ctx.groups?.find((g) => String(g.id) === String(ctx.groupId)) : null;

    const charName = charObj?.name || ctx.name2 || 'Assistant';
    const avatar = charObj?.avatar || '';
    const fileName = isGroup ? (grpObj?.chat_id || '') : (charObj?.chat || '');

    const isInPlaceMes = reqType === 'swipe' || reqType === 'continue';
    const targetMesId = isInPlaceMes ? Math.max(0, ctx.chat.length - 1) : ctx.chat.length;
    const existingMes = ctx.chat[targetMesId];
    const baseSwipeId = isInPlaceMes ? (existingMes?.swipe_id ?? 0) : 0;

    // 备份上一楼/本楼变量快照，确保并发新 Swipe 的 variables 槽位完整对齐
    let baseVarSnapshot = null;
    if (existingMes && Array.isArray(existingMes.variables) && existingMes.variables.length > 0) {
      baseVarSnapshot = cloneSafe(existingMes.variables[Math.min(baseSwipeId, existingMes.variables.length - 1)] ?? existingMes.variables[0]);
    } else if (ctx.chat.length > 0) {
      const prevMes = ctx.chat[ctx.chat.length - 1];
      if (Array.isArray(prevMes?.variables) && prevMes.variables.length > 0) {
        const pIdx = Math.min(prevMes.swipe_id ?? 0, prevMes.variables.length - 1);
        baseVarSnapshot = cloneSafe(prevMes.variables[pIdx] ?? prevMes.variables[0]);
      }
    }

    const parallelN = (reqType === 'continue' || isGroup)
      ? 1
      : Math.max(1, Math.min(6, Number(settings.parallelCount) || 1));

    // 若开启了多并发，剥除原生请求体里的 `n > 1`，统一走独立连接并发（防止单请求内再叠乘 N 倍候选把网关卡爆！）
    if (parallelN > 1 && typeof bodyObj.n === 'number' && bodyObj.n > 1) {
      bodyObj.n = 1;
      rawBodyStr = JSON.stringify(bodyObj);
    }

    const primaryAbort = new AbortController();
    const isStream = Boolean(bodyObj?.stream);
    const nowTs = Date.now();

    const primaryBranch = {
      index: 0,
      isPrimary: true,
      abortController: primaryAbort,
      status: 'running',
      text: '',
      reasoning: '',
      signature: null,
      startedAt: nowTs,
      actualFetchStartedAt: nowTs,
      lastProgressAt: nowTs,
      firstTokenAt: null,
      finishedAt: null,
      committed: false,
      errorMsg: '',
    };

    const job = {
      id: makeJobId(),
      genType: reqType,
      detached: false,
      primarySettledInTavern: false,
      flushingPending: false,
      pendingRecords: [],
      isGroup,
      chid: chid !== undefined ? String(chid) : undefined,
      charName,
      avatar,
      fileName,
      groupId: isGroup ? String(ctx.groupId) : null,
      metadataSnapshot: cloneSafe(ctx.chatMetadata || {}),
      chatSnapshot: cloneSafe(ctx.chat || []),
      baseVarSnapshot,
      targetMesId,
      baseSwipeId,
      mainApi: ctx.mainApi || 'openai',
      chatCompletionSource: bodyObj?.chat_completion_source || oai_settings?.chat_completion_source || 'openai',
      model: bodyObj?.model || '',
      endpointUrl: urlStr,
      requestBodyObj: cloneSafe(bodyObj), // 尚未被下层脚本改写的原始 payload
      isStream,
      branches: [primaryBranch],
      saving: false,
      finishedAll: false,
    };

    const callerSignal = init?.signal || (input instanceof Request ? input.signal : null);
    if (callerSignal) {
      callerSignal.addEventListener('abort', () => {
        if (!job.detached) {
          cancelEntireJob(job);
        }
      }, { once: true });
    }

    runtime.fgJob = job;
    runtime.jobs.set(job.id, job);

    // 启动 (parallelN - 1) 条并发副分支（错峰 staggerMs 毫秒，各自经过 innerFetch 独立包装与解包）
    const stagger = Math.max(0, Number(settings.staggerMs) || 0);
    if (parallelN > 1) {
      for (let i = 1; i < parallelN; i++) {
        const subBranch = {
          index: i,
          isPrimary: false,
          abortController: new AbortController(),
          status: 'running',
          text: '',
          reasoning: '',
          signature: null,
          startedAt: Date.now(),
          actualFetchStartedAt: null,
          lastProgressAt: Date.now(),
          firstTokenAt: null,
          finishedAt: null,
          committed: false,
          errorMsg: '',
        };
        job.branches.push(subBranch);
        void runSecondaryBranch(job, subBranch, stagger * i);
      }
    }

    renderDock();


    // 主请求交给 innerFetch（带 PT_BYPASS_OUTER 标记），拿到标准响应流
    let realResponse;
    try {
      realResponse = await callInnerFetch(this ?? window, input, {
        ...(init || {}),
        body: rawBodyStr,
        signal: primaryAbort.signal,
        [PT_BYPASS_OUTER]: true,
      });
    } catch (err) {
      {
        primaryBranch.status = primaryAbort.signal.aborted ? 'aborted' : 'error';
        primaryBranch.errorMsg = err?.message || String(err);
      }
      job.primarySettledInTavern = true;
      void flushPendingForegroundRecords(job);
      onJobBranchSettled(job);
      throw err;
    }

    if (!realResponse.ok) {
      primaryBranch.status = 'error';
      primaryBranch.errorMsg = `HTTP ${realResponse.status}`;
      job.primarySettledInTavern = true;
      setTimeout(() => void flushPendingForegroundRecords(job), 80);
      onJobBranchSettled(job);
      return realResponse;
    }


    if (isStream && realResponse.body) {
      const [forTavernRaw, forPlugin] = realResponse.body.tee();

      void (async () => {
        try {
          await consumeSseReadable(forPlugin, (rawData) => {
            applyStreamEventToBranch(job, primaryBranch, rawData);
            renderDockThrottled();
          });
          primaryBranch.finishedAt = Date.now();
          primaryBranch.status = 'done';
          await commitBranchResult(job, primaryBranch);
        } catch (err) {
          if (primaryAbort.signal.aborted || err?.name === 'AbortError') {
            primaryBranch.status = 'aborted';
          } else {
            primaryBranch.status = 'error';
            primaryBranch.errorMsg = err?.message || String(err);
          }
        } finally {
          setTimeout(() => {
            if (!stScript.isGenerating()) {
              job.primarySettledInTavern = true;
              void flushPendingForegroundRecords(job);
            }
          }, 220);
          onJobBranchSettled(job);
        }
      })();

      const controlledStreamForTavern = new ReadableStream({
        async start(controller) {
          const reader = forTavernRaw.getReader();
          try {
            while (true) {
              if (job.detached) {
                void reader.cancel().catch(() => {});
                try { controller.close(); } catch { /* ignore */ }
                return;
              }
              const { done, value } = await reader.read();
              if (done || job.detached) {
                if (job.detached) {
                  void reader.cancel().catch(() => {});
                }
                try { controller.close(); } catch { /* ignore */ }
                return;
              }
              controller.enqueue(value);
            }
          } catch (e) {
            if (job.detached) {
              try { controller.close(); } catch { /* ignore */ }
            } else {
              try { controller.error(e); } catch { /* ignore */ }
            }
          } finally {
            try { reader.releaseLock(); } catch { /* ignore */ }
          }
        },
      });

      return new Response(controlledStreamForTavern, {
        status: realResponse.status,
        statusText: realResponse.statusText,
        headers: realResponse.headers,
      });
    }

    const clonedForPlugin = realResponse.clone();
    void (async () => {
      try {
        const json = await clonedForPlugin.json();
        applyNonStreamJsonToBranch(job, primaryBranch, json);
        primaryBranch.finishedAt = Date.now();
        primaryBranch.status = 'done';
        await commitBranchResult(job, primaryBranch);
      } catch (err) {
        primaryBranch.status = primaryAbort.signal.aborted ? 'aborted' : 'error';
        primaryBranch.errorMsg = err?.message || String(err);
      } finally {
        setTimeout(() => {
          if (!stScript.isGenerating()) {
            job.primarySettledInTavern = true;
            void flushPendingForegroundRecords(job);
          }
        }, 220);
        onJobBranchSettled(job);
      }
    })();

    if (job.detached) {
      throw new DOMException('Detached to background', 'AbortError');
    }

    return realResponse;
  };


  outerWrapper[PT_WRAPPER_FLAG] = true;

  // 用属性拦截器守护 window.fetch：当其他扩展或预设脚本稍后挂载 `window.fetch = hookedFetch` 时，
  // 全部按顺序压入 `runtime.innerChain` 并在调用期逐层向下穿透；
  // 若有脚本卸载并还原旧引用，仅精准移除对应层而不破坏其他层。
  try {
    Object.defineProperty(window, 'fetch', {
      configurable: true,
      enumerable: true,
      get() {
        return outerWrapper;
      },
      set(newFn) {
        if (typeof newFn !== 'function') return;
        if (newFn[PT_WRAPPER_FLAG]) {
          // 某脚本卸载并执行 `window.fetch = savedOrigFetch` 还原时，仅弹出最顶层拦截器
          if (runtime.innerChain.length > 1) {
            runtime.innerChain.pop();
            runtime.innerFetch = runtime.innerChain[runtime.innerChain.length - 1];
          } else {
            runtime.innerFetch = runtime.baseFetch;
          }
          return;
        }
        const existingIdx = runtime.innerChain.indexOf(newFn);
        if (existingIdx > 0) {
          runtime.innerChain.splice(existingIdx, 1);
          runtime.innerChain.push(newFn);
          runtime.innerFetch = newFn;
          return;
        }
        if (existingIdx === 0) {
          if (runtime.innerChain.length > 1) {
            runtime.innerChain.pop();
            runtime.innerFetch = runtime.innerChain[runtime.innerChain.length - 1];
          }
          return;
        }
        runtime.innerChain.push(newFn);
        runtime.innerFetch = newFn;
        console.info(`[${EXT_ID}] 已将下层 fetch 拦截器加入链式栈 (当前层级: ${runtime.innerChain.length - 1})`);
      },
    });
  } catch (err) {
    console.warn(`[${EXT_ID}] defineProperty(window.fetch) 失败，回退直接赋值:`, err);
    window.fetch = outerWrapper;
  }
}
function cancelEntireJob(job) {
  for (const b of job.branches) {
    if (b.status === 'running') {
      b.status = 'aborted';
      try { b.abortController.abort('Cancelled by user'); } catch { /* ignore */ }
    }
  }
  job.primarySettledInTavern = true;
  if (job.pendingRecords?.length > 0) {
    void flushPendingForegroundRecords(job);
  }
  job.finishedAll = true;
  if (runtime.fgJob === job) runtime.fgJob = null;
  renderDock();
}

async function detachCurrentForegroundGeneration() {
  const ctx = getCtx();
  if (!stScript.isGenerating()) return true;
  if (!getSettings().enabled || !getSettings().allowSwitchWhileGen) return false;

  if (!runtime.fgJob) {
    const waitStart = Date.now();
    while (!runtime.fgJob && stScript.isGenerating() && Date.now() - waitStart < 1500) {
      await new Promise((r) => setTimeout(r, 60));
    }
  }

  const activeJob = runtime.fgJob;
  if (!activeJob) {
    if (globalThis.toastr) {
      globalThis.toastr.info('正在组装提示词，请等 1 秒发出请求后再切换角色');
    }
    return false;
  }

  activeJob.detached = true;
  activeJob.primarySettledInTavern = true;
  runtime.fgJob = null;

  if (ctx?.chat && isJobInForegroundChat(activeJob)) {
    activeJob.chatSnapshot = cloneSafe(ctx.chat);
    activeJob.metadataSnapshot = cloneSafe(ctx.chatMetadata || activeJob.metadataSnapshot);
    if (ctx.chat.length > 0 && !ctx.chat[ctx.chat.length - 1].is_user) {
      activeJob.targetMesId = ctx.chat.length - 1;
    }
    // 把暂存队列里已经跑完的副分支一并刷入快照
    if (activeJob.pendingRecords?.length > 0) {
      const items = activeJob.pendingRecords.splice(0, activeJob.pendingRecords.length);
      for (const { record } of items) {
        const snapMsg = activeJob.chatSnapshot[activeJob.targetMesId];
        if (snapMsg && !snapMsg.is_user) {
          appendRecordToMessageObject(snapMsg, record, {
            baseVarSnapshot: activeJob.baseVarSnapshot,
            allowReplacePlaceholder: false,
            syncActiveIfPlaceholder: false,
          });
        }
      }
    }
    await saveDetachedJobSnapshot(activeJob);
  }

  try {
    if (ctx?.streamingProcessor && typeof ctx.streamingProcessor.onStopStreaming === 'function') {
      ctx.streamingProcessor.onStopStreaming();
    }
  } catch { /* ignore */ }

  stScript.setSendButtonState(false);
  stScript.activateSendButtons();
  delete document.body.dataset.swiping;
  delete document.body.dataset.generating;

  await new Promise((r) => setTimeout(r, 50));
  stScript.setSendButtonState(false);
  stScript.activateSendButtons();

  renderDock();
  if (globalThis.toastr) {
    globalThis.toastr.info(`已将「${activeJob.charName}」转入后台继续生成`, '后台运行中', { timeOut: 2000 });
  }
  return true;
}

function installSwitchCardInterceptors() {
  document.addEventListener('click', (e) => {
    if (runtime.switching) return;
    if (!stScript.isGenerating()) return;
    if (!getSettings().enabled || !getSettings().allowSwitchWhileGen) return;

    const target = e.target instanceof Element ? e.target : null;
    if (!target) return;

    if (target.closest('.bulk_select_checkbox, .renameChat, .deleteChat, .ch_fav_icon')) return;

    const charSelectEl = target.closest('.character_select');
    const groupSelectEl = target.closest('.group_select');
    const recentChatEl = target.closest('.recentChat');
    const closeChatEl = target.closest('#option_close_chat');
    const selectChatEl = target.closest('#option_select_chat');

    if (!charSelectEl && !groupSelectEl && !recentChatEl && !closeChatEl && !selectChatEl) {
      return;
    }

    const ctx = getCtx();
    if (charSelectEl) {
      const targetChid = charSelectEl.getAttribute('data-chid');
      if (!ctx?.groupId && targetChid !== null && String(ctx?.characterId) === String(targetChid)) {
        return;
      }
    }
    if (groupSelectEl) {
      const targetGrid = groupSelectEl.getAttribute('data-grid') || groupSelectEl.getAttribute('data-chid');
      if (ctx?.groupId && targetGrid !== null && String(ctx.groupId) === String(targetGrid)) {
        return;
      }
    }

    e.preventDefault();
    e.stopImmediatePropagation();

    runtime.switching = true;
    void (async () => {
      try {
        const ok = await detachCurrentForegroundGeneration();
        if (!ok) return;

        if (charSelectEl) {
          const chid = Number(charSelectEl.getAttribute('data-chid'));
          if (!Number.isNaN(chid)) {
            await ctx?.selectCharacterById?.(chid);
          }
        } else if (groupSelectEl) {
          groupSelectEl.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
        } else if (recentChatEl) {
          recentChatEl.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
        } else if (closeChatEl) {
          await stScript.closeCurrentChat?.();
        } else if (selectChatEl) {
          selectChatEl.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
        }
      } finally {
        runtime.switching = false;
      }
    })();
  }, true);
}

async function jumpToJobChat(job) {
  const ctx = getCtx();
  if (!ctx) return;

  if (stScript.isGenerating() && !isJobInForegroundChat(job)) {
    const ok = await detachCurrentForegroundGeneration();
    if (!ok) return;
  }

  if (isJobInForegroundChat(job)) {
    if (job.detached) {
      await ctx.reloadCurrentChat?.();
    }
    return;
  }

  if (!job.isGroup) {
    const chid = ctx.characters?.findIndex((c) => c.avatar === job.avatar);
    if (chid !== undefined && chid >= 0) {
      await ctx.selectCharacterById?.(chid);
      if (job.fileName && ctx.characters[chid]?.chat !== job.fileName) {
        await ctx.openCharacterChat?.(job.fileName);
      }
    }
  } else if (job.groupId) {
    await ctx.openGroupChat?.(job.groupId, job.fileName);
  }
}

/* ==================== 极简 UI：收纳进左下角 ☰ 菜单 + 右上角临时进度浮窗 ==================== */

let dockRenderTimer = null;
function renderDockThrottled() {
  if (dockRenderTimer) return;
  dockRenderTimer = setTimeout(() => {
    dockRenderTimer = null;
    renderDock();
  }, 180);
}

function renderDock() {
  let dock = document.getElementById('pt-dock');
  const visibleJobs = [...runtime.jobs.values()].filter((j) => j.detached || j.branches.length > 1);

  if (visibleJobs.length === 0) {
    dock?.remove();
    return;
  }

  if (!dock) {
    dock = document.createElement('div');
    dock.id = 'pt-dock';
    document.body.appendChild(dock);
  }

  const cards = new Map([...dock.children].map(card => [card.dataset.jobId, card]));
  const visibleIds = new Set(visibleJobs.map(job => job.id));
  for (const [id, card] of cards) {
    if (!visibleIds.has(id)) card.remove();
  }
  for (const job of visibleJobs) {
    const total = job.branches.length;
    const done = job.branches.filter((b) => b.status === 'done').length;
    const running = job.branches.filter((b) => b.status === 'running').length;
    const errors = job.branches.filter((b) => b.status === 'error').length;
    const totalChars = job.branches.reduce((acc, b) => acc + (b.text?.length || 0), 0);
    const elapsedSec = Math.max(0, Math.round((Date.now() - (job.branches[0]?.startedAt || Date.now())) / 1000));

    let card = cards.get(job.id);
    const isNew = !card;
    if (isNew) {
      card = document.createElement('div');
      card.dataset.jobId = job.id;
    }
    const stateCls = running > 0 ? 'is-running' : (done > 0 ? 'is-done' : 'is-error');
    const cardClass = `pt-task-card ${stateCls}`;
    if (card.className !== cardClass) card.className = cardClass;

    const modeTag = job.detached ? '后台' : '并发';
    const titleText = `${job.charName} · ${modeTag} (${done}/${total})`;
    let subText = '';
    if (running > 0) {
      subText = totalChars > 0
        ? `接收中 (${totalChars} 字 · ${elapsedSec}s)...`
        : `等待首包 (${elapsedSec}s)...`;
    } else if (done > 0) {
      subText = job.pendingRecords?.length ? `已收到 ${done} 条 · ${job.pendingRecords.length} 条待写入` : (job.detached ? `已存 ${done} 条回复 · 点击切回` : `已完成 ${done} 条候选回复`);
    } else if (errors > 0) {
      subText = `失败: ${job.branches.find((b) => b.errorMsg)?.errorMsg || '请求错误'}`;
    } else {
      subText = '已中止';
    }

    if (isNew) {
          card.innerHTML = `
            <div class="pt-task-main" title="点击切换到该角色聊天">
              <span class="pt-spinner"></span>
              <div class="pt-task-info">
                <div class="pt-task-title"></div>
                <div class="pt-task-sub"></div>
              </div>
            </div>
            <div class="pt-task-actions">
              <span class="pt-btn pt-act-toggle"></span>
            </div>
          `;

          card.querySelector('.pt-task-main')?.addEventListener('click', () => {
            const current = runtime.jobs.get(job.id);
            if (current) void jumpToJobChat(current);
          });
          card.querySelector('.pt-act-toggle')?.addEventListener('click', (ev) => {
            ev.stopPropagation();
            const current = runtime.jobs.get(job.id);
            if (!current) return;
            if (current.branches.some(branch => branch.status === 'running')) {
              cancelEntireJob(current);
            } else {
              runtime.jobs.delete(current.id);
              renderDock();
            }
          });
          dock.appendChild(card);
        }

        const title = card.querySelector('.pt-task-title');
        const subtitle = card.querySelector('.pt-task-sub');
        if (title.textContent !== titleText) title.textContent = titleText;
        if (subtitle.textContent !== subText) subtitle.textContent = subText;

        const action = card.querySelector('.pt-act-toggle');
        const actionClass = running > 0 ? 'pt-btn is-danger pt-act-toggle pt-act-stop' : 'pt-btn pt-act-toggle pt-act-close';
        const actionText = running > 0 ? '停止' : '×';
        const actionTitle = running > 0 ? '中止该任务' : '关闭提示';
        if (action.className !== actionClass) action.className = actionClass;
        if (action.textContent !== actionText) action.textContent = actionText;
        if (action.title !== actionTitle) action.title = actionTitle;
      }
    }

/**
 * 在左下角 ☰ 弹出菜单 (`#options .options-content`) 中挂载一行快捷切换项
 */
function mountOptionsMenuItem() {
  document.getElementById('pt-multi-badge')?.remove();

  const optionsContent = document.querySelector('#options .options-content');
  if (!optionsContent) return;

  let item = document.getElementById('option_pt_parallel');
  if (!getSettings().enabled) {
    item?.remove();
    return;
  }

  if (!item) {
    item = document.createElement('a');
    item.id = 'option_pt_parallel';
    item.innerHTML = `
      <i class="fa-lg fa-solid fa-clone"></i>
      <span class="pt-opt-label"></span>
    `;
    item.addEventListener('click', (e) => {
      e.preventDefault();
      e.stopPropagation();
      const cur = Number(getSettings().parallelCount) || 1;
      const next = cur >= 4 ? 1 : cur + 1;
      saveSettings({ parallelCount: next });
    });

    const regenItem = document.getElementById('option_regenerate');
    if (regenItem) {
      regenItem.insertAdjacentElement('afterend', item);
    } else {
      optionsContent.appendChild(item);
    }
  }

  syncOptionsMenuItem();
}

function syncOptionsMenuItem() {
  document.getElementById('pt-multi-badge')?.remove();
  const s = getSettings();
  const item = document.getElementById('option_pt_parallel');
  if (!s.enabled) {
    item?.remove();
    return;
  }
  if (!item) {
    mountOptionsMenuItem();
    return;
  }
  const n = Math.max(1, Math.min(6, Number(s.parallelCount) || 1));
  const label = item.querySelector('.pt-opt-label');
  if (label) {
    label.textContent = n === 1 ? '并发生成: 关闭 (1x)' : `并发生成: ${n} 条 (${n}x)`;
  }
}

function mountSettingsPanel() {
  const container = document.getElementById('extensions_settings2') || document.getElementById('extensions_settings');
  if (!container || document.getElementById('pt-extension-settings')) return;

  const s = getSettings();
  const wrapper = document.createElement('div');
  wrapper.id = 'pt-extension-settings';
  wrapper.className = 'inline-drawer';
  wrapper.innerHTML = `
    <div class="inline-drawer-toggle inline-drawer-header">
      <b>Parallel Tavern (并发多生成 & 后台切卡)</b>
      <div class="inline-drawer-icon fa-solid fa-circle-chevron-down down"></div>
    </div>
    <div class="inline-drawer-content">
      <div class="pt-settings-wrap">
        <label class="checkbox_label">
          <input id="pt_enabled" type="checkbox" ${s.enabled ? 'checked' : ''} />
          <span>启用 Parallel Tavern</span>
        </label>
        <div class="pt-settings-row">
          <span>单次并发生成条数 (1 ~ 6)</span>
          <input id="pt_parallel_count" class="text_pole" type="number" min="1" max="6" step="1" value="${s.parallelCount}" />
        </div>
        <div class="pt-settings-row">
          <span>并发错峰发包间隔 (毫秒)</span>
          <input id="pt_stagger_ms" class="text_pole" type="number" min="0" max="3000" step="50" value="${s.staggerMs}" />
        </div>
        <div class="pt-settings-hint">
          输入框无常驻按钮，平时可点输入框左下角「☰」菜单快速切换 1x ~ 4x。支持全 API 渠道与防截断类预设脚本。
        </div>
        <hr />
        <label class="checkbox_label">
          <input id="pt_allow_switch" type="checkbox" ${s.allowSwitchWhileGen ? 'checked' : ''} />
          <span>允许在生成期间切换角色卡并转入后台运行</span>
        </label>
        <label class="checkbox_label">
          <input id="pt_notify_bg" type="checkbox" ${s.notifyOnBgFinish ? 'checked' : ''} />
          <span>后台角色生成并保存完成后弹出提醒</span>
        </label>
      </div>
    </div>
  `;

  container.appendChild(wrapper);

  wrapper.querySelector('#pt_enabled')?.addEventListener('change', (e) => {
    saveSettings({ enabled: Boolean(e.target.checked) });
    mountOptionsMenuItem();
  });
  wrapper.querySelector('#pt_parallel_count')?.addEventListener('input', (e) => {
    const val = Math.max(1, Math.min(6, parseInt(e.target.value, 10) || 1));
    saveSettings({ parallelCount: val });
  });
  wrapper.querySelector('#pt_stagger_ms')?.addEventListener('input', (e) => {
    const val = Math.max(0, Math.min(3000, parseInt(e.target.value, 10) || 0));
    saveSettings({ staggerMs: val });
  });
  wrapper.querySelector('#pt_allow_switch')?.addEventListener('change', (e) => {
    saveSettings({ allowSwitchWhileGen: Boolean(e.target.checked) });
  });
  wrapper.querySelector('#pt_notify_bg')?.addEventListener('change', (e) => {
    saveSettings({ notifyOnBgFinish: Boolean(e.target.checked) });
  });
}

function syncSettingsInputs() {
  const s = getSettings();
  const numInput = document.getElementById('pt_parallel_count');
  if (numInput && document.activeElement !== numInput) {
    numInput.value = String(s.parallelCount);
  }
}

// 第一时间（模块求值阶段）挂好 window.fetch 持久属性守护
installPersistentOuterFetchHook();

function init() {
  const ctx = getCtx();
  if (!ctx?.eventSource || !ctx?.eventTypes) {
    setTimeout(init, 300);
    return;
  }

  installSwitchCardInterceptors();
  mountOptionsMenuItem();
  mountSettingsPanel();

  const { eventSource, eventTypes } = ctx;

  // 当酒馆前台主分支彻底收尾（完成 syncMesToSwipe + MESSAGE_RECEIVED 脚本结算）时，
  // 延迟一个微拍将所有已跑完的并发副分支原子追加进 swipes 尾部，彻底杜绝向右滑动覆盖！
  eventSource.on(eventTypes.GENERATION_ENDED, () => {
    for (const job of runtime.jobs.values()) {
      if (!job.detached && !job.primarySettledInTavern) {
        job.primarySettledInTavern = true;
        setTimeout(() => {
          void flushPendingForegroundRecords(job);
        }, 60);
      }
    }
  });

  eventSource.on(eventTypes.GENERATION_STOPPED, () => {
    for (const job of runtime.jobs.values()) {
      if (!job.detached) {
        cancelEntireJob(job);
      }
    }
  });

  eventSource.on(eventTypes.CHAT_CHANGED, () => {
    syncOptionsMenuItem();
    renderDock();
  });

  document.getElementById('mes_stop')?.addEventListener('click', () => {
    if (runtime.fgJob && !runtime.fgJob.detached) {
      cancelEntireJob(runtime.fgJob);
    }
  }, true);

  // 收尾轮询确保原生生成和消息脚本释放后再写入候选。
  setInterval(() => {
    for (const job of runtime.jobs.values()) {
      if (job.pendingRecords?.length && !isNativeGenerationBusy()) {
        job.primarySettledInTavern = true;
        void flushPendingForegroundRecords(job).catch(err => console.error('[parallel-tavern] Candidate save failed', err));
      }
    }
    const hasRunning = [...runtime.jobs.values()].some(
      (j) => (j.detached || j.branches.length > 1) && j.branches.some((b) => b.status === 'running'),
    );
    if (hasRunning) renderDock();
  }, 1000);

  console.info(`[${EXT_ID}] v1.2.3 initialized`);
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', init);
} else {
  init();
}