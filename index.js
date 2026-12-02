/**
 * Parallel Tavern (全格式并发多生成 & 跨角色卡后台运行) - v1.1.1
 *
 * 关键兼容性设计（针对动态覆盖 window.fetch 的防截断类预设脚本）：
 * - 部分预设脚本会在预设激活时重新覆写 `window.fetch` 改写请求体并实时解包响应流；
 * - 本扩展通过 `Object.defineProperty` 持久守护 `window.fetch` 最外层入口，将后挂载的请求脚本自动串联至下层 `innerFetch`：
 *   1. 在请求被改写前捕获纯净 `generate_data`；
 *   2. 克隆出 (N - 1) 份独立请求依次送入 `innerFetch`，使每条并发分支都拥有独立的请求包装与流式解包实例；
 *   3. 兼容 Google AI Studio (`makersuite`)、Vertex AI、Claude、OpenRouter、OpenAI 及各类反代。
 *
 * 界面精简设计：
 * - 彻底移除输入框旁边的常驻胶囊按钮，输入框保持 100% 原生清爽；
 * - 并发倍数切换收纳进左下角原有的 `☰` 弹出菜单（`#options`）与顶部「扩展 -> Parallel Tavern」面板中。
 */

import * as stScript from '/script.js';
import { getStreamingReply, oai_settings } from '/scripts/openai.js';
import { extractReasoningFromData, extractReasoningSignatureFromData, parseReasoningFromString } from '/scripts/reasoning.js';
import { getRegexedString, regex_placement } from '/scripts/extensions/regex/engine.js';
import { compressRequest } from '/scripts/request-compression.js';

const EXT_ID = 'parallel-tavern';
const SETTINGS_KEY = 'parallel_tavern';
const PT_WRAPPER_FLAG = Symbol.for('__PARALLEL_TAVERN_FETCH__');

const GENERATE_ENDPOINTS = [
  '/api/backends/chat-completions/generate',
  '/api/backends/text-completions/generate',
  '/api/novelai/generate',
  '/api/kobold/generate',
];

const defaultSettings = {
  enabled: true,
  parallelCount: 2,          // 默认 2x（可在左下角 ☰ 菜单或扩展面板随时改 1~6）
  staggerMs: 250,            // 并发副请求错峰间隔毫秒（防止同一毫秒撞击网关触发限流）
  allowSwitchWhileGen: true, // 允许在生成期间切换角色卡并转入后台运行
  notifyOnBgFinish: true,    // 后台角色生成落盘后弹出通知
};

const runtime = {
  fgJob: null,
  jobs: new Map(),
  internalFetchDepth: 0,
  switching: false,
  fetchHooked: false,
  baseFetch: null,
  innerFetch: null,
  innerChain: [],
  innerSyncDepth: 0,
  innerInFlightCount: 0,
  activeGenerateInFlight: 0,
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

function applyStreamEventToBranch(job, branch, rawData) {
  let parsed;
  try {
    parsed = JSON.parse(rawData);
  } catch {
    return;
  }
  if (!parsed || typeof parsed !== 'object') return;

  if (parsed.error) {
    const errText = typeof parsed.error === 'string' ? parsed.error : (parsed.error.message || JSON.stringify(parsed.error));
    throw new Error(errText);
  }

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

async function buildSwipeRecord(job, branch, cleanText, cleanReasoning) {
  const ctx = getCtx();
  const startedIso = new Date(branch.startedAt).toISOString();
  const finishedIso = new Date(branch.finishedAt || Date.now()).toISOString();
  const sendDate = new Date().toISOString();
  const ttft = branch.firstTokenAt ? Math.max(0, branch.firstTokenAt - branch.startedAt) : null;
  const reasoningDuration = cleanReasoning && branch.firstTokenAt
    ? Math.max(0, branch.firstTokenAt - branch.startedAt)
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

function ensureMessageSwipesArray(msg) {
  if (!Array.isArray(msg.swipes)) {
    msg.swipes = [String(msg.mes ?? '')];
  }
  if (typeof msg.swipe_id !== 'number') {
    msg.swipe_id = Math.max(0, msg.swipes.length - 1);
  }
  if (!Array.isArray(msg.swipe_info)) {
    msg.swipe_info = msg.swipes.map(() => ({
      send_date: msg.send_date,
      gen_started: msg.gen_started,
      gen_finished: msg.gen_finished,
      extra: cloneSafe(msg.extra) || {},
    }));
  }
}

/**
 * 将已完成的分支写入聊天（前台实时追加 Swipe 或后台独立写入存档）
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

  const ctx = getCtx();

  // 情况 A：目标聊天当前就在前台！
  if (ctx?.chat && isJobInForegroundChat(job)) {
    // 若这是并发副分支，且主分支还没跑出首包导致目标 AI 楼层尚未由 StreamingProcessor 创建，稍等主分支落座，避免抢占楼号！
    if (!branch.isPrimary && !job.detached) {
      let waitLoops = 0;
      while (
        (!ctx.chat[job.targetMesId] || ctx.chat[job.targetMesId].is_user) &&
        job.branches[0]?.status === 'running' &&
        isJobInForegroundChat(job) &&
        waitLoops < 200
      ) {
        await new Promise((r) => setTimeout(r, 150));
        waitLoops++;
      }
      // 等待期间如果用户切走了卡，自动走下方的后台落盘分支！
      if (!isJobInForegroundChat(job)) {
        // fallthrough to background save
      } else {
        branch.committed = true;
        const record = await buildSwipeRecord(job, branch, text, reasoning);
        let targetMsg = ctx.chat[job.targetMesId];

        if (!targetMsg || targetMsg.is_user) {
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
          ctx.chat.push(newMsg);
          job.targetMesId = ctx.chat.length - 1;
          ctx.addOneMessage?.(newMsg);
        } else {
          ensureMessageSwipesArray(targetMsg);
          targetMsg.swipes.push(record.mes);
          targetMsg.swipe_info.push({
            send_date: record.send_date,
            gen_started: record.gen_started,
            gen_finished: record.gen_finished,
            extra: cloneSafe(record.extra),
          });
        }

        const mesEl = document.querySelector(`#chat > .mes[mesid="${job.targetMesId}"]`);
        const finalMsg = ctx.chat[job.targetMesId];
        if (mesEl && finalMsg?.swipes) {
          const counter = mesEl.querySelector('.swipes-counter');
          if (counter) {
            counter.hidden = false;
            counter.removeAttribute('hidden');
            counter.textContent = `${(finalMsg.swipe_id ?? 0) + 1}\u200b/\u200b${finalMsg.swipes.length}`;
          }
        }
        if (!stScript.isGenerating()) {
          ctx.swipe?.refresh?.(true, false);
          await ctx.saveChat?.();
        }
        return;
      }
    } else {
      // 已剥离的后台任务恰好被用户切回到了前台！
      branch.committed = true;
      const record = await buildSwipeRecord(job, branch, text, reasoning);
      let targetMsg = ctx.chat[job.targetMesId];

      if (!targetMsg || targetMsg.is_user) {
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
        ctx.chat.push(newMsg);
        job.targetMesId = ctx.chat.length - 1;
        ctx.addOneMessage?.(newMsg);
      } else {
        ensureMessageSwipesArray(targetMsg);
        const placeholderIdx = targetMsg.swipes.findIndex((s) => s === '...' || s === '');
        if (placeholderIdx !== -1) {
          targetMsg.swipes[placeholderIdx] = record.mes;
          targetMsg.swipe_info[placeholderIdx] = {
            send_date: record.send_date,
            gen_started: record.gen_started,
            gen_finished: record.gen_finished,
            extra: cloneSafe(record.extra),
          };
          if (targetMsg.swipe_id === placeholderIdx || targetMsg.mes === '...' || targetMsg.mes === '') {
            targetMsg.swipe_id = placeholderIdx;
            targetMsg.mes = record.mes;
            targetMsg.send_date = record.send_date;
            targetMsg.gen_started = record.gen_started;
            targetMsg.gen_finished = record.gen_finished;
            targetMsg.extra = cloneSafe(record.extra);
            ctx.updateMessageBlock?.(job.targetMesId, targetMsg, { rerenderMessage: true });
          }
        } else {
          targetMsg.swipes.push(record.mes);
          targetMsg.swipe_info.push({
            send_date: record.send_date,
            gen_started: record.gen_started,
            gen_finished: record.gen_finished,
            extra: cloneSafe(record.extra),
          });
        }
      }
      ctx.swipe?.refresh?.(true, false);
      await ctx.saveChat?.();
      return;
    }
  }

  // 情况 B：目标聊天在后台！写入快照并独立调用 /api/chats/save 原子落盘
  branch.committed = true;
  const record = await buildSwipeRecord(job, branch, text, reasoning);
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
    ensureMessageSwipesArray(snapMsg);
    const placeholderIdx = snapMsg.swipes.findIndex((s) => s === '...' || s === '');
    if (placeholderIdx !== -1) {
      snapMsg.swipes[placeholderIdx] = record.mes;
      snapMsg.swipe_info[placeholderIdx] = {
        send_date: record.send_date,
        gen_started: record.gen_started,
        gen_finished: record.gen_finished,
        extra: cloneSafe(record.extra),
      };
      snapMsg.swipe_id = placeholderIdx;
      snapMsg.mes = record.mes;
      snapMsg.send_date = record.send_date;
      snapMsg.gen_started = record.gen_started;
      snapMsg.gen_finished = record.gen_finished;
      snapMsg.extra = cloneSafe(record.extra);
    } else {
      snapMsg.swipes.push(record.mes);
      snapMsg.swipe_info.push({
        send_date: record.send_date,
        gen_started: record.gen_started,
        gen_finished: record.gen_finished,
        extra: cloneSafe(record.extra),
      });
      if (branch.isPrimary || snapMsg.swipes.length === 1) {
        const idx = snapMsg.swipes.length - 1;
        snapMsg.swipe_id = idx;
        snapMsg.mes = record.mes;
        snapMsg.send_date = record.send_date;
        snapMsg.gen_started = record.gen_started;
        snapMsg.gen_finished = record.gen_finished;
        snapMsg.extra = cloneSafe(record.extra);
      }
    }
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
      const res = await callInnerFetch(window, '/api/chats/group/save', req);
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
      const res = await callInnerFetch(window, '/api/chats/save', req);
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
 * 调用 `runtime.innerFetch`（这样 `241241` 防截断引擎会自动为这条副请求生成独立的工具名并自动解包响应流！）
 */
async function runSecondaryBranch(job, branch, delayMs = 0) {
  if (delayMs > 0) {
    await new Promise((r) => setTimeout(r, delayMs));
    if (branch.abortController.signal.aborted || branch.status !== 'running') {
      onJobBranchSettled(job);
      return;
    }
  }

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
    runtime.activeGenerateInFlight++;
    let response;
    try {
      response = await callInnerFetch(window, job.endpointUrl, {
        method: 'POST',
        headers,
        cache: 'no-cache',
        body: JSON.stringify(bodyClone),
        signal: branch.abortController.signal,
      });
    } finally {
      runtime.activeGenerateInFlight = Math.max(0, runtime.activeGenerateInFlight - 1);
    }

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
        `「${job.charName}」后台生成失败：${job.branches.find((b) => b.errorMsg)?.errorMsg || '请求超时/524'}`,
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
      globalThis.toastr.info(`共完成 ${doneCount} 条候选回复，可左右滑动翻阅`, '并发生成完毕', { timeOut: 2200 });
    }
    const ctx = getCtx();
    if (ctx && isJobInForegroundChat(job) && !stScript.isGenerating()) {
      ctx.swipe?.refresh?.(true, false);
      void ctx.saveChat?.();
    }
    setTimeout(() => {
      runtime.jobs.delete(job.id);
      renderDock();
    }, 2000);
  }
}

/**
 * 持久最外层 `window.fetch` 拦截器（使用 getter/setter 守护，防止被 `241241` 预设脚本晚加载覆盖失效！）
 */
function callInnerFetch(thisArg, input, init) {
  const target = runtime.innerFetch || runtime.baseFetch;
  runtime.innerSyncDepth++;
  runtime.innerInFlightCount++;
  let result;
  try {
    result = target.call(thisArg ?? window, input, init);
  } catch (err) {
    runtime.innerSyncDepth--;
    runtime.innerInFlightCount--;
    throw err;
  }
  runtime.innerSyncDepth--;
  if (result && typeof result.finally === 'function') {
    return result.finally(() => {
      runtime.innerInFlightCount = Math.max(0, runtime.innerInFlightCount - 1);
    });
  }
  runtime.innerInFlightCount = Math.max(0, runtime.innerInFlightCount - 1);
  return result;
}

function installPersistentOuterFetchHook() {
  if (runtime.fetchHooked) return;
  runtime.fetchHooked = true;

  const nativeFetch = window.fetch.bind(window);
  runtime.baseFetch = nativeFetch;
  runtime.innerFetch = nativeFetch;
  runtime.innerChain = [nativeFetch];

  const outerWrapper = async function ptOuterFetch(input, init) {
    // 同步重入防护：防止下层脚本（先缓存 window.fetch 再覆写 window.fetch）回调进 outerWrapper 造成无限递归爆栈
    if (runtime.innerSyncDepth > 0) {
      return runtime.baseFetch.call(this ?? window, input, init);
    }

    const settings = getSettings();
    const urlStr = typeof input === 'string'
      ? input
      : (input instanceof URL ? input.href : (input && typeof input.url === 'string' ? input.url : ''));

    if (!settings.enabled || !isTargetGenerateUrl(urlStr)) {
      // 异步重入防护：若下层脚本在 await 后才调用其缓存的 origFetch（指向 outerWrapper）
      if (runtime.innerInFlightCount > 0 && runtime.innerFetch !== runtime.baseFetch) {
        return runtime.baseFetch.call(this ?? window, input, init);
      }
      return callInnerFetch(this ?? window, input, init);
    }

    // 异步重入防护（生成接口）：如果下层防截断脚本在 await 改写请求体后，
    // 再把请求传回其缓存的 origFetch（也就是 outerWrapper），直接发往 baseFetch
    if (runtime.activeGenerateInFlight > 0) {
      return runtime.baseFetch.call(this ?? window, input, init);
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

    const parallelN = (reqType === 'continue' || isGroup)
      ? 1
      : Math.max(1, Math.min(6, Number(settings.parallelCount) || 1));

    const primaryAbort = new AbortController();
    const isStream = Boolean(bodyObj?.stream);

    const primaryBranch = {
      index: 0,
      isPrimary: true,
      abortController: primaryAbort,
      status: 'running',
      text: '',
      reasoning: '',
      signature: null,
      startedAt: Date.now(),
      firstTokenAt: null,
      finishedAt: null,
      committed: false,
      errorMsg: '',
    };

    const job = {
      id: makeJobId(),
      genType: reqType,
      detached: false,
      isGroup,
      chid: chid !== undefined ? String(chid) : undefined,
      charName,
      avatar,
      fileName,
      groupId: isGroup ? String(ctx.groupId) : null,
      metadataSnapshot: cloneSafe(ctx.chatMetadata || {}),
      chatSnapshot: cloneSafe(ctx.chat || []),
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

    // 主请求交给 innerFetch，拿到标准响应流
    let realResponse;
    runtime.activeGenerateInFlight++;
    try {
      realResponse = await callInnerFetch(this ?? window, input, {
        ...(init || {}),
        body: rawBodyStr,
        signal: primaryAbort.signal,
      });
    } catch (err) {
      primaryBranch.status = primaryAbort.signal.aborted ? 'aborted' : 'error';
      primaryBranch.errorMsg = err?.message || String(err);
      onJobBranchSettled(job);
      throw err;
    } finally {
      runtime.activeGenerateInFlight = Math.max(0, runtime.activeGenerateInFlight - 1);
    }

    if (!realResponse.ok) {
      primaryBranch.status = 'error';
      primaryBranch.errorMsg = `HTTP ${realResponse.status}`;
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
          onJobBranchSettled(job);
        }
      })();

      const controlledStreamForTavern = new ReadableStream({
        async start(controller) {
          const reader = forTavernRaw.getReader();
          try {
            while (true) {
              if (job.detached) {
                try { await reader.cancel(); } catch { /* ignore */ }
                try { controller.close(); } catch { /* ignore */ }
                return;
              }
              const { done, value } = await reader.read();
              if (done || job.detached) {
                if (job.detached) {
                  try { await reader.cancel(); } catch { /* ignore */ }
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
        onJobBranchSettled(job);
      }
    })();

    if (job.detached) {
      throw new DOMException('Detached to background', 'AbortError');
    }

    return realResponse;
  };

  outerWrapper[PT_WRAPPER_FLAG] = true;

  // 用属性拦截器守护 window.fetch：当其他请求脚本稍后挂载 `window.fetch = hookedFetch` 时，
  // 自动将其串联至 `runtime.innerFetch`，保证最外层入口稳定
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
          // 外部脚本卸载并执行 `window.fetch = savedOrigFetch` 还原时，退回上一层拦截器
          if (runtime.innerChain.length > 1) {
            runtime.innerChain.pop();
            runtime.innerFetch = runtime.innerChain[runtime.innerChain.length - 1];
          } else {
            runtime.innerFetch = runtime.baseFetch;
          }
          return;
        }
        // 防止同一函数重复压栈
        if (runtime.innerFetch !== newFn) {
          runtime.innerChain.push(newFn);
          runtime.innerFetch = newFn;
          console.info(`[${EXT_ID}] 已自动兼容链接下层 fetch 拦截器`);
        }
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

  if (ctx?.chat && isJobInForegroundChat(activeJob)) {
    activeJob.chatSnapshot = cloneSafe(ctx.chat);
    activeJob.metadataSnapshot = cloneSafe(ctx.chatMetadata || activeJob.metadataSnapshot);
    if (ctx.chat.length > 0 && !ctx.chat[ctx.chat.length - 1].is_user) {
      activeJob.targetMesId = ctx.chat.length - 1;
    }
    await saveDetachedJobSnapshot(activeJob);
  }

  activeJob.detached = true;
  runtime.fgJob = null;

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

  dock.innerHTML = '';
  for (const job of visibleJobs) {
    const total = job.branches.length;
    const done = job.branches.filter((b) => b.status === 'done').length;
    const running = job.branches.filter((b) => b.status === 'running').length;
    const errors = job.branches.filter((b) => b.status === 'error').length;
    const totalChars = job.branches.reduce((acc, b) => acc + (b.text?.length || 0), 0);

    const card = document.createElement('div');
    const stateCls = running > 0 ? 'is-running' : (done > 0 ? 'is-done' : 'is-error');
    card.className = `pt-task-card ${stateCls}`;

    const modeTag = job.detached ? '后台' : '并发';
    const titleText = `${job.charName} · ${modeTag} (${done}/${total})`;
    let subText = '';
    if (running > 0) {
      subText = totalChars > 0 ? `正在接收 (${totalChars} 字)...` : `已发 ${total} 路请求，等待响应...`;
    } else if (done > 0) {
      subText = job.detached ? `已存 ${done} 条回复 · 点击切回` : `已完成 ${done} 条候选回复`;
    } else if (errors > 0) {
      subText = `失败: ${job.branches.find((b) => b.errorMsg)?.errorMsg || '请求错误'}`;
    } else {
      subText = '已中止';
    }

    card.innerHTML = `
      <div class="pt-task-main" title="点击切换到该角色聊天">
        <span class="pt-spinner"></span>
        <div class="pt-task-info">
          <div class="pt-task-title"></div>
          <div class="pt-task-sub"></div>
        </div>
      </div>
      <div class="pt-task-actions">
        ${running > 0
          ? '<span class="pt-btn is-danger pt-act-stop" title="中止该任务">停止</span>'
          : '<span class="pt-btn pt-act-close" title="关闭提示">×</span>'}
      </div>
    `;

    card.querySelector('.pt-task-title').textContent = titleText;
    card.querySelector('.pt-task-sub').textContent = subText;

    card.querySelector('.pt-task-main')?.addEventListener('click', () => {
      void jumpToJobChat(job);
    });
    card.querySelector('.pt-act-stop')?.addEventListener('click', (ev) => {
      ev.stopPropagation();
      cancelEntireJob(job);
    });
    card.querySelector('.pt-act-close')?.addEventListener('click', (ev) => {
      ev.stopPropagation();
      runtime.jobs.delete(job.id);
      renderDock();
    });

    dock.appendChild(card);
  }
}

/**
 * 清理旧版残留在输入框的胶囊按钮，改为在左下角 ☰ 弹出菜单 (`#options .options-content`) 中挂载一行干净菜单项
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
      e.stopPropagation(); // 点击切换数字时不自动关掉菜单，方便连点选到想要的倍数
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

// 第一时间（模块求值阶段）就挂好 window.fetch 的持久属性守护，确保早于任何延迟加载的预设脚本！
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

  eventSource.on(eventTypes.CHAT_CHANGED, () => {
    syncOptionsMenuItem();
    renderDock();
  });

  document.getElementById('mes_stop')?.addEventListener('click', () => {
    if (runtime.fgJob && !runtime.fgJob.detached) {
      cancelEntireJob(runtime.fgJob);
    }
  }, true);

  console.info(`[${EXT_ID}] v1.1.1 initialized`);
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', init);
} else {
  init();
}