/**
 * adapter.js —— 「渠道自动切换」provider 的实现
 *
 * 这个 adapter 让引擎把请求交给本插件，而不是某个真实上游：
 * 插件在**一次请求内部**按链顺序直连各真实渠道，第一个出字的渠道胜出。
 * 因此额度耗尽、key 失效、模型不存在、内容审查这些失败对调用方完全透明——
 * 用户不会看到失败，也不需要重发。
 *
 * 提交规则（关键）：
 *   在第一个「有内容的字」出现之前，所有 chunk 都先缓存不外发；
 *   该渠道一旦失败，整段缓存丢弃，换下一个渠道重新开始——
 *   客户端一个字节都没收到，所以切换是无痕的。
 *   思考（reasoning）不算「有内容」：「想了很久才撞额度墙」正是最该切的情况。
 *   一旦真的吐出了正文，这条消息就归调用方所有，之后再出错不再切换。
 */

import fs from 'node:fs';
import path from 'node:path';

/** 从 OpenAI 兼容响应里抽 usage */
function readUsage(u) {
  if (!u || typeof u !== 'object') return undefined;
  const input = Number(u.prompt_tokens ?? u.input_tokens ?? 0) || 0;
  const output = Number(u.completion_tokens ?? u.output_tokens ?? 0) || 0;
  return { inputTokens: input, outputTokens: output, totalTokens: Number(u.total_tokens ?? input + output) || input + output };
}

/** 引擎消息块 → OpenAI content 数组/字符串 */
function blocksToOpenAI(content) {
  if (typeof content === 'string') return content;
  if (!Array.isArray(content)) return '';
  const parts = [];
  for (const b of content) {
    if (!b || typeof b !== 'object') continue;
    if (b.type === 'text' && typeof b.text === 'string') parts.push({ type: 'text', text: b.text });
    else if (b.type === 'image' && b.data) {
      parts.push({ type: 'image_url', image_url: { url: `data:${b.mimeType ?? 'image/png'};base64,${b.data}` } });
    }
    // reasoning 不回传：多数上游不接受历史思考内容
  }
  if (parts.length === 0) return '';
  if (parts.length === 1 && parts[0].type === 'text') return parts[0].text;
  return parts;
}

/**
 * 引擎消息数组 → OpenAI messages。
 * 处理 text / tool-call / tool-result / image，并跳过空消息。
 */
export function toOpenAIMessages(messages) {
  const out = [];
  for (const m of messages ?? []) {
    if (!m || typeof m !== 'object') continue;
    const role = m.role;
    const content = m.content;

    if (role === 'tool') {
      const callId = m.toolCallId ?? m.source?.callId ?? '';
      const text = typeof content === 'string'
        ? content
        : (Array.isArray(content) ? content.filter((b) => b?.type === 'text').map((b) => b.text).join('\n') : '');
      out.push({ role: 'tool', tool_call_id: callId, content: text || '(no content)' });
      continue;
    }

    if (role === 'assistant') {
      const blocks = Array.isArray(content) ? content : [];
      const text = blocks.filter((b) => b?.type === 'text').map((b) => b.text).join('');
      const calls = blocks.filter((b) => b?.type === 'tool-call');
      const msg = { role: 'assistant', content: text || (calls.length ? null : '') };
      if (calls.length > 0) {
        msg.tool_calls = calls.map((c) => ({
          id: c.id,
          type: 'function',
          function: { name: c.name, arguments: typeof c.arguments === 'string' ? c.arguments : JSON.stringify(c.arguments ?? {}) },
        }));
      }
      if (msg.content === '' && !msg.tool_calls) continue;
      out.push(msg);
      continue;
    }

    // system / developer / user
    const mapped = role === 'developer' ? 'system' : role;
    const c = blocksToOpenAI(content);
    if ((typeof c === 'string' && c === '') && mapped !== 'user') continue;
    out.push({ role: mapped, content: c });
  }
  return out;
}

/** 引擎工具定义 → OpenAI tools */
export function toOpenAITools(tools) {
  if (!Array.isArray(tools) || tools.length === 0) return undefined;
  const mapped = tools
    .filter((t) => t && t.name)
    .map((t) => ({
      type: 'function',
      function: {
        name: t.name,
        description: t.description ?? '',
        parameters: t.parameters ?? t.inputSchema ?? { type: 'object', properties: {} },
      },
    }));
  return mapped.length ? mapped : undefined;
}

/**
 * 解析 OpenAI SSE 流，逐个产出事件。
 * @param {ReadableStream} body
 * @param {AbortSignal} signal
 */
export async function* parseSSE(body, signal) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  try {
    while (true) {
      if (signal?.aborted) return;
      const { value, done } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });
      let idx;
      while ((idx = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, idx).replace(/\r$/, '');
        buf = buf.slice(idx + 1);
        if (line === '' || line.startsWith(':')) continue;
        if (!line.startsWith('data:')) continue;
        const payload = line.slice(5).trim();
        if (payload === '[DONE]') { yield { done: true }; return; }
        try { yield { data: JSON.parse(payload) }; } catch { /* 忽略无法解析的行 */ }
      }
    }
    // 收尾：处理没有换行结尾的最后一行
    const tail = buf.trim();
    if (tail.startsWith('data:')) {
      const payload = tail.slice(5).trim();
      if (payload && payload !== '[DONE]') {
        try { yield { data: JSON.parse(payload) }; } catch { /* ignore */ }
      }
    }
  } finally {
    try { reader.cancel(); } catch { /* ignore */ }
  }
}

/** SSE 首个事件是否已经是错误 */
export function sseError(data) {
  if (!data || typeof data !== 'object') return null;
  if (data.error) return data.error;
  return null;
}
