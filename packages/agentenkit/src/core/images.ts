import { summaryOf, summaryUserTurn } from './messages.js';

/** What one image is counted as in the token estimate (§2.6), whatever its
 *  URL or data. Providers bill an image by its pixels, not by its link: about
 *  1,600 tokens at most for Claude, fewer for OpenAI and Gemini. The Go
 *  package uses the same figure. */
export const IMAGE_TOKEN_ESTIMATE = 1_600;

interface ImagePart {
  type: 'image';
  image?: unknown;
}

const isImagePart = (p: unknown): p is ImagePart =>
  !!p && typeof p === 'object' && (p as { type?: unknown }).type === 'image';

/** Whether a stored message is something a person sent. A summary is not,
 *  and neither is a detached park's result or a host note, which are stored on
 *  a user row but come from the platform or the host. */
function isUserTurn(m: { role: string; content: unknown }): boolean {
  if (m.role !== 'user' || summaryOf(m)) return false;
  if (!Array.isArray(m.content) || m.content.length === 0) return true;
  return m.content.some((p) => {
    const type = (p as { type?: unknown } | null)?.type;
    return type !== 'park-result' && type !== 'session-report' && type !== 'host-note';
  });
}

/** The line an image left out of the prompt becomes. A data: URL is the
 *  image itself, so it is not repeated. The Go package writes the same. */
export function imagePlaceholder(url: string): string {
  if (!url || url.startsWith('data:')) return '[An image from an earlier turn, not shown again.]';
  return `[An image from an earlier turn, not shown again: ${url}]`;
}

/** The history with every image before the latest `keepTurns` user turns
 *  replaced by one line of text (§2.6). An image the user shared turns ago is
 *  paid for again on every step it stays in the prompt; the line keeps its
 *  link, so the model can still name it. Zero or less keeps every image. Only
 *  the prompt changes: the stored turns keep their images, and the caller's
 *  history is not touched. */
export function trimOldImages<T extends { role: string; content: unknown }>(history: T[], keepTurns: number): T[] {
  if (keepTurns <= 0) return history;
  let cut = -1;
  let seen = 0;
  for (let i = history.length - 1; i >= 0; i -= 1) {
    if (!isUserTurn(history[i]!)) continue;
    seen += 1;
    if (seen === keepTurns) {
      cut = i;
      break;
    }
  }
  if (cut <= 0) return history;
  let out: T[] | undefined;
  for (let i = 0; i < cut; i += 1) {
    const content = history[i]!.content;
    if (!Array.isArray(content) || !content.some(isImagePart)) continue;
    out ??= [...history];
    out[i] = {
      ...history[i]!,
      content: content.map((p) =>
        isImagePart(p)
          ? { type: 'text', text: imagePlaceholder(typeof p.image === 'string' ? p.image : '') }
          : p),
    };
  }
  return out ?? history;
}

/** Opens the message that shows the images view_image opened. The Go package
 *  uses the same words. */
const VIEW_IMAGE_NOTE = 'Opened with view_image, shown for this step only:';

/** The link a view_image result opened, or undefined. */
function viewedImage(part: { type?: unknown; toolName?: unknown; result?: unknown }): string | undefined {
  if (part.type !== 'tool-result' || part.toolName !== 'view_image') return undefined;
  let result = part.result;
  if (typeof result === 'string') {
    try {
      result = JSON.parse(result);
    } catch {
      return undefined;
    }
  }
  const r = result as { ok?: unknown; viewing?: unknown } | null;
  return r?.ok === true && typeof r.viewing === 'string' && r.viewing ? r.viewing : undefined;
}

/** The prompt with the images view_image opened in the latest step added as
 *  one user turn at the end. Only the results after the last assistant turn
 *  count, so each image shows on one model call and is gone from the next. A
 *  run that stopped before that call shows it on the first call of the next
 *  run. The added turn is never stored. */
export function withViewedImages<T extends { role: string; content: unknown }>(messages: T[]): T[] {
  let start = messages.length;
  while (start > 0 && messages[start - 1]!.role !== 'assistant') start -= 1;
  const urls = messages.slice(start).flatMap((m) =>
    m.role === 'tool' && Array.isArray(m.content)
      ? (m.content as Array<Record<string, unknown>>).map(viewedImage).filter((u): u is string => !!u)
      : []);
  if (urls.length === 0) return messages;
  return [
    ...messages,
    { role: 'user', content: [{ type: 'text', text: VIEW_IMAGE_NOTE }, ...urls.map((image) => ({ type: 'image', image }))] } as unknown as T,
  ];
}

/** Every image part in a stored turn's content, or in a list of prompt
 *  messages. */
function imageParts(value: unknown): ImagePart[] {
  if (!Array.isArray(value)) return [];
  return value.flatMap((item): ImagePart[] => {
    if (isImagePart(item)) return [item];
    const content = (item as { content?: unknown } | null)?.content;
    return Array.isArray(content) ? content.filter(isImagePart) : [];
  });
}

/** The token estimate with each image counted as IMAGE_TOKEN_ESTIMATE rather
 *  than the length of its URL or data. Takes one turn's content or a list of
 *  prompt messages. A summary's kept user turn is counted the same way. */
export function contentTokens(value: unknown): number {
  const json = JSON.stringify(value) ?? '';
  const turn = summaryUserTurn({ content: value });
  if (turn !== undefined && imageParts(turn).length > 0) {
    const rest = Math.max(json.length - (JSON.stringify(turn) ?? '').length, 0);
    return Math.ceil(rest / 4) + contentTokens(turn);
  }
  const images = imageParts(value);
  if (images.length === 0) return Math.ceil(json.length / 4);
  const imageUnits = images.reduce((sum, p) => sum + (typeof p.image === 'string' ? p.image.length : 0), 0);
  return Math.ceil(Math.max(json.length - imageUnits, 0) / 4) + images.length * IMAGE_TOKEN_ESTIMATE;
}
