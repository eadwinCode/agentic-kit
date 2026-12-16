import type { ToolRun } from './run.js';

export interface ViewImageOptions {
  /** Asked about a link that is not an image the user attached in the
   *  thread: an image the app made, say. True opens it. */
  allow?: (url: string, run: ToolRun) => boolean | Promise<boolean>;
}

const HTTP = /^https?:\/\//i;
const failed = (error: string) => ({ error });
/** How many attached images a refusal names, the latest ones, so a long
 *  thread does not make a long result. */
const MAX_LISTED_IMAGES = 10;

/** Opens one image for the model's next step. Its result names the image;
 *  the loop puts the image itself in the next prompt (see withViewedImages),
 *  since a tool result carries only text. */
export async function runViewImage(
  options: ViewImageOptions,
  args: Record<string, unknown>,
  run: ToolRun,
): Promise<unknown> {
  const url = typeof args.url === 'string' ? args.url.trim() : '';
  if (!url) return failed('view_image needs the image\'s url');
  if (!HTTP.test(url)) return failed(`view_image: ${url} is not an http or https address`);
  const shared = await sharedImages(run);
  const allowed = shared.includes(url) || (options.allow ? await options.allow(url, run) : false);
  if (!allowed) {
    return failed(
      `view_image can only open an image the user attached in this conversation, by its exact link; ${url} is not one.` +
        (shared.length > MAX_LISTED_IMAGES
          ? ` The latest ${MAX_LISTED_IMAGES} the user attached: ${shared.slice(-MAX_LISTED_IMAGES).join(', ')}`
          : shared.length > 0
            ? ` The user attached: ${shared.join(', ')}`
            : ' The user has attached none.'),
    );
  }
  return { ok: true, viewing: url };
}

/** The http(s) image links the user attached on the thread's main stream,
 *  oldest first, each once. */
async function sharedImages(run: ToolRun): Promise<string[]> {
  const out: string[] = [];
  for (const m of await run.deps.storage.messages.list(run.threadId, { agentId: null })) {
    if (m.role !== 'user' || !Array.isArray(m.content)) continue;
    for (const p of m.content as Array<{ type?: unknown; image?: unknown }>) {
      if (p?.type === 'image' && typeof p.image === 'string' && HTTP.test(p.image) && !out.includes(p.image)) {
        out.push(p.image);
      }
    }
  }
  return out;
}
