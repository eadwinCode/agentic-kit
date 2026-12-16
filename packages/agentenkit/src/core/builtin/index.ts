import { jsonSchema, tool, type Tool } from 'ai';
import type { BuiltinToolPorts } from '../../ports/tools.js';
import { BUILTIN_TOOL_DEFINITIONS, BUILTIN_TOOL_NAMES, type BuiltinToolName } from './definitions.js';
import { toolRunOf } from './run.js';
import { runWebFetch, runWebSearch, type WebFetchOptions, type WebSearchOptions } from './web.js';
import {
  runBash,
  runCodeExecution,
  runTextEditor,
  type BashOptions,
  type CodeExecutionOptions,
  type TextEditorOptions,
} from './sandbox-tools.js';
import { runViewImage, type ViewImageOptions } from './image.js';

export interface BuiltinToolOptions {
  webSearch?: WebSearchOptions;
  webFetch?: WebFetchOptions;
  bash?: BashOptions;
  codeExecution?: CodeExecutionOptions;
  textEditor?: TextEditorOptions;
  viewImage?: ViewImageOptions;
}

/** The port each tool needs, as `setupAgentCore({ tools })` names it; null
 *  for one that needs none. */
const NEEDS: Record<BuiltinToolName, keyof BuiltinToolPorts | null> = {
  web_search: 'search',
  web_fetch: 'fetcher',
  bash: 'sandbox',
  code_execution: 'sandbox',
  text_editor: 'sandbox',
  view_image: null,
};

/** The built-in tools, ready for an agent's `tools`. Each is an ordinary AI
 *  SDK tool with a fixed name, description and input, so any model that can
 *  call tools can use it. A name this runtime does not know, or a tool whose
 *  port was not set up, throws here, at startup. */
export function buildBuiltinTools(
  ports: BuiltinToolPorts,
  names: readonly BuiltinToolName[],
  options: BuiltinToolOptions = {},
): Record<string, Tool> {
  const out: Record<string, Tool> = {};
  for (const name of names) {
    if (!(BUILTIN_TOOL_NAMES as readonly string[]).includes(name)) {
      throw new Error(`builtinTools: no built-in tool is called ${JSON.stringify(name)}`);
    }
    const port = NEEDS[name];
    if (port && !ports[port]) {
      throw new Error(`builtinTools: ${name} needs setupAgentCore({ tools: { ${port} } })`);
    }
    const def = BUILTIN_TOOL_DEFINITIONS[name];
    out[name] = tool({
      description: def.description,
      inputSchema: jsonSchema(def.inputSchema as Parameters<typeof jsonSchema>[0]),
      execute: async (
        args: unknown,
        opts: { abortSignal?: AbortSignal; toolCallId?: string; approval?: unknown },
      ): Promise<unknown> => {
        const run = toolRunOf(opts);
        if (!run) return { error: `${name} runs only inside an agentenkit run` };
        const a = (args ?? {}) as Record<string, unknown>;
        switch (name) {
          case 'web_search':
            return runWebSearch(ports.search!, options.webSearch ?? {}, a, run, opts.abortSignal);
          case 'web_fetch':
            return runWebFetch(ports.fetcher!, options.webFetch ?? {}, a, run, opts.abortSignal);
          case 'bash':
            return runBash(options.bash ?? {}, a, run, opts);
          case 'code_execution':
            return runCodeExecution(options.codeExecution ?? {}, a, run, opts);
          case 'text_editor':
            return runTextEditor(options.textEditor ?? {}, a, run, opts);
          case 'view_image':
            return runViewImage(options.viewImage ?? {}, a, run);
        }
      },
    });
  }
  return out;
}

/** The view_image every agent gets unless it brings its own; built once. It
 *  needs no port, and opens only images the user attached. */
let defaultViewImage: Tool | undefined;

/** An agent's tools with view_image added, as every agent has it: the main
 *  agent and each nested run. A tool of the agent's own with that name
 *  (`builtinTools(['view_image'], { viewImage: { allow } })`, say) is kept in
 *  its place. `inherited` is the one to add instead of the default: a nested
 *  run gets its parent agent's own view_image, so it opens the same links.
 *  The Go package does the same. */
export function withDefaultTools<T extends Record<string, unknown>>(tools: T, inherited?: unknown): T {
  if (Object.hasOwn(tools, 'view_image')) return tools;
  defaultViewImage ??= buildBuiltinTools({}, ['view_image']).view_image!;
  return { ...tools, view_image: inherited ?? defaultViewImage };
}

export { BUILTIN_TOOL_DEFINITIONS, BUILTIN_TOOL_NAMES, type BuiltinToolName } from './definitions.js';
export type { WebFetchOptions, WebSearchOptions } from './web.js';
export type { ViewImageOptions } from './image.js';
export type {
  ApprovalRule, BashInput, BashOptions, CodeExecutionInput, CodeExecutionOptions, TextEditorInput, TextEditorOptions,
} from './sandbox-tools.js';
