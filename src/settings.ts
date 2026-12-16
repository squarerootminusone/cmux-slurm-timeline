/* Adds scripts/hook.sh to Claude Code's settings as a PreToolUse and PostToolUse hook on Bash, or
   takes it out again. Other hooks and settings are left as they are.
     node src/settings.ts add|remove [SETTINGS_FILE]   (default ~/.claude/settings.json) */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

type Hook = { type: string; command?: string; timeout?: number };
type Group = { matcher?: string; hooks?: Hook[] };
type Settings = { hooks?: Record<string, Group[]> } & Record<string, unknown>;

const EVENTS = ['PreToolUse', 'PostToolUse'] as const;
/* This repo's hook under any checkout name it is likely to have, and the eta-hook.sh it replaced. */
const ours = (h: Hook) => /(cmux-jobs|see-slurm-cmux|cmux-slurm-timeline)[^/]*\/scripts\/(eta-)?hook\.sh'?$/.test(h.command ?? '');

export function hookCommand(script: string): string {
  return /^[\w@%+=:,./-]+$/.test(script) ? script : `'${script.replace(/'/g, `'\\''`)}'`;
}

/** Settings without any hook.sh (or the older eta-hook.sh) of ours; groups left empty go too. */
export function withoutHook(s: Settings, command: string): Settings {
  if (!s.hooks) return s;
  const hooks: Record<string, Group[]> = {};
  for (const [event, groups] of Object.entries(s.hooks)) {
    const kept = groups
      .map((g) => ({ ...g, hooks: (g.hooks ?? []).filter((h) => h.command !== command && !ours(h)) }))
      .filter((g, i) => g.hooks.length > 0 || (groups[i]!.hooks ?? []).length === 0);
    if (kept.length) hooks[event] = kept;
  }
  return { ...s, hooks };
}

export function withHook(s: Settings, command: string): Settings {
  const base = withoutHook(s, command);
  const hooks = { ...(base.hooks ?? {}) };
  for (const event of EVENTS)
    hooks[event] = [...(hooks[event] ?? []), { matcher: 'Bash', hooks: [{ type: 'command', command, timeout: 10 }] }];
  return { ...base, hooks };
}

if (process.argv[1] && fileURLToPath(import.meta.url) === path.resolve(process.argv[1])) {
  const [op, file = path.join(os.homedir(), '.claude', 'settings.json')] = process.argv.slice(2);
  if (op !== 'add' && op !== 'remove') {
    console.error('usage: node src/settings.ts add|remove [SETTINGS_FILE]');
    process.exit(2);
  }
  const command = hookCommand(path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'scripts', 'hook.sh'));
  const text = fs.existsSync(file) ? fs.readFileSync(file, 'utf8') : '';
  const before: Settings = text.trim() ? JSON.parse(text) : {};
  const after = op === 'add' ? withHook(before, command) : withoutHook(before, command);
  const out = JSON.stringify(after, null, 2) + '\n';
  if (text && JSON.stringify(after) === JSON.stringify(before)) {
    console.log(`${file}: unchanged`);
  } else {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    if (text) fs.writeFileSync(`${file}.bak`, text);
    fs.writeFileSync(`${file}.tmp`, out);
    fs.renameSync(`${file}.tmp`, file);
    console.log(op === 'add' ? `Hook added to ${file}: ${command}` : `Hook removed from ${file}`);
    if (text) console.log(`Previous settings kept in ${file}.bak`);
  }
}
