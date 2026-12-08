import { readdirSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const [bin, dshHome, project, sessionId, action, value] = process.argv.slice(2);

async function findEvents(handle, keyword) {
  const { events } = await handle.read();
  const matches = [];
  const needle = keyword.toLowerCase();
  for (const event of events.toReversed()) {
    if (!['user/message', 'assistant/message', 'tool/result'].includes(event.type)) continue;
    const content = JSON.stringify(event.data);
    const position = content.toLowerCase().indexOf(needle);
    if (position < 0) continue;
    matches.push({
      seq: event.seq,
      type: event.type,
      excerpt: content.slice(Math.max(0, position - 60), position + keyword.length + 90),
    });
    if (matches.length === 12) break;
  }
  return matches;
}

async function readEvent() {
  // The bundled Windows runtime uses a pnpm virtual store. Resolve the
  // persistence plugin and Cordis from the same bundle instance.
  const modules = path.resolve(bin, '../../../../');
  const store = path.join(modules, '.pnpm');
  const bundle = readdirSync(store).find(name => name.startsWith('@deepseek-ai+dsh-base@'));
  if (!bundle) throw new Error('DSH base bundle is unavailable');
  const requireBundle = createRequire(path.join(
    store, bundle, 'node_modules', '@deepseek-ai', 'dsh-base', 'package.json',
  ));
  const load = name => import(pathToFileURL(requireBundle.resolve(`@deepseek-ai/${name}`)).href);
  const [{ Context }, persistence] = await Promise.all([
    load('cordis'), load('dsh-session-persistence-jsonl'),
  ]);
  const ctx = new Context();
  const mounted = ctx.plugin(persistence, { root: path.join(dshHome, 'sessions') });
  try {
    await mounted.await();
    const handle = await ctx.sessionPersistence.open(sessionId, 'read');
    try {
      const cwd = handle.header.cwd;
      const relative = cwd && path.relative(project, cwd);
      if (!cwd || relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
        throw new Error('DSH session is outside this project');
      }
      if (action === 'find') return await findEvents(handle, value);
      const seq = Number(value);
      const { events: [event] } = await handle.read(seq, 1);
      if (!event || event.seq !== seq) throw new Error(`DSH event ${value} is unavailable`);
      return event;
    } finally {
      await handle.close();
    }
  } finally {
    await mounted.dispose();
  }
}

try {
  console.log(JSON.stringify(await readEvent()));
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
