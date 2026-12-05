import { randomUUID } from 'node:crypto';
import { fail, redirect, type RequestEvent } from '@sveltejs/kit';
import { closeSession, connect, connectionLabel, findSession, LoginError, sessionCookie, sessionSeconds, type DeleteResult, type Session } from '../lib/server/session';
import { boardName, entityName, field, filters, finiteNumber, InputError, isoNanoseconds, metricName, parseTimestamp, tagsFromLines } from '../lib/server/input';
import type { Actions, PageServerLoad } from './$types';

const pageSize = 25;

function currentSession({ cookies }: RequestEvent) {
  return findSession(cookies.get(sessionCookie));
}

export const load: PageServerLoad = async (event) => {
  event.setHeaders({ 'cache-control': 'private, no-store' });
  const session = currentSession(event);
  const server = connectionLabel();
  if (!session) return { user: null, server };

  const params = event.url.searchParams;
  const tab = params.get('view') === 'leaderboard' ? 'leaderboard' : 'events';
  const inputs = {
    tag: params.get('tag') ?? '',
    match: params.get('match') ?? '',
    from: params.get('from') ?? '',
    to: params.get('to') ?? ''
  };
  const rawPage = Number(params.get('page') ?? 1);
  const page = Number.isSafeInteger(rawPage) && rawPage > 0 && rawPage <= 1_000_000 ? rawPage : 1;
  const user = { name: session.name, canWrite: session.canWrite };
  let metrics: string[] = [];
  let metric = params.get('metric') ?? '';
  const requestedBoard = params.get('board') ?? '';
  const empty = { user, server, tab, page, inputs, requestedBoard };
  try {
    metrics = (await session.client.listMetrics()).sort((a, b) => a.localeCompare(b));
    metric ||= metrics[0] ?? '';
    if (!metric) return { ...empty, metrics, metric, boards: [], rows: [], more: false };
    metricName(metric);

    const offset = (page - 1) * pageSize;
    if (tab === 'leaderboard') {
      const board = boardName(requestedBoard);
      const [boards, rows] = await Promise.all([
        session.client.listBoards(metric),
        session.client.leaderboard(metric, { board: board || undefined, offset, limit: pageSize + 1 })
      ]);
      return { ...empty, metrics, metric, boards, rows: rows.slice(0, pageSize), more: rows.length > pageSize };
    }

    const selection = filters(inputs.tag, inputs.match, inputs.from, inputs.to);
    const result = await session.client.get(metric, { ...selection, limit: pageSize + 1, offset, order: 'DESC' });
    const rows = (result.events ?? []).map((row) => ({
      timestamp: row.timestampNs?.toString() ?? '',
      time: new Date(Number(row.timestampNs ? row.timestampNs / 1_000_000n : row.timestamp / 1_000_000)).toISOString(),
      tags: row.tags ?? {},
      value: row.value
    }));
    return { ...empty, metrics, metric, boards: [], rows: rows.slice(0, pageSize), more: rows.length > pageSize };
  } catch (error) {
    const issue = error instanceof InputError ? error.message : 'Unable to load records from FlameDB. Check the connection and try again.';
    return { ...empty, metrics, metric, boards: [], rows: [], more: false, issue };
  }
};

type Action = (session: Session, form: FormData) => Promise<{ message?: string; preview?: DeleteResult & { token: string; metric: string; reset: boolean } }>;

function writer(action: Action) {
  return async (event: RequestEvent) => {
    const session = currentSession(event);
    if (!session || !session.canWrite) return fail(403, { error: 'This action requires a read-write API key.' });
    try {
      return await action(session, await event.request.formData());
    } catch (error) {
      if (error instanceof InputError) return fail(400, { error: error.message });
      if (error instanceof Error && error.message === 'event not found') return fail(404, { error: 'That event no longer exists.' });
      return fail(502, { error: 'FlameDB did not confirm the action. Refresh the data before trying again.' });
    }
  };
}

function selectedBoard(form: FormData) {
  const board = boardName(field(form, 'board').trim());
  const entity = entityName(field(form, 'entity'));
  return board ? { leaderboardEntities: { [board]: entity } } : { leaderboardEntity: entity };
}

export const actions: Actions = {
  login: async (event) => {
    if (currentSession(event)) redirect(303, '/');
    const apiKey = field(await event.request.formData(), 'apiKey').trim();
    if (!apiKey || /[\x00-\x1f]/.test(apiKey) || Buffer.byteLength(apiKey) > 4000) {
      return fail(400, { error: 'Enter a valid FlameDB API key.' });
    }
    try {
      const id = await connect(apiKey);
      event.cookies.set(sessionCookie, id, {
        path: '/', httpOnly: true, secure: event.url.protocol === 'https:', sameSite: 'strict', maxAge: sessionSeconds
      });
    } catch (error) {
      return fail(401, { error: error instanceof LoginError ? error.message : 'Unable to connect to FlameDB.' });
    }
    redirect(303, '/');
  },
  logout: (event) => {
    closeSession(event.cookies.get(sessionCookie));
    event.cookies.delete(sessionCookie, { path: '/' });
    redirect(303, '/');
  },
  addEvent: writer(async ({ client }, form) => {
    const metric = metricName(field(form, 'metric').trim());
    const tags = tagsFromLines(field(form, 'tags'));
    await client.write(metric, finiteNumber(field(form, 'value')), { tags });
    return { message: `Event added to ${metric}.` };
  }),
  editEvent: writer(async ({ client }, form) => {
    const metric = metricName(field(form, 'metric'));
    await client.setEventValue(metric, parseTimestamp(field(form, 'timestamp')), finiteNumber(field(form, 'value')));
    return { message: 'Event value updated.' };
  }),
  deleteEvent: writer(async ({ client }, form) => {
    const metric = metricName(field(form, 'metric'));
    const ns = parseTimestamp(field(form, 'timestamp'));
    const result = await client.execute<{ delete: DeleteResult }>(
      `DELETE ${metric} FROM ${isoNanoseconds(ns)} TO ${isoNanoseconds(ns + 1n)}`
    );
    return { message: result.delete.events === 1 ? 'Event deleted.' : 'The event was already gone.' };
  }),
  setScore: writer(async ({ client }, form) => {
    const metric = metricName(field(form, 'metric'));
    await client.set(metric, finiteNumber(field(form, 'value')), selectedBoard(form));
    return { message: 'Leaderboard score saved.' };
  }),
  deleteScore: writer(async ({ client }, form) => {
    const metric = metricName(field(form, 'metric'));
    await client.delete(metric, selectedBoard(form));
    return { message: 'Leaderboard entry removed.' };
  }),
  preview: writer(async (session, form) => {
    const metric = metricName(field(form, 'metric'));
    const reset = field(form, 'scope') === 'metric';
    const options = reset
      ? { resetMetric: true }
      : filters(field(form, 'tag'), field(form, 'match'), field(form, 'from'), field(form, 'to'));
    if (!reset && !('where' in options && (options.where || options.from || options.to))) {
      throw new InputError('Filter the events before requesting a deletion preview.');
    }
    session.preview = undefined;
    const result = await session.client.delete(metric, { ...options, dryRun: true });
    const token = randomUUID();
    session.preview = { metric, options, token, expires: Date.now() + 5 * 60_000 };
    return { preview: { ...result, metric, token, reset } };
  }),
  confirm: writer(async (session, form) => {
    const preview = session.preview;
    if (!preview || preview.expires < Date.now() || field(form, 'token') !== preview.token) {
      throw new InputError('The deletion preview expired. Preview the operation again.');
    }
    if (field(form, 'confirmation') !== preview.metric) throw new InputError('Enter the exact metric name to confirm.');
    session.preview = undefined;
    const result = await session.client.delete(preview.metric, preview.options);
    return { message: `Deleted ${result.events} events and ${result.leaderboard_entries} leaderboard entries.` };
  })
};
