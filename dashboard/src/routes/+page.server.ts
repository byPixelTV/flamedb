import { randomUUID } from 'node:crypto';
import { fail, redirect, type RequestEvent } from '@sveltejs/kit';
import { closeSession, connect, findSession, LoginError, sessionCookie, sessionSeconds, type DeleteResult, type Session } from '../lib/server/session';
import { boardName, endpointHost, endpointPort, entityName, field, filters, finiteNumber, identifier, InputError, isoNanoseconds, metricName, parseTimestamp, tagsFromLines } from '../lib/server/input';
import type { Actions, PageServerLoad } from './$types';

const pageSize = 25;

function currentSession({ cookies }: RequestEvent) {
  return findSession(cookies.get(sessionCookie));
}

export const load: PageServerLoad = async (event) => {
  event.setHeaders({ 'cache-control': 'private, no-store' });
  const session = currentSession(event);
  if (!session) return { user: null };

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
  const empty = { user, server: session.server, tab, page, inputs, requestedBoard };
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

type Count = Pick<DeleteResult, 'events' | 'leaderboard_entries'>;
type MetricCount = Count & { metric: string };
type Action = (session: Session, form: FormData) => Promise<{
  message?: string;
  unmappedEvents?: number;
  preview?: DeleteResult & { token: string; metric: string; reset: boolean };
  bulkPreview?: Count & { token: string; pattern: string; entries: MetricCount[] };
  bulkReport?: Count & { confirmed: number; unconfirmed: string[] };
}>;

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

function legacyEntityTag(form: FormData) {
  const tag = field(form, 'legacyEntityTag').trim();
  return tag ? identifier(tag, 'legacy leaderboard entity tag') : undefined;
}

function deletionMessage(result: DeleteResult) {
  const eventCount = result.events === 1 ? '1 event' : `${result.events} events`;
  const changed = result.scores_adjusted ?? 0;
  const scoreCount = changed === 1 ? '1 leaderboard score' : `${changed} leaderboard scores`;
  return `Deleted ${eventCount} and adjusted ${scoreCount}.`;
}

export const actions: Actions = {
  login: async (event) => {
    if (currentSession(event)) redirect(303, '/');
    const form = await event.request.formData();
    const connection = { host: field(form, 'host').trim(), port: field(form, 'port').trim(), tls: field(form, 'tls') };
    const apiKey = field(form, 'apiKey').trim();
    if (!apiKey || /[\x00-\x1f]/.test(apiKey) || Buffer.byteLength(apiKey) > 4000) {
      return fail(400, { connection, error: 'Enter a valid FlameDB API key.' });
    }
    if (connection.tls !== 'on' && connection.tls !== 'off') {
      return fail(400, { connection, error: 'Choose whether to use TLS for the FlameDB connection.' });
    }
    try {
      const { host, port, tls } = connection;
      const id = await connect({ host: endpointHost(host), port: endpointPort(port), tls: tls === 'on' }, apiKey);
      event.cookies.set(sessionCookie, id, {
        path: '/', httpOnly: true, secure: event.url.protocol === 'https:', sameSite: 'strict', maxAge: sessionSeconds
      });
    } catch (error) {
      if (error instanceof InputError) return fail(400, { connection, error: error.message });
      return fail(401, { connection, error: error instanceof LoginError ? error.message : 'Unable to connect to FlameDB.' });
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
    const tag = legacyEntityTag(form);
    const legacy = tag ? ` LEGACY_ENTITY_TAG ${JSON.stringify(tag)}` : '';
    const result = await client.execute<{ delete: DeleteResult }>(
      `DELETE ${metric} FROM ${isoNanoseconds(ns)} TO ${isoNanoseconds(ns + 1n)} SYNC_LEADERBOARD${legacy}`
    );
    return {
      message: result.delete.events ? deletionMessage(result.delete) : 'The event was already gone.',
      unmappedEvents: result.delete.unmapped_events
    };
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
      : {
        ...filters(field(form, 'tag'), field(form, 'match'), field(form, 'from'), field(form, 'to')),
        syncLeaderboard: true, legacyEntityTag: legacyEntityTag(form)
      };
    if (!reset && !('where' in options && (options.where || options.from || options.to))) {
      throw new InputError('Filter the events before requesting a deletion preview.');
    }
    session.preview = undefined;
    const result = await session.client.delete(metric, { ...options, dryRun: true });
    const token = randomUUID();
    session.preview = { metric, options, token, expires: Date.now() + 5 * 60_000 };
    return { preview: { ...result, metric, token, reset } };
  }),
  previewBulk: writer(async (session, form) => {
    session.preview = undefined;
    const mode = field(form, 'matchMode');
    const pattern = field(form, 'pattern').trim();
    if ((mode !== 'glob' && mode !== 'regex') || !pattern || Buffer.byteLength(pattern) > 2048) {
      throw new InputError('Choose a match mode and enter a pattern of up to 2048 bytes.');
    }

    let metrics: string[];
    try {
      metrics = await session.client.matchMetrics(pattern, mode);
    } catch (error) {
      if (error instanceof Error && error.message.startsWith('invalid metric pattern:')) {
        throw new InputError(error.message);
      }
      if (error instanceof Error && error.message === 'unexpected METRICS argument') {
        throw new InputError('The connected FlameDB server needs METRICS MATCH support for bulk resets.');
      }
      throw error;
    }
    if (!metrics.length) throw new InputError('No metrics match this pattern.');

    const entries: MetricCount[] = [];
    for (let offset = 0; offset < metrics.length; offset += 4) {
      const batch = await Promise.all(metrics.slice(offset, offset + 4).map(async (metric) => {
        const { events, leaderboard_entries } = await session.client.delete(metric, { resetMetric: true, dryRun: true });
        return { metric, events, leaderboard_entries };
      }));
      entries.push(...batch);
    }
    const token = randomUUID();
    session.preview = { pattern, metrics, token, expires: Date.now() + 5 * 60_000 };
    return {
      bulkPreview: {
        token, pattern, entries,
        events: entries.reduce((sum, entry) => sum + entry.events, 0),
        leaderboard_entries: entries.reduce((sum, entry) => sum + entry.leaderboard_entries, 0)
      }
    };
  }),
  confirm: writer(async (session, form) => {
    const preview = session.preview;
    if (!preview || preview.expires < Date.now() || field(form, 'token') !== preview.token) {
      throw new InputError('The deletion preview expired. Preview the operation again.');
    }
    const confirmation = field(form, 'confirmation');
    if ('metrics' in preview) {
      if (confirmation !== preview.pattern) throw new InputError('Enter the exact pattern to confirm.');
      session.preview = undefined;
      const bulkReport = { confirmed: 0, unconfirmed: [] as string[], events: 0, leaderboard_entries: 0 };
      for (const metric of preview.metrics) {
        try {
          const result = await session.client.delete(metric, { resetMetric: true });
          bulkReport.confirmed++;
          bulkReport.events += result.events;
          bulkReport.leaderboard_entries += result.leaderboard_entries;
        } catch {
          bulkReport.unconfirmed.push(metric);
        }
      }
      return { bulkReport };
    }
    if (confirmation !== preview.metric) throw new InputError('Enter the exact metric name to confirm.');
    session.preview = undefined;
    const result = await session.client.delete(preview.metric, preview.options);
    if (preview.options.syncLeaderboard) {
      return { message: deletionMessage(result), unmappedEvents: result.unmapped_events };
    }
    return { message: `Deleted ${result.events} events and ${result.leaderboard_entries} leaderboard entries.` };
  })
};
