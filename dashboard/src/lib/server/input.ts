import { isIP } from 'node:net';

const maxTimestamp = 9_223_372_036_854_775_807n;
const reservedMetrics = new Set(['idx', 'lb', 'lb-entity', 'card', 'card-count', 'repl-applied', 'repl-outbox']);

export class InputError extends Error {}

export function field(form: FormData, name: string): string {
  const value = form.get(name);
  return typeof value === 'string' ? value : '';
}

export function endpointHost(value: string) {
  if (value.startsWith('[') && value.endsWith(']') && isIP(value.slice(1, -1)) === 6) {
    return value.slice(1, -1);
  }
  const labels = value.replace(/\.$/, '').split('.');
  if (isIP(value) || (value.length <= 253 && labels.every((label) => /^[a-z\d_](?:[a-z\d_-]{0,61}[a-z\d_])?$/i.test(label)))) {
    return value;
  }
  throw new InputError('Enter a hostname or IP address. Enter the port separately.');
}

export function endpointPort(value: string) {
  const port = Number(value);
  if (!/^\d{1,5}$/.test(value) || port < 1 || port > 65535) {
    throw new InputError('Enter a TCP port from 1 to 65535.');
  }
  return port;
}

export function identifier(value: string, label: string) {
  if (!value || /[\s=",\u0000-\u001f]/u.test(value)) throw new InputError(`Enter a valid ${label}.`);
  return value;
}

export function metricName(value: string) {
  if (reservedMetrics.has(value)) throw new InputError('That metric name is reserved.');
  return identifier(value, 'metric name');
}

export function boardName(value: string) {
  if (!value) return '';
  if (value.includes(':')) throw new InputError('Board names cannot contain a colon.');
  return identifier(value, 'board name');
}

export function finiteNumber(value: string) {
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i.test(value) || !Number.isFinite(Number(value))) {
    throw new InputError('Enter a finite number.');
  }
  return Number(value);
}

export function entityName(value: string) {
  if (!value || /[\x00-\x1f]/.test(value)) throw new InputError('Enter an entity ID.');
  return value;
}

export function tagsFromLines(text: string) {
  const result: Record<string, string> = Object.create(null);
  for (const line of text.split(/\r?\n/)) {
    if (!line.trim()) continue;
    const equals = line.indexOf('=');
    if (equals < 1) throw new InputError('Enter tags as key=value, one per line.');
    const key = identifier(line.slice(0, equals).trim(), 'tag key');
    if (key === 'lb' || key.startsWith('lb.') || key === 'ts' || /^(quorum|__replica|__local)$/i.test(key)) {
      throw new InputError(`The tag key "${key}" is reserved for writes.`);
    }
    if (Object.hasOwn(result, key)) throw new InputError(`The tag "${key}" is listed twice.`);
    const value = line.slice(equals + 1);
    if (/[\x00-\x07\x0b\x0e-\x1f]/.test(value)) throw new InputError('Tag values cannot contain control characters.');
    result[key] = value;
  }
  return result;
}

export function filters(key: string, value: string, from: string, to: string) {
  if (!key && value) throw new InputError('Enter a tag key to filter by value.');
  const range = {
    where: key ? { [identifier(key, 'tag key')]: value } : undefined,
    from: utcDate(from),
    to: utcDate(to)
  };
  if (range.from && range.to && range.from >= range.to) throw new InputError('The end date must be after the start date.');
  return range;
}

function utcDate(value: string) {
  if (!value) return undefined;
  if (!/^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2})?)?$/.test(value)) throw new InputError('Enter a valid UTC date.');
  const result = new Date(value.length === 10 ? `${value}T00:00:00Z` : `${value}Z`);
  if (!Number.isFinite(+result) || +result < 0 || BigInt(+result) * 1_000_000n > maxTimestamp ||
      !result.toISOString().startsWith(value)) throw new InputError('Enter a supported UTC date.');
  return result;
}

export function parseTimestamp(value: string) {
  if (!/^\d{1,19}$/.test(value)) throw new InputError('The event timestamp is invalid.');
  const ns = BigInt(value);
  if (ns <= 0n || ns >= maxTimestamp) throw new InputError('The event timestamp is outside the supported range.');
  return ns;
}

export function isoNanoseconds(ns: bigint) {
  const date = new Date(Number(ns / 1_000_000n));
  return date.toISOString().slice(0, -5) + '.' + String(ns % 1_000_000_000n).padStart(9, '0') + 'Z';
}
