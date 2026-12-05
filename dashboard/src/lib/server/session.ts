import { randomUUID } from 'node:crypto';
import { env } from 'node:process';
import { FlameDB, type AuthInfo, type DeleteOptions } from '../../../../pkg/typescript/src/index';

export type { DeleteResult } from '../../../../pkg/typescript/src/index';

export const sessionCookie = 'flamedb_session';
export const sessionSeconds = 8 * 60 * 60;

export type Preview = {
  token: string;
  expires: number;
} & ({ metric: string; options: DeleteOptions } | { pattern: string; metrics: string[] });

export type Session = {
  client: FlameDB;
  name: string;
  canWrite: boolean;
  expires: number;
  preview?: Preview;
};

const sessions = new Map<string, Session>();
const maxSessions = 128;

export function connectionLabel() {
  return `${env.FLAMEDB_HOST || '127.0.0.1'}:${env.FLAMEDB_PORT || '7777'}`;
}

export function findSession(id?: string) {
  if (!id) return;
  const session = sessions.get(id);
  if (session && session.expires > Date.now()) return session;
  closeSession(id);
}

export function closeSession(id?: string) {
  if (!id) return;
  sessions.get(id)?.client.disconnect();
  sessions.delete(id);
}

function expireSessions() {
  for (const id of sessions.keys()) findSession(id);
}

setInterval(expireSessions, 60_000).unref();

export class LoginError extends Error {}

export async function connect(apiKey: string) {
  const port = Number(env.FLAMEDB_PORT || '7777');
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new LoginError('The configured FlameDB port is invalid.');
  const client = new FlameDB({
    host: env.FLAMEDB_HOST || '127.0.0.1',
    port,
    apiKey,
    timeout: 20_000,
    pipelineSize: 8,
    readConnections: 2,
    tls: env.FLAMEDB_TLS === 'true'
      ? { ca: env.FLAMEDB_TLS_CA, servername: env.FLAMEDB_TLS_SERVER_NAME }
      : undefined
  });
  try {
    let identity: AuthInfo;
    try {
      identity = await client.authInfo();
    } catch (error) {
      const message = error instanceof Error ? error.message : '';
      if (message.startsWith('Auth failed:')) throw new LoginError('That API key was rejected.');
      if (message.includes('unknown command')) throw new LoginError('This FlameDB server needs dashboard protocol support.');
      throw new LoginError('Unable to connect to the configured FlameDB server.');
    }

    if (!identity.auth_enabled || identity.internal || !identity.read || typeof identity.write !== 'boolean') {
      throw new LoginError('Use a regular FlameDB API key with read permission on a server with authentication enabled.');
    }
    expireSessions();
    if (sessions.size >= maxSessions) throw new LoginError('All dashboard sessions are in use. Try again later.');
    const id = randomUUID();
    sessions.set(id, {
      client,
      name: identity.name || 'FlameDB user',
      canWrite: identity.write,
      expires: Date.now() + sessionSeconds * 1000
    });
    return id;
  } catch (error) {
    client.disconnect();
    throw error;
  }
}
