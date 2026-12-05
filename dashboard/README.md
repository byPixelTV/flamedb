# FlameDB Dashboard

The Bun and SvelteKit dashboard manages event data and all-time leaderboards on one configured FlameDB cluster. It requires a FlameDB build with `AUTH_INFO`, `BOARDS`, `SET_EVENT`, and `DELETE … RESET` support.

## Run locally

Start FlameDB with authentication enabled and a regular API key with `read` or `read, write` permissions. The default destination is `127.0.0.1:7777`.

```sh
cd dashboard
bun install --frozen-lockfile
bun run dev
```

For production, run `bun run build` then `bun run start`. The built app listens on port 3000 by default.

## FlameDB server address

For local use, copy [`.env.example`](.env.example) to `dashboard/.env` and set `FLAMEDB_HOST` to the hostname or IP and `FLAMEDB_PORT` to the FlameDB TCP port. Restart the dashboard after changing the file. The sign-in screen shows the configured endpoint.

For Docker, set those same variables on the dashboard container with `-e FLAMEDB_HOST=… -e FLAMEDB_PORT=…` or with Compose's `environment`. Use the hostname reachable from inside the container. For FlameDB on a Docker Desktop host, use `host.docker.internal` and make sure FlameDB listens on an address the container can reach.

## Docker

From the repository root, build and run the dashboard. The example uses a Docker network where the FlameDB container is accessible as `flamedb`.

```sh
docker build -f dashboard/Dockerfile -t flamedb-dashboard:local .
docker run --rm --network flamedb -p 127.0.0.1:3000:3000 \
  -e FLAMEDB_HOST=flamedb -e FLAMEDB_PORT=7777 -e ORIGIN=http://localhost:3000 \
  flamedb-dashboard:local
```

Releases publish a companion image to `ghcr.io/bypixeltv/flamedb-dashboard`. The dashboard and server use corresponding version tags. The `latest` tag tracks stable releases and `dev` tracks builds from `master`.

| Variable | Purpose | Default |
|---|---|---|
| `FLAMEDB_HOST` | Configured FlameDB hostname or IP address | `127.0.0.1` |
| `FLAMEDB_PORT` | FlameDB TCP port | `7777` |
| `FLAMEDB_TLS` | Set to `true` for a TLS-enabled FlameDB endpoint | `false` |
| `FLAMEDB_TLS_CA` | Optional trusted CA certificate in PEM format for FlameDB TLS | Default trust store |
| `FLAMEDB_TLS_SERVER_NAME` | Optional TLS server name to verify when connecting through another address | FlameDB host |
| `ORIGIN` | Browser-facing origin, such as `https://dashboard.example.com` behind a reverse proxy | Inferred from the request |
| `HOST`, `PORT` | Dashboard bind address and HTTP port | `0.0.0.0`, `3000` |

Use an HTTPS reverse proxy for remote browser access and set `ORIGIN` to the public HTTPS address. API keys stay in the dashboard process and the browser receives an HTTP-only session cookie. Sessions expire after eight hours or on restart. Run one dashboard replica or route each session consistently to the same replica. The dashboard accepts user keys with read permission and rejects internal keys and servers with authentication disabled.

## Data operations

- **Read.** Discover metrics and populated named boards, page through events and scores, and filter events by an exact tag and a UTC time interval.
- **Edit.** Add raw events and edit their values at the original timestamp. Editing a value preserves the original all-time score contribution. Use the Leaderboard tab to set or remove a score on the default or a named board.
- **Delete.** Deleting an individual event or a filtered selection also removes its active contributions from the default and named leaderboards. An absolute score set later supersedes earlier contributions. For older events without recorded targets, enter the tag used for entity IDs in the default leaderboard, such as `player` for CraftAttack player stats. The dashboard reports older events whose board association remains unknown. **Reset metric** previews the removal of all history and all-time entries on every board. Confirm by typing the metric name. Counts reflect the data visible during preview and may change before confirmation. Future writes can recreate the metric.
- **Bulk reset.** In the sidebar, open **Bulk reset** and enter a wildcard such as `craftattack:*` or a Go regular expression such as `craftattack:(kills|deaths)`. Both modes match the entire metric name. The preview lists every target and its counts. Type the pattern to confirm. FlameDB resets only the listed metrics, and the dashboard reports any operations it could not confirm. Bulk discovery requires `METRICS MATCH` support on the connected server.

## Verification

```sh
mkdir -p .compat
go build -o .compat/flamedb-dashboard-test ./cmd/flamedb
cd dashboard
bun run check
bun run build
FLAMEDB_TEST_BINARY="$PWD/../.compat/flamedb-dashboard-test" bun run test:integration
```
