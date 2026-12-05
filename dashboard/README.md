# FlameDB Dashboard

The Bun and SvelteKit dashboard manages event data and all-time leaderboards on the FlameDB instance or cluster selected at sign-in. It requires a FlameDB build with `AUTH_INFO`, `BOARDS`, `SET_EVENT`, and `DELETE … RESET` support.

## Run locally

Start FlameDB with authentication enabled and a regular API key with `read` or `read, write` permissions.

```sh
cd dashboard
bun install --frozen-lockfile
bun run dev
```

For production, run `bun run build` then `bun run start`. The built app listens on port 3000 by default.

## FlameDB server address

Enter the hostname or IP, TCP port, encryption mode, and API key on the sign-in screen. The fields start empty for each new sign-in. Select **TLS** when the FlameDB server uses TLS or **No TLS** for an unencrypted connection. The session uses the selected server for all reads and writes. Sign out to connect to another instance.

Run the dashboard where access to the login is restricted to trusted users, such as a VPN. The hostname or IP must be reachable from the dashboard process. Loopback, LAN, and VPN addresses such as Tailscale IPs are accepted. For FlameDB on a Docker Desktop host, enter `host.docker.internal` and make sure FlameDB listens on an address the container can reach.

Set `ORIGIN` to the dashboard address you open in the browser, including the scheme and non-default port. Copy [`.env.example`](.env.example) to `dashboard/.env` for local configuration.

## Docker

From the repository root, build and run the dashboard. The example uses a Docker network where the FlameDB container is accessible as `flamedb`. Enter that hostname and the FlameDB TCP port when signing in.

```sh
docker build -f dashboard/Dockerfile -t flamedb-dashboard:local .
docker run --rm --network flamedb -p 127.0.0.1:3000:3000 \
  -e ORIGIN=http://localhost:3000 \
  flamedb-dashboard:local
```

Releases publish a companion image to `ghcr.io/bypixeltv/flamedb-dashboard`. The dashboard and server use corresponding version tags. The `latest` tag tracks stable releases and `dev` tracks builds from `master`.

| Variable | Purpose | Default |
|---|---|---|
| `FLAMEDB_TLS_CA` | Optional trusted CA certificate in PEM format for TLS connections | Default trust store |
| `ORIGIN` | Browser-facing origin, such as `https://dashboard.example.com` behind a reverse proxy | Inferred from the request |
| `HOST`, `PORT` | Dashboard bind address and HTTP port | `0.0.0.0`, `3000` |

When using an HTTPS reverse proxy, set `ORIGIN` to its browser-facing HTTPS address. API keys stay in the dashboard process after sign-in and the browser receives an HTTP-only session cookie. Sessions expire after eight hours or on restart. Run one dashboard replica or route each session consistently to the same replica. The dashboard accepts user keys with read permission and rejects internal keys and servers with authentication disabled.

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
