use ../../util/test.nu *

# Pulling a process with its logs must not let a node-only reader obtain a live log. Sync omits live logs, and the process is kept running so its log cannot be transferred as a finished object.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
}

let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}

let alice = tg --url $remote.url login --raw --name alice | from json
let eve = tg --url $remote.url login --raw --name eve | from json

# Alice runs a long-running process on the remote whose stdout holds a secret. While it runs the log stays live (data.log is null).
let path = artifact { tangram.ts: 'export default async function () { console.log("alicesecret"); await tg.sleep(60); }' }
let alice_local = server spawn --name alice-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $alice.token } } },
}
let process = tg --url $alice_local.url run --network=true --detach --remote $path | referent node
timeout 30s tg --url $remote.url --token $alice.token process log --no-timeout --length 12 $process | ignore

# Sanity: the log is live and Alice can read her secret.
let alice_log = tg --url $remote.url --token $alice.token process log $process | complete
assert ($alice_log.stdout | str contains "alicesecret") "Alice should read her own live log."

# Alice grants Eve only the process subtree (node read), not the log.
tg --url $remote.url --token $alice.token grant $eve.user.id process_subtree $process | ignore

# Eve has her own server that talks to the remote as Eve.
let eve_local = server spawn --name eve-local --config {
	remotes: { entries: { default: { url: $remote.url, token: $eve.token } } },
}

# Eve pulls the process with its logs. The remote must not transfer the log she cannot read.
tg --url $eve_local.url pull $process --process-log-objects | complete

# Eve must not be able to read Alice's private live log content on her own server.
let eve_log = tg --url $eve_local.url process log $process | complete
assert (not ($eve_log.stdout | str contains "alicesecret")) "Eve must not read Alice's private live log content through the pull."
