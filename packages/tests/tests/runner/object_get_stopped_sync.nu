use ../../util/test.nu *

# A remote graph remains accessible after the command sync stops.
let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	checkpoints: true, multi_server: true,
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let alice = tg --url $remote.url login --raw --name alice | from json
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url } } },
}

# The modules import each other so they are checked in as a graph.
let path = artifact {
	tangram.ts: 'import { value } from "./value.tg.ts";
export default () => value;
',
	value.tg.ts: 'import "./tangram.ts";
export const value = 42;
',
}
# Watch the sync services stop, before any sync starts.
let stopped_watch = tg --url $remote.url --token $root_token checkpoint watch sync.service.stopped | from json | get watch
let output = tg --url $local.url build --remote --cached=false --detach $path | complete
success $output "the build should start"
let process = $output.stdout | str trim | split row '?' | first
let output = tg --url $local.url wait --remote $process | complete
success $output "the build should finish"

let data = tg --url $local.url process get --remote $process | from json
let graph = $data.command | to json --raw | parse --regex '(?<id>gph_[0-9a-z]+)' | get id.0

tg --url $remote.url --token $root_token checkpoint wait --timeout 30s sync.service.stopped $stopped_watch | ignore
tg --url $remote.url --token $root_token checkpoint unwatch sync.service.stopped $stopped_watch
let output = timeout 30s tg --url $local.url object get --remote --bytes $graph | complete
success $output
