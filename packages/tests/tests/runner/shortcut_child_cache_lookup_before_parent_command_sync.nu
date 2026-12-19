use ../../util/test.nu *

# A shortcut child's cache lookup on the remote must succeed while its parent's command sync is pending.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let root_token = random chars

# Spawn the remote and create the runner.
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner_config = {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { cpus: 3, id: $created.data.id, remote: default, token: $created.token.token },
}
let runner = server spawn --name runner --config $runner_config

let path = artifact {
	tangram.ts: '
		export async function first() {
			return await tg.build(parent, "first").sandbox();
		}

		export async function second() {
			return await tg.build(parent, "second").sandbox();
		}

		export async function parent(name: string) {
			return await tg.build(child).cached(name === "second").sandbox();
		}

		export function child() {
			return 42;
		}
	',
}

# Build the child once so the remote can reuse it.
let id = checkin push $remote $path --token $root_token
let output = timeout 60s tg --url $remote.url --token $root_token build $"($id)#first" | complete
success $output "the first build should succeed"
assert equal ($output.stdout | str trim) '42'

# Wait for the cache entries to be indexed before stopping the runner.
tg --url $runner.url index
tg --url $remote.url --token $root_token index

# Replace the runner so the child is only cached on the remote.
server stop $runner
let runner = server spawn --name runner-fresh --config $runner_config

# Hold the parent's command sync while Start proceeds independently, and watch the parent finish.
let sync_watch = tg --url $runner.url checkpoint watch runner.process.command.sync.started | from json | get watch
let finished_watch = tg --url $runner.url checkpoint watch runner.process.finished | from json | get watch
let spawned = tg --url $remote.url --token $root_token build --detach --verbose $"($id)#second" | from json
let grandparent = $spawned.process | split row '?' | first
success (tg --url $runner.url checkpoint wait --timeout 60s runner.process.command.sync.started $sync_watch | complete) "the parent should reach its command sync"

# Keep the parent's command sync pending until the parent finishes, which requires the child's cache lookup to succeed.
success (tg --url $runner.url checkpoint wait --timeout 60s runner.process.finished $finished_watch | complete) "the parent should finish while its command sync is pending"
tg --url $runner.url checkpoint unwatch runner.process.finished $finished_watch

# Release the parent's command sync.
tg --url $runner.url checkpoint continue runner.process.command.sync.started $sync_watch 0
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $sync_watch

let output = timeout 60s tg --url $remote.url --token $root_token wait $grandparent | complete
success $output "the second build should finish"
let outcome = $output.stdout | from json
assert equal $outcome.exit 0 "the second build should succeed"
assert equal $outcome.output 42

# The remote should record the child under the parent.
let parents = tg --url $remote.url --token $root_token process children --no-tokens $grandparent | from json
assert equal ($parents | length) 1
let parent = $parents | get 0.process | split row '?' | first
let children = tg --url $remote.url --token $root_token process children --no-tokens $parent | from json
assert equal ($children | length) 1
assert (($children | get 0 | get -o cached) == true) "the child should be a cache hit"
