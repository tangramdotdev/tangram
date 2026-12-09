use ../../util/test.nu *

# The process data stored in the remote index carries each sync token once, on the outer command and output referents, rather than once per output object.

let root_token = random chars
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	verification: { permissions: { initial: false, final: false } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },
	verification: { permissions: { initial: false, final: false } },
}
let alice = tg --url $remote.url login --verbose --name alice | from json
let local = server spawn --name local --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}

# The root process is scheduled and builds a child on the shortcut path, and each returns an array of distinct files, so each process's data holds one object referent per file.
let count = 32
let module = 'export default async () => {
	const files = await tg.build(child);
	files.push(await tg.file("root"));
	return files;
};

export const child = async () => {
	const files = [];
	for (let i = 0; i < COUNT; i++) {
		files.push(await tg.file("file " + i));
	}
	return files;
};
' | str replace 'COUNT' ($count | into string)
let path = artifact { tangram.ts: $module }
let command_watch = tg --url $runner.url checkpoint watch runner.process.command.sync.started | from json | get watch
let watch = tg --url $runner.url checkpoint watch runner.process.outcome.sync.finished | from json | get watch
let referent = tg --url $local.url build --remote --detach $path | str trim
let process = $referent | referent node
success (tg --url $local.url wait $referent | complete) 'the build should finish'
let command_sync = tg --url $runner.url checkpoint wait --timeout 60s runner.process.command.sync.started $command_watch | from json | get params.sync
success (tg --url $runner.url checkpoint wait --timeout 60s runner.process.outcome.sync.finished $watch | complete) 'the runner should push the outcome'
tg --url $runner.url checkpoint unwatch runner.process.command.sync.started $command_watch
tg --url $runner.url checkpoint unwatch runner.process.outcome.sync.finished $watch
tg --url $remote.url --token $root_token index
def is-sync [] { $in | token body | get -o sync | default '' | str starts-with 'syn_' }
def sync-ids [tokens: record] { $tokens | values | flatten | where { is-sync } | each { token body | get sync } | uniq }

# Get the stored processes. Reading a process creates a read token for each output object, so only the sync tokens come from the stored record.
tg --url $remote.url --token $root_token index
let root = tg --url $remote.url --token $root_token process get --local $process | from json
let child = $root.children.0.process | referent node
tg --url $remote.url --token $root_token index
let child = tg --url $remote.url --token $root_token process get --local $child | from json
for data in [$root $child] {
	assert equal $data.status finished

	# The outer output referent carries no sync tokens.
	let outer = sync-ids ($data.output.options.tokens? | default {})
	assert equal ($outer | length) 0 'the outer output referent should carry no sync tokens'

	# Each output object referent carries at most one token, scoped to itself.
	for item in $data.output.node {
		let id = $item.value | referent node
		let tokens = $item.value | referent tokens local
		assert equal ($tokens | length) 1 'each output object referent should carry one token'
		assert equal ($tokens | first | token body | get resource) $id
	}
}
assert equal ($child.output.node | length) $count

# The scheduled root's command referent carries no floating sync tokens, and each command object carries at most one token scoped to itself.
let root_command = sync-ids ($root.command.options.tokens? | default {})
assert equal ($root_command | length) 0 'the outer command referent should carry no floating sync tokens'
assert ($command_sync not-in $root_command) 'the scheduled command referent should not carry an unused command sync token'
