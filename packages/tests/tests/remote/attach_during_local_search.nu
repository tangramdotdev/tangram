use ../../util/test.nu *

# An attach can reach the remote while the local search is paused.
let remote = server spawn --name remote --config { checkpoints: true }
let local = server spawn --name local --config {
	checkpoints: true,
	control: { read_timeout: 60 },
	remotes: { entries: { default: { url: $remote.url } } },
}

def during_search [name: string, params: record, command: list<string>, --hold-attach, --skip-read] {
	let watch = checkpoint watch $name --params $params --url $local.url
	let attach = if $hold_attach { checkpoint watch process.attach.start --url $remote.url }
	let url = $local.url
	let operation = job spawn {
		let id = job id
		timeout 20s tg --url $url ...$command | complete | job send --tag $id 0
	}

	# Let the quick local lookup miss and leave the search paused. The remote can answer before the search reaches its read, so do not wait for that read.
	if not $skip_read {
		checkpoint pass $watch | ignore
	}
	if $hold_attach {
		# Keep the remote from finishing before the local search reaches the checkpoint.
		checkpoint wait $watch --after 0 | ignore
		checkpoint unwatch $attach
	}
	let output = job recv --tag $operation --timeout 30sec
	checkpoint unwatch $watch
	success $output $'the remote should answer ($command | str join " ") during the local search'
	$output.stdout
}

# Attach by ID and observe the process's outcome.
let path = artifact { tangram.ts: 'export default () => "remote";' }
let process = tg --url $remote.url build --detach $path | referent node
tg --url $remote.url wait $process | ignore
tg --url $remote.url index
let attach = artifact {
	tangram.ts: '
		export default async (id: string) => {
			const process = await tg.Process.attach(id);
			return (await process.wait()).exit;
		};
	'
}
let output = during_search --hold-attach process.get.index { process: $process } [run --network=true --arg-string $process $attach]
assert equal ($output | from json) 0

# Find the cache hit without waiting for the local cache lookup.
let output = during_search --skip-read process.spawn.cached.local {} [build --cached $path]
assert equal ($output | from json) remote

# Spawn exactly one process in the existing sandbox.
let sandbox = tg --url $remote.url sandbox create --wait | referent node
let output = during_search sandbox.get.index { sandbox: $sandbox } [run $'--sandbox=($sandbox)' --no-tty --stdin 'null' --executable /bin/sh -- -c 'echo hello']
assert equal $output "hello\n"
tg --url $remote.url index
let processes = tg --url $remote.url sandbox processes --json $sandbox | from json
assert equal ($processes | length) 1
tg --url $remote.url sandbox destroy --wait $sandbox | ignore
