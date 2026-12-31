use ../../util/test.nu *

# A remote process's children stream uses runner notifications and preserves pagination and locations.

let root_token = random chars
let remote = server spawn --name remote --config {
	checkpoints: true,
	authentication: { root: { token: $root_token } },
	indexer: { archive_queue: { durable: true }, index_queue: { default: { durable: true }, priority: { durable: true } } },
	roles: [api indexer scheduler],
	scheduler: { durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	checkpoints: true,
	process: { children: { wakeup_interval: 3600.0 }, status_wakeup_interval: 3600.0 },
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: default, token: $created.token.string },
}
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $root_token, url: $remote.url } } },
}
let path = artifact {
	tangram.ts: '
		export default async function () {
			await tg.build(a);
			await tg.build(b);
			await tg.build(c);
		}
		export function a() { return "a"; }
		export function b() { return "b"; }
		export function c() { return "c"; }
	',
}
let finish_watch = tg --url $runner.url checkpoint watch runner.process.finish | from json | get watch
let process = tg --url $local.url build --remote --detach $path | referent node
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore

# Hold control reads on the remote so children can only arrive from runner state.
let response_watch = tg --url $remote.url --token $root_token checkpoint watch process.control.response.publish --params '{"kind":"get_children"}' | from json | get watch
let socket = $runner.url | str replace 'http+unix://' '' | url decode | path expand
let stream_job = job spawn {
	let job_id = job id
	let query = { location: 'remote(hint)', size: 1 } | url build-query
	http get --raw --headers { Accept: 'text/event-stream' } --max-time 60sec --unix-socket $socket $'http://localhost/processes/($process)/children?($query)'
	| lines
	| where { ($in starts-with 'data: ') or $in == 'event: end' }
	| each { $in | job send --tag $job_id 0 }
	| ignore
}
let first_chunk = job recv --tag $stream_job --timeout 10sec | str substring 6.. | from json
let snapshot = timeout 10s tg --url $runner.url process children --all-columns --remote $process | from json
assert equal ($snapshot | length) 1
assert ($snapshot.0.location | str starts-with 'remote') "the child must keep its remote location"

tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 0
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 1
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore

let second_chunk = job recv --tag $stream_job --timeout 10sec | str substring 6.. | from json
let third_chunk = job recv --tag $stream_job --timeout 10sec | str substring 6.. | from json
let chunks = [$first_chunk $second_chunk $third_chunk]
assert equal ($chunks | get position) [0 1 2]
let listed = $chunks | get data | flatten | each { get process.node }
assert equal ($listed | length) 3
assert equal ($snapshot.0.id) $listed.0
let middle = timeout 10s tg --url $runner.url process children --all-columns --remote --length 1 --position 1 $process | from json
assert equal ($middle.0.id) $listed.1
let tail = timeout 10s tg --url $runner.url process children --all-columns --remote --position=end.-2 --size 1 $process | from json
assert equal ($tail | each { get id }) ($listed | skip 1)
let empty = timeout 10s tg --url $runner.url process children --all-columns --remote --length 0 $process | from json
assert equal $empty []

tg --url $remote.url --token $root_token checkpoint unwatch process.control.response.publish $response_watch
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 2
tg --url $runner.url checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore
let params = { id: $process } | to json --raw
let remote_finish_watch = tg --url $remote.url --token $root_token checkpoint watch process.control.finish --params $params | from json | get watch
tg --url $runner.url checkpoint continue runner.process.finish $finish_watch 3
tg --url $runner.url checkpoint unwatch runner.process.finish $finish_watch
tg --url $remote.url --token $root_token checkpoint wait --timeout 30s process.control.finish $remote_finish_watch | ignore
assert equal (job recv --tag $stream_job --timeout 10sec) 'event: end' "the attached children stream must end before remote completion is published"
tg --url $remote.url --token $root_token checkpoint unwatch process.control.finish $remote_finish_watch
let output = timeout 30s tg --url $local.url wait $process | complete
success $output

# The listed children are in spawn order.
let outputs = $listed | each { |child| tg --url $local.url wait $child | from json | get output }
assert equal $outputs [a b c]
