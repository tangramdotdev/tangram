use ../../util/test.nu *

# A scheduled child is readable as soon as its link is indexed. If a cache lookup raced the spawn, the link can arrive first and the read must wait for indexing.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

let root_token = random chars

# Give the runner one CPU so that the first child borrows it and the second waits in the scheduler.
let remote = server spawn --name remote --config {
	advanced: { checkpoints: true },
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	indexer: { archive_queue: { durable: true }, index_queue: { durable: true } },
	roles: [api indexer scheduler],
	scheduler: { default_cpu: 1, default_memory: 1_073_741_824, durable: true },
}
let created = tg --url $remote.url --token $root_token runner create | from json

let runner = server spawn --name runner --config {
	advanced: { checkpoints: true },
	remotes: { default: { token: $created.token.token, trusted: true, url: $remote.url } },
	roles: [api indexer runner],
	scheduler: { default_cpu: 1, default_memory: 1_073_741_824 },
	runner: { cpus: 1, overcommit: { cpu: 1 }, id: $created.data.id, remote: default, token: $created.token.token },
}

for candidate in [false true] {
	let cache = if $candidate { '' } else { '.cached(false)' }
	let path = artifact {
		tangram.ts: ('
			export default async function () {
				const [a, b] = await Promise.all([
					tg.build(first).sandbox()CACHE,
					tg.build(second).sandbox()CACHE,
				]);
				return a + b;
			}
			export function first() { return 20; }
			export function second() { return 22; }
		' | str replace --all CACHE $cache),
	}
	let id = checkin push $remote $path --token $root_token
	let start = checkpoint watch runner.process.start --url $runner.url
	let build = job spawn {
		let job_id = job id
		let output = tg --url $remote.url --token $root_token build $id | complete
		$output | job send --tag $job_id 0
	}

	# Index the parent, hold the scheduler's write, and let the child link reach the index before the attach.
	checkpoint wait $start | ignore
	tg --url $remote.url --token $root_token index
	let write = checkpoint watch index.write --params { child_process: false } --url $remote.url --token $root_token
	let link = checkpoint watch index.write.finished --params { child_process: true, started_process: false } --url $remote.url --token $root_token
	let child = checkpoint watch process.spawn.child.add --url $remote.url --token $root_token
	let attach = checkpoint watch process.attach.start --url $remote.url --token $root_token
	checkpoint continue $start
	checkpoint wait $start --after 0 | ignore
	let process = checkpoint wait $child | get params.child
	checkpoint unwatch $child
	checkpoint wait $link | ignore
	checkpoint unwatch $link
	checkpoint wait $attach | ignore

	# The scheduled child can answer immediately unless the link and the queued data were written separately.
	let wait = checkpoint watch process.get.index.incomplete --params { process: $process } --url $remote.url --token $root_token
	let read = job spawn {
		let job_id = job id
		let output = tg --url $remote.url --token $root_token process get --local --no-tokens $process | complete
		$output | job send --tag $job_id 0
	}
	checkpoint unwatch $attach
	if $candidate {
		checkpoint wait $wait | ignore
		checkpoint unwatch $write
	}
	checkpoint unwatch $wait
	let output = job recv --tag $read --timeout 30sec
	success $output
	assert equal ($output.stdout | from json | get status) queued
	if not $candidate {
		checkpoint unwatch $write
	}

	# Give the queued child the CPU and verify that both children completed.
	tg --url $remote.url --token $root_token index
	checkpoint unwatch $start
	let result = job recv --tag $build --timeout 30sec
	success $result
	assert equal ($result.stdout | str trim) '42'
}
