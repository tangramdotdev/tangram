use ../../util/test.nu *

# A process can finish in a started sandbox before the scheduler records it, but the spawn waits for the record.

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
	remotes: { entries: { default: { token: $created.token.string, trusted: true, url: $remote.url } } },
	runner: { id: $created.data.id, remote: "default", token: $created.token.string },
}
let url = $remote.url

let path = artifact {
	tangram.ts: '
		export function hello() {
			return tg.command({
				args: ["-ec", "echo hello"],
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
	',
}
let id = checkin push $remote $path --token $root_token
let command = tg --url $url --token $root_token build $'($id)#hello'
let sandbox = tg --url $url --token $root_token sandbox create --wait | referent node

# Hold the record until the runner finishes the process.
let record = checkpoint watch scheduler.process.record --params { sandbox: $sandbox } --token $root_token --url $url
let finished = checkpoint watch runner.process.finished --url $runner.url
let spawn = job spawn {
	let id = job id
	tg --url $url --token $root_token process spawn --raw $'--sandbox=($sandbox)' $command | complete | job send --tag $id 0
}
checkpoint wait $record | ignore
let process = checkpoint wait $finished | get params.process
assert equal (try { job recv --tag $spawn --timeout 0sec } catch { null }) null 'the spawn should wait for the record'

# The spawn returns the process that ran while the write was held.
checkpoint unwatch $finished
checkpoint unwatch $record
let output = job recv --tag $spawn --timeout 30sec
success $output 'the spawn should finish'
assert equal ($output.stdout | from json | get process) $process
let outcome = timeout 60s tg --url $url --token $root_token wait $process | from json
assert equal $outcome.exit 0 'the process should succeed'
