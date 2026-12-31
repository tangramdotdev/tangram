use ../../util/test.nu *

# Stop a server with one running process and a second process waiting for the only CPU.
for durable in [false true] {
	let local = server spawn --config {
		indexer: { archive_queue: { durable: $durable }, index_queue: { default: { durable: $durable }, priority: { durable: $durable } } },
		scheduler: { durable: $durable, defaults: { cpu: 1 } },
		runner: { capacity: { cpus: 1 }, overcommit: { cpu: 1 }, sandbox_pool_size: 0 },
	}
	let path = artifact {
		tangram.ts: '
			export async function running() {
				console.log("ready");
				await tg.sleep(300);
			}
			export function queued() { return "unexpected"; }
		',
	}
	let running = tg build --detach $'($path)#running' | referent node
	success (timeout 30s tg log --no-timeout --length 6 $running | complete)
	let queued = timeout 30s tg build --detach $'($path)#queued' | referent node
	assert equal (tg process get $queued | from json | get status) queued

	# Both cancellations must be stored before the server exits.
	^kill -INT $local.pid
	wait_for_exit --timeout 30sec $local.pid
	let local = server start $local
	for process in [$running $queued] {
		let outcome = timeout 30s tg wait $process | from json
		assert equal $outcome.exit 1
		assert ($outcome.error? | is-not-empty)
	}
	server stop $local
}
