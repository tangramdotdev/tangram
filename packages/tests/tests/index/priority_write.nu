use ../../util/test.nu *

# A finished process can be indexed while object writes are still pending.
let local = server spawn --config {
	checkpoints: true,
	indexer: { index_queue: { default: { write_concurrency: 1 } } },
}
let path = artifact { tangram.ts: 'export default () => 42;' }
let module = tg checkin $path | referent node
tg index

# Block the default queue's only writer on the file.
let hold = checkpoint watch index.write --params { started_process: false, finished_process: false, destroyed_sandbox: false }
let file = tg put 'tg.file("held")' | referent node
checkpoint wait $hold | ignore

# Only the indexer's checkpoint includes child_process. The runner also writes its own result directly.
let finish = checkpoint watch index.write.finished --params { child_process: false, finished_process: true }
let process = tg build --cached=false --detach --raw $module | from json | get process
checkpoint wait $finish | ignore
checkpoint unwatch $finish
checkpoint unwatch $hold

assert equal (tg wait $process | from json | get output) 42
tg index
assert ((tg object metadata $file | from json | get node.size) > 0)
