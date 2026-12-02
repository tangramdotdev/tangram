use ../../util/test.nu *

# A cache lookup uses finished runner state when the index is stale and process control has retired.

let local = server spawn --config {
	advanced: { checkpoints: true },
	runner: { process_state_ttl: 0 },
}
let finish_watch = tg checkpoint enable runner.process.finish | from json | get watch
let control_watch = tg checkpoint enable runner.process.control.finished | from json | get watch
let path = artifact { tangram.ts: 'export default () => "done";' }
let first = tg build --detach --verbose $path | from json
let process = $first.process | split row '?' | first
tg checkpoint wait --timeout 30s runner.process.finish $finish_watch | ignore
tg index

let batch_watch = tg checkpoint enable index.write --params '{"finished_process":true}' | from json | get watch
tg checkpoint disable runner.process.finish $finish_watch
tg checkpoint wait --timeout 30s index.write $batch_watch | ignore
tg checkpoint wait --timeout 30s runner.process.control.finished $control_watch | ignore

let output = timeout 10s tg build --detach --verbose $path | complete
success $output "the finished cached process must not require a live control channel"
let second = $output.stdout | from json
assert equal $second.cached true
assert equal ($second.process | split row '?' | first) $process

tg checkpoint disable runner.process.control.finished $control_watch
tg checkpoint disable index.write $batch_watch
success (tg wait $second.process | complete)
