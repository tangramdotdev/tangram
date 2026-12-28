use ../../util/test.nu *

# A process does not finish before the permissions that it gained are readable by the other servers of the instance.
let local = server spawn --config {
	cache: { kind: lmdb }
	checkpoints: true
	verification: { permissions: { cache: { enabled: true, near_cache_capacity: 0 } } }
}
let path = artifact {
	tangram.ts: 'export default () => tg.file("hello");'
}
let file = tg put 'tg.file("hello")' | referent node

# Hold the write of the process's permission on its output.
let finish = checkpoint watch runner.process.finish
let write = checkpoint watch verification.cache.write --params { resource: $file }
let process = tg build --detach --raw $path | from json | get process | referent node
let hit = checkpoint wait $write
assert equal $hit.params.principal $process

# Let the process reach its finish while the write is held.
checkpoint wait $finish | ignore
checkpoint unwatch $finish
assert equal (tg process status --timeout 0 $process | from json | get status) [started] 'the process should not finish while its permission is unwritten'

# The process finishes once the write is released.
checkpoint unwatch $write
let output = timeout 30s tg wait $process | from json
assert equal $output.exit 0
assert equal $output.output.value $file
