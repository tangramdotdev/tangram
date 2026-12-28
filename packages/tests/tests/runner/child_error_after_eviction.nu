use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search --cloud --checkpoints --runner-config {
	verification: { permissions: { cache: { near_cache_capacity: 32 } } },
}
$env.TANGRAM_URL = $servers.local.url
# Reading the wide directory fills the near cache before the parent receives the child error.
let path = artifact {
	padding: (0..127 | reduce --fold {} {|i, files| $files | insert ($i | into string) ($i | into string) }),
	tangram.ts: 'import padding from "./padding" with { type: "directory" };
export default () => tg.build(fail);
export async function fail() {
	await padding.get("0");
	throw await tg.error({ message: "child failed", stack: null });
}',
}

let pushed = checkpoint watch runner.process.outcome.sync.finished --url $servers.runner.url --count
let process = tg build --detach --remote $path | referent node
let result = timeout 15s tg wait --remote $process | complete
success $result 'the parent should report its failure'
assert equal ($result.stdout | from json | get exit) 1
checkpoint wait $pushed --count 2 --timeout 8sec | ignore
checkpoint unwatch $pushed
let output = tg process output --remote $process | complete
assert ($output.stderr | str contains 'child failed')
