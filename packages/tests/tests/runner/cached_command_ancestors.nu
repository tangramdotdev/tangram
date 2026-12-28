use ../../util/test.nu *
use ../../util/runner.nu

# Start the local command while looking for a cached process on the remote.
let servers = runner spawn_without_search --cloud --checkpoints --runner-config {
	process: { spawn: { create_delay: 0 } },
}
$env.TANGRAM_URL = $servers.local.url
let path = artifact {
	tangram.ts: 'import source from "./src" with { type: "directory" };
export default async () => {
	const directory = await tg.directory({ subdir: source });
	return tg.build(wrap, directory);
};
export async function wrap(directory: tg.Directory) {
	return tg.directory({ "nested/output": await directory.get("subdir/input") });
}',
	src: { input: "hello" },
}

# Each parent passes the same directory without reading the file. The second
# parent can reuse wrap's result while its command upload is still pending.
let pushed = checkpoint watch runner.process.command.sync.finished --url $servers.runner.url --count
for i in 1..2 {
	let process = tg build --detach --remote $path --arg-string ($i | into string) | referent node
	let result = timeout 15s tg wait --remote $process | complete
	success $result 'the build should complete'
	assert equal ($result.stdout | from json | get exit) 0
	tg --url $servers.remote.url --token $servers.root_token index
	checkpoint wait $pushed --count $i --timeout 10sec | ignore
}
checkpoint unwatch $pushed
