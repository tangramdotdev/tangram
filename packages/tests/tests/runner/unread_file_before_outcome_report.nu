use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search --cloud --checkpoints
$env.TANGRAM_URL = $servers.local.url

let path = artifact {
	tangram.ts: 'import source from "./source" with { type: "directory" };
export default async () => {
	const directory = await tg.build(wrap);
	return tg.build({
		executable: "/bin/sh",
		host: tg.host.current,
		args: ["-c", tg`: < ${directory}/nested/output`],
	}).sandbox(true);
};
export async function wrap() {
	return tg.directory({ "nested/output": await source.get("input") });
}',
	source: { input: "hello" },
}

# Hold wrap's finish on the API until the runner starts pushing both commands.
let finish = checkpoint watch process.control.finish --url $servers.remote.url --token $servers.root_token
let commands = checkpoint watch runner.process.command.sync.started --url $servers.runner.url --count
let pushed = checkpoint watch runner.process.command.sync.finished --url $servers.runner.url --count
let process = tg build --detach --remote $path | referent node
checkpoint wait $finish | ignore
checkpoint wait $commands --count 2 | ignore
checkpoint unwatch $finish
checkpoint unwatch $commands

# The shell must open the file and the runner must finish both command pushes.
let result = timeout 30s tg wait --remote $process | complete
success $result 'the shell should be able to open the file returned by wrap'
assert equal ($result.stdout | from json | get exit) 0
checkpoint wait $pushed --count 2 | ignore
checkpoint unwatch $pushed
