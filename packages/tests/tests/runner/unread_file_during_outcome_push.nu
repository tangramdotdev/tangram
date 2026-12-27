use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search --checkpoints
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

# Keep the producer’s upload pending while the shell opens its output.
let outcome = checkpoint watch runner.process.outcome.sync.started --url $servers.runner.url
let process = tg build --detach --remote $path | referent node
let result = timeout 30s tg wait --remote $process | complete
checkpoint unwatch $outcome
success $result 'the build should finish while the upload is paused'
let exit = $result.stdout | from json | get exit
if $exit != 0 {
	let children = tg process children --remote $process | from json
	tg process log --remote $children.1.id | print
}
assert equal $exit 0 'the consumer should open the nested file'
