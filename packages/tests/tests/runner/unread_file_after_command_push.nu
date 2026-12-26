use ../../util/test.nu *
use ../../util/runner.nu

# A process must be able to pass on a file that it never read, when the runner has proven more permissions on the file's directory than the remote that supplies the directory, and permission searches are disabled on both the remote and the runner.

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

# Push the package before the build so that every permission on it is already proven.
let id = tg checkin $path | referent node
tg push $id
tg --url $servers.remote.url --token $servers.root_token index

# Keep the producer’s upload pending while the shell opens its output.
let outcome = checkpoint watch runner.process.outcome.sync.started --url $servers.runner.url
let process = tg build --detach --remote $id | referent node
let result = timeout 30s tg wait --remote $process | complete
checkpoint unwatch $outcome
success $result 'the build should finish while the upload is paused'
let exit = $result.stdout | from json | get exit
assert equal $exit 0 'the consumer should open the nested file'
