use ../../util/test.nu *
use ../../util/runner.nu

# A process must be able to pass on the output of a cached child that ran elsewhere, whose outcome the remote supplies, without reading the output first, when permission searches are disabled on both the remote and the runner.

let servers = runner spawn_without_search
$env.TANGRAM_URL = $servers.local.url

let path = artifact {
	tangram.ts: '
		import source from "./source" with { type: "directory" };
		export default async () => {
			const child = await tg.spawn(wrap).sandbox().cached(true);
			const process = new tg.Process<tg.Directory>({ id: child.id, stderr: child.stderr, stdin: child.stdin, stdout: child.stdout });
			const directory = await process.output();
			return tg.build({
				executable: "/bin/sh",
				host: tg.host.current,
				args: ["-c", tg`: < ${directory}/nested/output`],
			}).sandbox(true);
		};
		export const prepare = async () => {
			await tg.build(wrap);
			return null;
		};
		export const wrap = async () => {
			return tg.directory({ "nested/output": await source.get("input") });
		};
	',
	source: { input: "hello" },
}
let id = tg checkin $path | referent node

# Run the child locally and push it, so that the runner has never seen it.
let prepare = tg build --detach $'($id)#prepare' | referent node
tg wait $prepare | ignore
tg index
let child = tg process children $prepare | from json | get 0.id
tg push --process-output-objects $child
tg push $id
tg --url $servers.remote.url --token $servers.root_token index

# The parent takes the child from the cache, and its consumer opens the nested file.
let process = tg build --detach --remote $id | referent node
let result = timeout 30s tg wait --remote $process | complete
success $result 'the build should finish'
let exit = $result.stdout | from json | get exit
assert equal $exit 0 $'the consumer should open the nested file: ($result.stdout)'
let children = tg --url $servers.remote.url --token $servers.root_token process children $process | from json | get id
assert ($child in $children) 'the parent should use the cached child'
