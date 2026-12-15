use ../../util/test.nu *
use ../../util/vfs.nu

# With no remote, a build must be able to run a script in a cached directory even if only the root was copied.
vfs skip_unless_supported

let path = artifact {
	tangram.ts: '
		export function source() {
			const script = tg.file("#!/bin/sh\necho ok\n", { executable: true });
			return tg.directory({ "src/configure": script });
		}

		export default async function () {
			const root = await tg.build(source);
			const src = await root.get("src");
			await tg.run`${src}/configure`.sandbox(true).stdio("inherit");
		}
	'
}

# Copy only the finished process and its output root to a second local server.
let source = server spawn --name source
let command = $'($path)#source'
let process = tg build --detach --no-tokens $command | referent node
tg wait $process | ignore
let data = tg process get --no-tokens $process | from json
let root = $data.output.node.value | referent node
let local = server spawn --name local --config { vfs: true }
tg process put $process ($data | to json)
tg --url $source.url object get --bytes $root | tg object put --bytes $root | ignore
tg index

# A cache-only build must miss until the regular build restores the missing objects.
let cached = tg build --cached $command | complete
failure $cached
assert ($cached.stderr | str contains 'failed to find a cached process')
let output = tg run $path | complete
success $output
assert equal ($output.stdout | str trim) 'ok'
tg index
assert equal (tg build --cached $command | referent node) $root
