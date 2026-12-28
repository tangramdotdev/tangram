use ../../util/test.nu *
use ../../util/runner.nu

# The sandbox can read a file by its store ID immediately after its process checks it in.
let servers = runner spawn_without_search
let path = artifact {
	tangram.ts: '
		export default async () => {
			const path = (tg.process.env.TMPDIR ?? "/tmp") + "/header";
			await tg.run({ executable: "/bin/sh", args: ["-ec", `echo hello > "$1"`, "sh", path] });
			const options = { root: true, lock: null, watch: false, deterministic: true };
			const { artifact } = await tg.checkin({ path, options, updates: [] });
			await tg.run({
				executable: "/bin/sh",
				args: ["-ec", `IFS= read -r value < "\${1%/*}/$2"; test "$value" = hello`, "sh", await tg.file("marker"), artifact],
			});
			return true;
		};
	',
}
let output = tg --url $servers.local.url build --remote $path | complete
success $output 'the sandbox should read the checked-in file through its store'
assert equal $output.stdout "true\n"
