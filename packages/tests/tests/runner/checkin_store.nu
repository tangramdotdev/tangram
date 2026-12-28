use ../../util/test.nu *
use ../../util/runner.nu

# The sandbox can read a file by its store ID immediately after its process checks it in.
let servers = runner spawn_without_search
let path = artifact {
	tangram.ts: '
		export default async () => {
			await tg.run({ executable: "/bin/sh", args: ["-ec", "echo hello > /tmp/header"] });
			const options = { root: true, lock: null, watch: false, deterministic: true };
			const { artifact } = await tg.checkin({ path: "/tmp/header", options, updates: [] });
			await tg.run({
				executable: "/bin/sh",
				args: ["-ec", `IFS= read -r value < "$1"; test "$value" = hello`, "sh", `/opt/tangram/store/${artifact}`],
			});
			return true;
		};
	',
}
let output = tg --url $servers.local.url build --remote $path | complete
success $output 'the sandbox should read the checked-in file through its store'
assert equal $output.stdout "true\n"
