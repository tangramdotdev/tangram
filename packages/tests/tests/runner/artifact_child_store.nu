use ../../util/test.nu *
use ../../util/runner.nu

# Reading a directory gives the sandbox access to its artifact children through the store.
let servers = runner spawn_without_search
let path = artifact {
	tangram.ts: '
		export default async () => {
			const source = await tg.build(make);
			const child = await source.get("nested");
			await tg.run({
				executable: "/bin/sh",
				args: ["-ec", `IFS= read -r value < "\${1%/*}/$2/file"; test "$value" = hello`, "sh", await tg.file("marker"), child.id],
			});
			return true;
		};
		export const make = () => tg.directory({ "nested/file": "hello\n" });
	',
}
let output = tg --url $servers.local.url build --remote $path | complete
success $output 'the sandbox should read the child by ID'
assert equal $output.stdout "true\n"
