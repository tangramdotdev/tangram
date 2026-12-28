use ../../util/test.nu *

# A sandbox can list a directory from a remote cache hit after the remote's cached permission expires.

if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

# Build the archive on the remote.
let root_token = random chars
let remote = server spawn --name remote --now '2026-01-01T00:00:00Z' --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } }
}
let alice = tg --url $remote.url login --raw --name alice | from json
let module = artifact {
	tangram.ts: '
		export const source = () => tg.directory({ package: { math: { "file.c": tg.file("hello") } } });

		export default async function () {
			const archive = await tg.build(source).cached(true);
			const directory = await archive.get("package").then(tg.Directory.expect);
			const math = await directory.get("math").then(tg.Directory.expect);

			// Read the directory entries without loading the file.
			await math.entries;

			return tg.command({
				args: ["-1", tg`${directory}/math`],
				executable: "/bin/ls",
				host: tg.host.current,
			});
		}
	'
}
let source = tg --url $remote.url --token $alice.token build --detach $'($module)#source' | referent node
tg --url $remote.url --token $alice.token wait $source | ignore
tg --url $remote.url --token $root_token index

# Cache the directory nodes locally and leave the file on the remote.
let local = server spawn --name local --config {
	remotes: { entries: { default: { token: $alice.token, url: $remote.url, trusted: true } } }
	vfs: true
}
let command = tg build $module
tg index --capture
advance_time $remote 2hr

# Run the host's ls in the sandbox to list the nested directory through the virtual store.
let mounts = [/usr /lib /lib64 /bin] | where { path exists } | each {|path| [--mount $'($path | path expand):($path),ro'] } | flatten
let listing = tg run --sandbox ...$mounts $command | complete
success $listing 'the sandbox should list the directory after the remote permission expires'
assert equal $listing.stdout "file.c\n"
