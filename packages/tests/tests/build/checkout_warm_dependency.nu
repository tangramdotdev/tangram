use ../../util/test.nu *

# A sandbox can check out a program's declared dependency after the host has checked out its directory.
if $nu.os-info.name != 'linux' {
	skip_test 'this test requires linux'
}

for vfs in [true false] {
	let local = server spawn --config {
		verification: { permissions: { initial: false, final: false } }
		vfs: $vfs
	}
	let module = artifact {
		tangram.ts: '
			export default async function (kind: string) {
				const file = await tg.file("hello\n");
				const program = await tg.file({
					contents: `#!/bin/sh
						set -e
						path="/opt/tangram/store/${file.id}"
						IFS= read -r value < "$path"
						tg checkout "\${path##*/}" >/dev/null
						echo "$value"
					`,
					dependencies: { [file.id]: file },
					executable: true,
				});
				const directory = await tg.directory({ program });
				if (kind === "directory") return directory;
				return tg.command({
					args: ["-ec", `"$DIR/program"`],
					env: { DIR: directory },
					executable: "/bin/sh",
					host: tg.host.current,
				});
			}
		'
	}
	let directory = tg build $module --arg-string directory
	tg checkout $directory | ignore
	let command = tg build $module --arg-string command
	let output = tg run --sandbox $command | complete
	success $output $'checking out the dependency with vfs=($vfs)'
	assert equal $output.stdout "hello\n"
	server stop $local
}
