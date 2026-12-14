use ../../util/test.nu *

# A process can check out a new file that depends on a directory inside the store path of a public cached remote output, when the remote authorizes the output only through the token that it returned with the cache hit.

if $nu.os-info.name != 'linux' {
	return
}

let root_token = random chars

# Spawn a remote whose permission searches never succeed, and its runner.
let search = { ancestor: { max_edges: 0, max_nodes: 0 }, descendant: { max_edges: 0, max_nodes: 0 } }
let remote = server spawn --cloud --name remote --config {
	authentication: { root: { token: $root_token }, users: { providers: { insecure: true } } },
	roles: [api indexer scheduler],
	verification: { permissions: { final: $search, initial: $search } },
}
let created = tg --url $remote.url --token $root_token runner create | from json
let runner = server spawn --name runner --config {
	remotes: { default: { token: $created.token.token, url: $remote.url } },
	roles: [api indexer runner],
	runner: { id: $created.data.id, remote: "default", token: $created.token.token },
}
let alice = tg --url $remote.url login --verbose --name alice | from json

# Each function passes the cached child's output to a process, which reads a library inside its store path, gets the library's directory with tokens, makes a new file that depends on the directory, and checks the file out. The first gets the directory from the containing root with the tokens of the library's check in, as tgld does, and the second checks the directory in.
let path = artifact {
	tangram.ts: '
		export const child = () => tg.directory({ lib: tg.directory({ "libfoo.a": tg.file("static"), "libfoo.so.1": tg.file("foo") }) });

		const link = async (directory: string) => {
			const output = tg.Directory.expect(await tg.build(child).cached(true));
			return tg.build`
				read -r contents < "$OUTPUT/lib/libfoo.so.1"
				[ "$contents" = foo ] || exit 1
				${directory}
				file=$(tg put "tg.file({ \\"contents\\": tg.blob(\\"bar\\"), \\"dependencies\\": { \\"\${directory%%\\?*}\\": { \\"node\\": $directory, \\"options\\": { \\"name\\": \\"tgld-library-path\\" } } } })")
				tg checkout "$file" && tg checkout --dependencies=false --force "$file" --path "$PWD/checkout"
			`.env({ OUTPUT: output });
		};

		export const root = () => link(`
			library=$(tg checkin "$OUTPUT/lib/libfoo.so.1")
			root=
			tokens=
			IFS="&"
			for parameter in \${library#*\\?}; do
				case "$parameter" in
					id=*) root=\${parameter#id=} ;;
					tokens*) tokens="\${tokens:+\$tokens&}$parameter" ;;
				esac
			done
			unset IFS
			printed=$(tg get "$root?$tokens" --tokens)
			directory=\${printed#*\\"lib\\":}
			directory=\${directory%%[,\\}]*}
		`);

		export const directory = () => link(`
			reference=$(tg checkin "$OUTPUT/lib")
			tokens=
			IFS="&"
			for parameter in \${reference#*\\?}; do
				case "$parameter" in
					tokens*) tokens="\${tokens:+\$tokens&}$parameter" ;;
				esac
			done
			unset IFS
			directory="\${reference%%\\?*}?$tokens"
		`);
	'
}

# Build the child publicly on the runner as alice.
let builder = server spawn --name builder --config {
	remotes: { default: { token: $alice.token, url: $remote.url } },
}
tg --url $builder.url build --remote --public --user $alice.user.id $'($path)#child' | ignore
tg --url $remote.url --token $root_token index

# Build each function on a fresh anonymous local server whose default remote is trusted and whose sandboxes read artifacts through the VFS.
for export in [root directory] {
	let local = server spawn --name $'local_($export)' --config {
		remotes: { default: { trusted: true, url: $remote.url } },
		vfs: true,
	}
	let output = tg --url $local.url build $'($path)#($export)' | complete
	success $output $'the process should check out the file through the ($export)'
}
