use ../../util/test.nu *

# Symlink targets remain accessible through chains, duplicate inputs, and reused checkouts.

let server = server spawn --config {
	vfs: false
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			const directory = await tg.directory({ nested: {} });
			const symlink = await tg.symlink({ artifact: directory, path: "nested" });
			const chain = await tg.symlink({ artifact: symlink });
			await chain.store();
			const bare = tg.Symlink.withId(chain.id);
			for (const env of [
				{ A_BARE: bare, INPUT: chain },
				{ INPUT: chain, Z_BARE: bare },
			]) {
				const output = await tg.build`
					tg checkin "\${INPUT%/*}/${directory.id}" > ${tg.output}
				`.env(env).then(tg.File.expect);
				tg.assert((await output.text).trim().split("?")[0] === directory.id);
			}
		}
		export async function intermediate() {
			const directory = await tg.directory({});
			const symlink = await tg.symlink({ artifact: directory });
			const chain = await tg.symlink({ artifact: symlink });
			const output = await tg.build`
				tg checkin "\${INPUT%/*}/${symlink.id}" > ${tg.output}
			`.env({ INPUT: chain }).then(tg.File.expect);
			tg.assert((await output.text).trim().split("?")[0] === symlink.id);
		}
		export async function reuse() {
			const directory = await tg.directory({});
			return tg.command({
				args: ["-ec", `tg checkin "\${INPUT%/*}/${directory.id}"`],
				env: { INPUT: tg.symlink({ artifact: directory }) },
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
		export async function cycle() {
			const graph = await tg.graph({ nodes: [
				{ kind: "symlink", artifact: 1 },
				{ kind: "symlink", artifact: 0 },
			] });
			return tg.command({
				args: ["-ec", "tg --version"],
				env: { CYCLE: tg.symlink({ graph, index: 0, kind: "symlink" }) },
				executable: "/bin/sh",
				host: tg.host.current,
			});
		}
	'
}

let output = tg build $path | complete
success $output "the process should check in symlink targets without looping"

# Check the intermediate symlink on macOS.
if $nu.os-info.name == 'macos' {
	let output = tg build $'($path)#intermediate' | complete
	success $output "the process should check in the intermediate symlink"
}

# Reuse the checkout in a new sandbox as the same principal.
let command = tg build $'($path)#reuse' | str trim
for _ in 1..2 {
	let sandbox = tg sandbox create --no-network | referent node
	let output = tg run $'--sandbox=($sandbox)' $command | complete
	success $output "a reused checkout must resolve the target in each sandbox"
	tg sandbox destroy $sandbox
}

# Checkout must report a filesystem symlink loop without hanging.
let command = tg build $'($path)#cycle' | str trim
let output = timeout 30s tg run --sandbox $command | complete
failure $output
assert ($output.stderr =~ '(?i)too many levels of symbolic links')
