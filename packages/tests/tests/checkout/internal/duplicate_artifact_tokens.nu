use ../../../util/test.nu *

# Duplicate references share their tokens without changing the output paths or authorizing other artifacts.

let root = random chars
let server = server spawn --config {
	authentication: { root: { token: $root } }
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
	vfs: false
}

# Store the artifacts outside the process so it has no direct permissions on them.
def put [root: string, value: string] {
	let artifact = tg --token $root put $value
	{ node: ($artifact | referent node), options: { tokens: { local: ($artifact | referent tokens local) } } } | to json --raw
}
let directory = put $root 'tg.directory({ "child": tg.file("child") })'
let file = put $root 'tg.file("other")'
tg --token $root index

let path = artifact {
	tangram.ts: ('
		export default async function () {
			const directory = tg.Object.withReferent(DIRECTORY);
			const file = tg.Object.withReferent(FILE);
			const bare = tg.Directory.withId(directory.id);
			for (const artifacts of [[directory, file, bare], [bare, file, directory]]) {
				const nodes = artifacts.map(tg.Object.toReferent);
				const stream = await tg.client.checkout({ nodes });
				const output = await tg.Progress.lastOutput(stream);
				tg.assert(output?.paths.length === 3);
				tg.assert(output.paths[0].endsWith(directory.id));
				tg.assert(output.paths[1].endsWith(file.id));
				tg.assert(output.paths[0] === output.paths[2]);
			}
			for (const artifacts of [[bare, bare], [directory, tg.File.withId(file.id)]]) {
				const nodes = artifacts.map(tg.Object.toReferent);
				let denied = false;
				try {
					const stream = await tg.client.checkout({ nodes });
					await tg.Progress.lastOutput(stream);
				} catch {
					denied = true;
				}
				tg.assert(denied);
			}
			return true;
		}
	' | str replace DIRECTORY $directory | str replace FILE $file)
}

assert equal (tg --token $root build $path | from json) true
