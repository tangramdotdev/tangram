use ../../../util/test.nu *

# Duplicate references preserve output paths in either order.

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

let path = artifact {
	tangram.ts: ('
		export default async function () {
			const directory = await tg.directory({ child: tg.file("child") });
			const file = await tg.file("other");
			await tg.Value.store([directory, file]);
			const bare = tg.Directory.withId(directory.id);
			for (const artifacts of [[directory, file, bare], [bare, file, directory]]) {
				const nodes = artifacts.map(artifact => ({ node: artifact.id }));
				const stream = await tg.client.checkout({ nodes });
				const output = await tg.Progress.lastOutput(stream);
				tg.assert(output?.paths.length === 3);
				tg.assert(output.paths[0].endsWith(directory.id));
				tg.assert(output.paths[1].endsWith(file.id));
				tg.assert(output.paths[0] === output.paths[2]);
			}
			return true;
		}
	')
}

assert equal (tg --token $root build $path | from json) true
