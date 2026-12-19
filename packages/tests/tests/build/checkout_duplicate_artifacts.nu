use ../../util/test.nu *

# Duplicate artifacts remain accessible in either order.

let server = server spawn --config {
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
	vfs: false
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			const directory = await tg.directory({});
			await directory.store();
			await tg.build`tg --version`.env({ AUTHORIZED: directory });
			const bare = tg.Directory.withId(directory.id);
			for (const env of [
				{ AUTHORIZED: directory, BARE: bare },
				{ A_BARE: bare, Z_AUTHORIZED: directory },
			]) {
				await tg.build`tg --version`.env(env);
			}
		}
	'
}

let output = tg build $path | complete
success $output "the duplicate artifact should check out successfully"
