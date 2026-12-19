use ../../util/test.nu *

# Waiting for a child gives the parent access to its output with permission searches disabled.

let local = server spawn --name local --config {
	verification: {
		permissions: {
			final: false
			initial: false
		}
	}
}

let path = artifact {
	tangram.ts: '
		export default async function () {
			const file = tg.File.expect(await tg.build(child));
			return await file.text;
		}

		export function child() {
			return tg.file("hello");
		}
	'
}

let output = tg build $path
snapshot $output '"hello"'
