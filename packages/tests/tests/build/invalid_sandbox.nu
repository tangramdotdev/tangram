use ../../util/test.nu *

# A build whose sandbox arg is invalid fails with an error that names the problem.

let local = server spawn

let path = artifact {
	tangram.ts: '
		export default async function () {
			return await tg.build(() => tg.file("Hello, World!"))
				.sandbox({ memory: { min: 2, max: 1 } });
		}
	',
}

let output = tg build $path | complete
failure $output
assert ($output.stderr | str contains 'the resource bounds must satisfy 0 <= min <= max') $output.stderr
