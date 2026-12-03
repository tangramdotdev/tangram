use ../../util/test.nu *

# --lock=file rejects a checkout path with the lock extension in any case, whose lockfile path is the checkout path itself on a case-insensitive file system.

let local = server spawn

let artifact = artifact {
	tangram.ts: '
		export default async function () {
			let bar = await tg.file("bar");
			return tg.file({
				contents: "foo",
				dependencies: {
					"bar": {
						node: bar,
						options: {
							id: bar.id,
							tag: "bar"
						}
					}
				}
			})
		}
	'
}
let id = tg build $artifact

for name in ['data.lock' 'data.LOCK'] {
	let path = mktemp --directory | path join $name
	let output = tg checkout --lock=file --dependencies=false $id --path $path | complete
	failure $output $'the checkout to ($name) should not write the lock over the checkout'
	assert ($output.stderr | str contains 'the checkout path has the lock extension')
	assert (not ($path | path exists)) $'the failed checkout should not leave a file at ($name)'
}
