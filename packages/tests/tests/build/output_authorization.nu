use ../../util/test.nu *

# A printed reference grants no permissions to another user.

let local = server spawn --config {
	authentication: { users: { providers: { insecure: true } } }
}
let alice = tg login --verbose --name alice | from json
let bob = tg login --verbose --name bob | from json
let path = artifact {
	tangram.ts: 'export default () => tg.file("Hello, World!");'
}
tg --token $alice.token build $path | ignore
let output = tg --token $alice.token build $path | str trim
assert equal (tg --token $alice.token read $output) 'Hello, World!'
failure (tg --token $bob.token read $output | complete) 'another user cannot read the printed output'

# The JavaScript client prints the same file ID for a child build.
let wrapper = artifact {
	tangram.ts: '
		export default async () => {
			await tg.build(child);
			const file = await tg.build(child);
			return tg.Value.print(file, { color: true });
		};
		export const child = () => tg.file("Hello, World!");
	'
}
let printed = tg --token $alice.token build $wrapper | from json
assert ($printed | str starts-with $'(char --integer 27)[94mfil_')
let reference = $printed | ansi strip
assert equal $reference ($output | referent node)
failure (tg --token $bob.token read $reference | complete) 'another user cannot read the child output'
