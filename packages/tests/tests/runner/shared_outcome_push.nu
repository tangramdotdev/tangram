use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search --checkpoints
$env.TANGRAM_URL = $servers.local.url

# Each wrapper reconstructs the same directory beside a new file. Passing
# the directory as a command input would also hand off its permissions.
def count_transfers [servers: record, n: int, text: string] {
	let file = tg put ('tg.file("' + $text + '")') | referent node
	let shared = tg put ('tg.directory({"file": ' + $file + '})') | referent node
	let path = artifact {
		tangram.ts: '
			export default async (n: number, text: string) => {
				const child = await tg.build(make, text);
				const outputs = await Promise.all(Array.from({ length: n }, (_, i) =>
					tg.build(wrap, text, String(i))));
				return tg.directory({ child, ...Object.fromEntries(outputs.map((o, i) => [String(i), o])) });
			};
			export const make = (text: string) => tg.directory({ file: tg.file(text) });
			export const wrap = (text: string, i: string) =>
				tg.directory({ child: tg.directory({ file: tg.file(text) }), sibling: tg.file(i) });
		'
	}
	let input = checkpoint watch sync.get.input.object --url $servers.remote.url --token $servers.root_token --params { id: $shared } --count
	let pushed = checkpoint watch runner.process.outcome.sync.finished --url $servers.runner.url --count
	let result = tg build --remote $path -- ($n | into string) $text | referent node
	checkpoint wait $pushed --count ($n + 2) | ignore
	checkpoint unwatch $pushed
	let count = checkpoint count $input
	checkpoint unwatch $input
	let output = tg --url $servers.remote.url --token $servers.root_token get --depth inf --blobs $result | complete
	success $output 'the remote should have all wrapped outputs'
	assert ($output.stdout | str contains $text)
	$count
}

let one = count_transfers $servers 1 'shared-one'
let many = count_transfers $servers 8 'shared-many'
print $"one wrapper: ($one), eight wrappers: ($many)"
assert ($one > 0 and $many > 0)
assert ($many <= $one) 'additional wrappers must reuse the shared subtree'
