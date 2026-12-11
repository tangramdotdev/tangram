use ../../../util/test.nu *

# Creating commands that reference a loaded directory succeeds when its entries hold more distinct tokens than fit in a cache. The client's unit tests check that collecting the tokens decodes none of them and derives each handle's children once.

def files [count: int] {
	0..<$count | each {|index| { $'f($index)': $'file ($index)' } } | into record
}

let local = server spawn

let path = artifact {
	tangram.ts: '
		import directory from "./directory" with { type: "directory" };

		export default async function () {
			// Load the directory, so that each entry holds its own token.
			await directory.entries;

			// Create a command that references each entry.
			let ids = new Set<string>();
			for (let index = 0; index < 200; index++) {
				let command = await tg.command({
					args: [tg`${directory}/f${String(index)}`],
					executable: "sh",
					host: tg.host.current,
				});
				ids.add(command.id);
			}
			return ids.size;
		}
	'
	directory: (files 2000)
}

let output = tg build $path | from json
assert equal $output 200
