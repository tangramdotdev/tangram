use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search
$env.TANGRAM_URL = $servers.local.url

# Load the module first, then read the file returned by the child in the parent.
let path = artifact {
	tangram.ts: 'import file from "./hello.txt" with { type: "file" };
export const warm = () => 1;
export const child = () => file;
export default async () => (await tg.build(child)).text();',
	hello.txt: 'hello',
}
cd $path
assert equal (tg build --remote .#warm | str trim) '1'
assert equal (tg build --remote . | str trim) '"hello"'
