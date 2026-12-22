use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search
$env.TANGRAM_URL = $servers.local.url

# Read the import in the child while the parent only uses the module.
let path = artifact {
	tangram.ts: 'import file from "./hello.txt" with { type: "file" };
export const child = () => file.text();
export default () => tg.build(child);',
	hello.txt: 'hello',
}
cd $path
assert equal (tg build --remote . | str trim) '"hello"'
