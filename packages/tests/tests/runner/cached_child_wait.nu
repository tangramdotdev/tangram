use ../../util/test.nu *
use ../../util/runner.nu

let servers = runner spawn_without_search
$env.TANGRAM_URL = $servers.local.url

# Reuse a child that finished on this runner before the parent started.
let path = artifact {
	tangram.ts: 'export const child = () => 1;
export default () => tg.build(child).cached(true);',
}
cd $path
assert equal (tg build --remote .#child | str trim) '1'
tg --url $servers.remote.url --token $servers.root_token index
assert equal (tg build --remote . | str trim) '1'
