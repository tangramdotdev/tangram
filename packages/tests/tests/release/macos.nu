use ../../util/test.nu *
use ../../util/release.nu
use ../../../release/stage.nu

# Packaging the universal macOS app with only one macOS target fails before it packages anything, whether the target is selected or is the only one staged.
let local = server spawn --name local
let path = release fixture
cd $path
let commit = ^git rev-parse HEAD | str trim
let target = 'aarch64-darwin'
mkdir release
'binary' | save release/tangram_aarch64-darwin
^chmod 755 release/tangram_aarch64-darwin
'provider' | save release/libtangram_vfs_provider_aarch64-darwin.a
stage record release $target $commit dir_0

let output = tg run .#release -- --stage package --no-sign --version 0.0.0 --target $target | complete
failure $output
assert ($output.stderr | str contains 'packaging the universal macOS app requires both aarch64-darwin and x86_64-darwin')
assert not ('release/tangram_aarch64-darwin.tar.gz' | path exists)

let output = tg run .#release -- --stage package --no-sign --version 0.0.0 | complete
failure $output
assert ($output.stderr | str contains 'so compile and select x86_64-darwin too')
assert not ('release/tangram_aarch64-darwin.tar.gz' | path exists)
