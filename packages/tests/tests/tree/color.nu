use ../../util/test.nu *

# Color the icons and titles by object kind and dim the branches and labels.
let local = server spawn
let id = tg put 'tg.directory({ "file": tg.file("hello") })' | referent node
hide-env --ignore-errors NO_COLOR
let colored = with-env { CLICOLOR_FORCE: '1' } { tg tree --pretty $id }
assert ($colored =~ '\x1b\[34m▣')
assert ($colored =~ '\x1b\[34mdir_')
assert ($colored =~ '\x1b\[33mmap')
assert ($colored =~ '\x1b\[36mfil_')
assert ($colored =~ '\x1b\[2m└╴')
assert ($colored =~ '\x1b\[2mfile: ')

# Keep the pretty layout when color is disabled.
let uncolored = with-env { NO_COLOR: '1' } { tg tree --pretty $id }
assert equal $uncolored ($colored | ansi strip)

# Default to plain output on a pipe, regardless of color.
let plain = tg tree $id
assert equal $plain (tg tree --plain $id)
assert equal $plain (with-env { CLICOLOR_FORCE: '1' } { tg tree $id | ansi strip })
assert equal ($plain | lines | first) $id
assert not ($plain | str contains 'file: ')
failure (tg tree --pretty --plain $id | complete)
