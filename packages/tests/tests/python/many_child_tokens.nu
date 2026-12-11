use ../../util/test.nu *

# Creating commands that reference a loaded directory succeeds when its entries hold more distinct tokens than fit in a cache. The client's unit tests check that collecting the tokens decodes none of them and derives each object's children once.

def files [count: int] {
    0..<$count | each {|index| { $'f($index)': $'file ($index)' } } | into record
}

let local = server spawn

let directory = tg checkin --no-tokens (artifact (files 2000)) | referent node

let path = artifact {
    'tangram.py': '
        import tangram as tg


        async def default(directory: tg.Directory):
            # Load the directory, so that each entry holds its own token.
            await directory.entries

            # Create commands that reference the entries.
            ids = set()
            for index in range(200):
                template = await tg.template(t"{directory}/f{str(index)}")
                command = await tg.command(
                    args=[template], executable="sh", host=tg.host.current
                )
                ids.add(command.id)
            return len(ids)
    '
}

let output = tg build -A $directory ($path | path join tangram.py) | from json
assert equal $output 200
