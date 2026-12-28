use ../../util/test.nu *
use ../../util/runner.nu

if $nu.os-info.name != "linux" or (which musl-gcc | is-empty) {
	skip_test 'this test requires Linux and musl-gcc'
}
let servers = runner spawn_without_search --cloud --runner-config {
	verification: { permissions: { cache: { capacity: 128 } } },
}
$env.TANGRAM_URL = $servers.local.url
let path = mktemp -d
'#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
int main(void) {
	const char *output = getenv("TANGRAM_OUTPUT");
	char path[1024];
	mkdir(output, 0755);
	for (int i = 0; i < 40; i++) {
		snprintf(path, sizeof(path), "%s/d%05d", output, i);
		if (mkdir(path, 0755)) return 1;
		for (int j = 0; j < 8; j++) {
			snprintf(path, sizeof(path), "%s/d%05d/f%d", output, i, j);
			FILE *file = fopen(path, "w");
			if (!file) return 2;
			fprintf(file, "%d/%d", i, j);
			fclose(file);
		}
	}
	return 0;
}' | save ($path | path join gen.c)
^musl-gcc -O2 -static ($path | path join gen.c) -o ($path | path join gen)
'import gen from "./gen" with { type: "file" };
export default () => tg.build({ executable: gen, host: tg.host.current, args: [] }).sandbox(true).checksum("sha256:any");' | save ($path | path join tangram.ts)
let process = tg build --detach --remote $path | referent node
let result = timeout 20s tg wait --remote $process | complete
success $result 'the build should return'
let outcome = $result.stdout | from json
assert equal $outcome.exit 0 'the checksum should finish after cache eviction'
