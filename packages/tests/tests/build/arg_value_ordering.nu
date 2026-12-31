use ../../util/test.nu *

# A build preserves command-line order when `--arg-value` and `--arg-string` are interleaved, and accepts repeated `--arg-value`.

let local = server spawn

let path = artifact {
	tangram.ts: 'export default function (...a: Array<unknown>) { return a.map((v) => JSON.stringify(v)).join(","); }'
}

snapshot (tg build --arg-value '1' --arg-string 'S' $path) '"1,\"S\""'
snapshot (tg build --arg-string 'S' --arg-value '1' $path) '"\"S\",1"'
snapshot (tg build --arg-value '1' --arg-value '2' $path) '"1,2"'
