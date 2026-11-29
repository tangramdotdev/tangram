/** Stand in for the repository's build.tg.ts: the compile command makes an executable that prints the commit in the target directory, with a provider library for a macOS target, and the image is a file that names the executable. */
export const release = (arg: { commit: string; target: string }) => {
	const host = arg.target
		.replace(/-static$/, "")
		.replace("-darwin", "-apple-darwin")
		.replace("-linux-", "-unknown-linux-");
	const provider = arg.target.endsWith("-darwin")
		? `&& echo provider > "$out/libtangram_vfs_provider.a"`
		: "";
	const script = `out="$CARGO_TARGET_DIR/${host}/release" && mkdir -p "$out" && echo "#!/bin/sh" > "$out/tangram" && echo "echo ${arg.commit}" >> "$out/tangram" && chmod +x "$out/tangram" ${provider}`;
	return tg.command({ args: ["-c", script], executable: "/bin/sh" });
};

export const image = async (arg: { host?: string; release: tg.Directory }) => {
	const tangram = await arg.release.get("tangram").then(tg.File.expect);
	return tg.file(`image of ${await tangram.text}`);
};
