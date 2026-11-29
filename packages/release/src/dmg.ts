import * as fs from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import * as file from "./file.ts";
import * as process_ from "./process.ts";
import * as source from "./source.ts";

/** The version of dmgbuild that creates the disk image. */
const dmgbuild = "dmgbuild==1.6.7";

/** Create the drag-to-Applications disk image of the Tangram app, with a note between the app and the Applications link whose icon is an arrow. */
export const create = async (app: string, output: string) => {
	if (path.basename(app) !== "Tangram.app" || !(await file.isDirectory(app))) {
		throw new Error("expected the Tangram.app bundle");
	}
	const assets = path.join(source.root, "packages/macos/dmg");
	const temporary = await fs.mkdtemp(path.join(os.tmpdir(), "tangram-dmg-"));
	try {
		// Use a blank label so the note's icon reads as an arrow between the items.
		const note = path.join(temporary, "\u{2800}.rtf");
		await fs.copyFile(path.join(assets, "install.rtf"), note);
		await process_.exec([
			"swift",
			path.join(source.root, "packages/release/dmg-icon.swift"),
			path.join(assets, "arrow.png"),
			note,
		]);

		// Describe the disk image in a dmgbuild settings file, which is Python, because its JSON format cannot set the label text size. Every value is a string or a number, whose JSON encoding is also a Python literal.
		const appName = path.basename(app);
		const noteName = path.basename(note);
		const literal = (value: string) => JSON.stringify(value);
		const settings = [
			`files = [${literal(path.resolve(app))}, ${literal(note)}]`,
			`format = "UDZO"`,
			`hide_extensions = [${literal(appName)}, ${literal(noteName)}]`,
			`icon_locations = {${literal(appName)}: (157, 170), ${literal(noteName)}: (320, 170), "Applications": (483, 170)}`,
			`icon_size = 128`,
			`symlinks = {"Applications": "/Applications"}`,
			`text_size = 13`,
			`window_rect = ((200, 160), (640, 397))`,
		];
		const settingsPath = path.join(temporary, "settings.py");
		await Bun.write(settingsPath, `${settings.join("\n")}\n`);

		// Build the disk image.
		await process_.exec([
			"uv",
			"tool",
			"run",
			"--from",
			dmgbuild,
			"dmgbuild",
			"--settings",
			settingsPath,
			"--detach-retries",
			"12",
			"Tangram",
			path.resolve(output),
		]);
	} finally {
		await file.remove(temporary);
	}
};
