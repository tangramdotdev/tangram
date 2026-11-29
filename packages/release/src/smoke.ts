import * as path from "node:path";
import * as file from "./file.ts";
import * as source from "./source.ts";
import * as stage from "./stage.ts";
import {
	architecture,
	imageName,
	isGnu,
	isMusl,
	type Target,
	tarballName,
} from "./target.ts";
import { info } from "./task.ts";
import * as tg from "./tg.ts";

/** Smoke test a Linux target's packaged artifacts in sandboxed builds: its tarball, its packages from the repositories in release/, and the container image of a GNU Linux target. */
export const smoke = async (
	target: Target,
	version: string,
	options: { retry: boolean },
) => {
	await stage.validated(target);
	const arch = architecture(target);
	const paths: Record<string, string> = isGnu(target)
		? {
				apt: "release/apt",
				image: path.join("release/image", imageName(version, arch)),
				rpm: "release/rpm",
			}
		: isMusl(target)
			? { apk: path.join("release/apk", arch) }
			: {};
	paths.tarball = path.join(stage.directory, tarballName(target));
	const artifacts: Record<string, tg.Artifact> = {};
	for (const [key, artifactPath] of Object.entries(paths)) {
		if (!(await file.exists(artifactPath))) {
			throw new Error(`expected a packaged artifact at ${artifactPath}`);
		}
		artifacts[key] = await tg.checkin(path.resolve(artifactPath));
	}
	await tg.build(source.builds, "test", { ...artifacts, target }, options);
	info(`tested ${target}`);
};
