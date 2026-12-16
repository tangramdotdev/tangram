export const repositoryRoot = async () => {
	let root = tg.process.cwd;
	while (!(await tg.host.exists(tg.path.join(root, "rust-toolchain.toml")))) {
		const parent = tg.path.parent(root);
		if (!parent || parent === root) {
			throw new Error("run repository scripts from within the repository");
		}
		root = parent;
	}
	return root;
};
