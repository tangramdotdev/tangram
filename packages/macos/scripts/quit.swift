import AppKit
import Darwin

func fail(_ message: String) -> Never {
	FileHandle.standardError.write(Data("\(message)\n".utf8))
	exit(1)
}

func runningHelper(at path: String) -> Bool {
	let scope = UInt32(PROC_UID_ONLY)
	let uid = getuid()
	let size = proc_listpids(scope, uid, nil, 0)
	guard size > 0 else {
		fail("failed to list running processes")
	}
	let stride = MemoryLayout<pid_t>.stride
	var pids = [pid_t](repeating: 0, count: 2 * Int(size) / stride)
	let bytes = pids.withUnsafeMutableBytes { buffer in
		proc_listpids(scope, uid, buffer.baseAddress, Int32(buffer.count))
	}
	guard bytes > 0, Int(bytes) < pids.count * stride else {
		fail("failed to get a complete list of running processes")
	}
	var executable = [CChar](repeating: 0, count: 4 * Int(MAXPATHLEN))
	return pids.prefix(Int(bytes) / stride).contains { pid in
		guard pid > 0, proc_pidpath(pid, &executable, UInt32(executable.count)) > 0 else {
			return false
		}
		let executable = executable.withUnsafeBufferPointer { String(cString: $0.baseAddress!) }
		guard executable.hasSuffix("/Contents/Helpers/tangram") else {
			return false
		}
		return URL(fileURLWithPath: executable).resolvingSymlinksInPath().path == path
	}
}

guard CommandLine.arguments.count == 2 else {
	fail("expected the path to the installed app")
}
let app = URL(fileURLWithPath: CommandLine.arguments[1]).resolvingSymlinksInPath()
guard let bundleIdentifier = Bundle(url: app)?.bundleIdentifier else {
	fail("failed to read the bundle identifier for \(app.path)")
}
let running = NSRunningApplication.runningApplications(withBundleIdentifier: bundleIdentifier).filter {
	$0.bundleURL?.resolvingSymlinksInPath().path == app.path
}
for instance in running where !instance.isTerminated {
	guard instance.terminate() || instance.isTerminated else {
		fail("failed to request that \(app.path) quit")
	}
}

// Wait for the app to finish its shutdown and for processes using its bundled helper to exit.
let helper = app.appendingPathComponent("Contents/Helpers/tangram").path
let deadline = ProcessInfo.processInfo.systemUptime + 10
while running.contains(where: { !$0.isTerminated }) || runningHelper(at: helper) {
	guard ProcessInfo.processInfo.systemUptime < deadline else {
		fail("timed out waiting for \(app.path) and its helper to exit")
	}
	RunLoop.current.run(until: Date(timeIntervalSinceNow: 0.1))
}
