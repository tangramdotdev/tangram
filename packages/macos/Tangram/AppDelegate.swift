import AppKit
import Darwin
import OSLog
import ServiceManagement
import Sparkle
import SwiftUI

private enum AppError: LocalizedError {
	case failedToStopServer
	case invalidSocketPath

	var errorDescription: String? {
		switch self {
		case .failedToStopServer:
			"failed to stop the server"
		case .invalidSocketPath:
			"invalid socket path"
		}
	}
}

private enum VfsBrokerError: LocalizedError {
	case extensionApprovalCancelled
	case invalidRequest
	case invalidToken
	case extensionApprovalTimedOut(String)
	case mountFailed(String)

	var errorDescription: String? {
		switch self {
		case .extensionApprovalCancelled:
			"fskit extension approval was cancelled"
		case .invalidRequest:
			"invalid request"
		case .invalidToken:
			"invalid token"
		case let .extensionApprovalTimedOut(message):
			"timed out waiting for the fskit extension to be enabled: \(message)"
		case let .mountFailed(message):
			"failed to mount the fskit volume: \(message)"
		}
	}
}

private enum Tab: String, CaseIterable, Identifiable {
	case info = "Info"
	case logs = "Logs"

	var id: Self {
		self
	}
}

private enum Toolbar {
	static let identifier = NSToolbar.Identifier("TangramToolbar")
	static let tabs = NSToolbarItem.Identifier("Tabs")
}

private let fileSystemName = Bundle.main.object(forInfoDictionaryKey: "TangramFileSystemName") as! String
private let logger = Logger(subsystem: "dev.tangram.Tangram", category: "App")

private let appGroupIdentifier: String = {
	guard
		let identifier = Bundle.main.object(forInfoDictionaryKey: "TangramAppGroupIdentifier") as? String,
		!identifier.isEmpty
	else {
		fatalError("missing the TangramAppGroupIdentifier Info.plist key")
	}
	return identifier
}()

// The content of the server's lock file.
private struct ServerLock: Decodable {
	let manager: String?
	let pid: pid_t
}

private struct VfsBrokerRequest: Decodable {
	let dataDirectory: String
	let mountPath: String
	let cache: VfsBrokerCache?
	let principal: String?
	let socket: String
	let token: String
	let type: String

	private enum CodingKeys: String, CodingKey {
		case dataDirectory = "data_directory"
		case mountPath = "mount_path"
		case cache = "cache"
		case principal
		case socket
		case token
		case type
	}
}

// The local cache the file system extension's fast path opens.
private struct VfsBrokerCache: Decodable {
	let kind: String
	let mapSize: UInt64
	let path: String
	let posixSemPrefix: String?

	private enum CodingKeys: String, CodingKey {
		case kind
		case mapSize = "map_size"
		case path
		case posixSemPrefix = "posix_sem_prefix"
	}
}

private struct VfsBrokerResponse: Encodable {
	let type: String
	let message: String?

	static func ok() -> Self {
		Self(type: "ok", message: nil)
	}

	static func error(_ message: String) -> Self {
		Self(type: "error", message: message)
	}
}

private final class VfsBrokerAsyncResult: @unchecked Sendable {
	var result: Result<Void, Error> = .success(())
}

private final class VfsBroker: @unchecked Sendable {
	let socketPath: URL
	let token = UUID().uuidString

	private let queue = DispatchQueue(label: "dev.tangram.vfs-broker")
	private let stateLock = NSLock()
	private var generation: UInt64 = 0
	private var listenSocket: Int32 = -1
	private var mountedPaths: Set<String> = []

	init(socketDirectory: URL) {
		socketPath = socketDirectory.appending(path: "app.sock")
	}

	func start() throws {
		stop()
		try? FileManager.default.removeItem(at: socketPath)

		let path = socketPath.path()
		guard path.utf8.count < MemoryLayout.size(ofValue: sockaddr_un().sun_path) else {
			throw AppError.invalidSocketPath
		}

		let fd = Darwin.socket(AF_UNIX, SOCK_STREAM, 0)
		guard fd >= 0 else {
			throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
		}

		var address = sockaddr_un()
		address.sun_family = sa_family_t(AF_UNIX)
		let pathCapacity = MemoryLayout.size(ofValue: address.sun_path)
		_ = withUnsafeMutablePointer(to: &address.sun_path) { pointer in
			pointer.withMemoryRebound(to: CChar.self, capacity: pathCapacity) { buffer in
				strncpy(buffer, path, pathCapacity - 1)
			}
		}

		let bindResult = withUnsafePointer(to: &address) { pointer in
			pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) { pointer in
				Darwin.bind(fd, pointer, socklen_t(MemoryLayout<sockaddr_un>.size))
			}
		}
		guard bindResult == 0 else {
			let error = errno
			Darwin.close(fd)
			throw POSIXError(POSIXErrorCode(rawValue: error) ?? .EIO)
		}
		guard Darwin.listen(fd, 4) == 0 else {
			let error = errno
			Darwin.close(fd)
			throw POSIXError(POSIXErrorCode(rawValue: error) ?? .EIO)
		}

		let generation = withState {
			self.generation &+= 1
			listenSocket = fd
			return self.generation
		}
		queue.async { [weak self] in
			self?.acceptLoop(fd, generation: generation)
		}
	}

	func stop() {
		let (listenSocket, mountedPaths) = withState {
			generation &+= 1
			let listenSocket = self.listenSocket
			self.listenSocket = -1
			let mountedPaths = self.mountedPaths
			self.mountedPaths.removeAll()
			return (listenSocket, mountedPaths)
		}
		if listenSocket >= 0 {
			Darwin.close(listenSocket)
		}
		for path in mountedPaths {
			try? unmount(URL(filePath: path, directoryHint: .isDirectory))
		}
		try? FileManager.default.removeItem(at: socketPath)
	}

	private func acceptLoop(_ listenSocket: Int32, generation: UInt64) {
		while isActive(generation) {
			let fd = Darwin.accept(listenSocket, nil, nil)
			guard fd >= 0 else {
				if isActive(generation) {
					continue
				}
				return
			}
			guard isActive(generation) else {
				Darwin.close(fd)
				return
			}
			handleConnection(fd, generation: generation)
			Darwin.close(fd)
		}
	}

	private func handleConnection(_ fd: Int32, generation: UInt64) {
		do {
			let data = try readLine(from: fd)
			let request = try JSONDecoder().decode(VfsBrokerRequest.self, from: data)
			try handle(request, generation: generation)
			try write(VfsBrokerResponse.ok(), to: fd)
		} catch {
			try? write(VfsBrokerResponse.error(error.localizedDescription), to: fd)
		}
	}

	private func handle(_ request: VfsBrokerRequest, generation: UInt64) throws {
		guard request.token == token else {
			throw VfsBrokerError.invalidToken
		}
		guard request.type == "mount_vfs" else {
			throw VfsBrokerError.invalidRequest
		}
		try FileManager.default.createDirectory(
			at: URL(filePath: request.mountPath, directoryHint: .isDirectory),
			withIntermediateDirectories: true,
		)
		try mountWithApproval(
			dataDirectory: request.dataDirectory,
			generation: generation,
			at: request.mountPath,
			cache: request.cache,
			principal: request.principal,
			socket: request.socket,
		)
	}

	private func waitForExtensionApproval() throws {
		let semaphore = DispatchSemaphore(value: 0)
		let box = VfsBrokerAsyncResult()
		Task { @MainActor in
			do {
				try await waitForExtensionApprovalAsync()
				box.result = .success(())
			} catch {
				box.result = .failure(error)
			}
			semaphore.signal()
		}
		semaphore.wait()
		try box.result.get()
	}

	@MainActor
	private func waitForExtensionApprovalAsync() async throws {
		let alert = NSAlert()
		alert.messageText = "Enable Tangram Filesystem"
		alert.informativeText = "Tangram needs Tangram Filesystem enabled before it can mount the artifact file system. System Settings will open the File System Extensions list. Enable Tangram Filesystem, then Tangram will continue automatically."
		alert.addButton(withTitle: "Open System Settings")
		alert.addButton(withTitle: "Cancel")
		guard alert.runModal() == .alertFirstButtonReturn else {
			throw VfsBrokerError.extensionApprovalCancelled
		}
		openFileSystemExtensionSettings()
	}

	@MainActor
	private func openFileSystemExtensionSettings() {
		let urls = [
			"x-apple.systempreferences:com.apple.LoginItems-Settings.extension",
			"x-apple.systempreferences:com.apple.LoginItems-Settings",
		]
		for string in urls {
			if let url = URL(string: string), NSWorkspace.shared.open(url) {
				return
			}
		}
	}

	private func mountWithApproval(
		dataDirectory: String,
		generation: UInt64,
		at mountPath: String,
		cache: VfsBrokerCache?,
		principal: String?,
		socket: String,
	) throws {
		let output = try mountOnce(
			dataDirectory: dataDirectory,
			generation: generation,
			at: mountPath,
			cache: cache,
			principal: principal,
			socket: socket,
		)
		if output.status == 0 {
			return
		}
		guard output.message.contains(" is disabled") else {
			throw VfsBrokerError.mountFailed(output.message)
		}

		try waitForExtensionApproval()
		var lastMessage = output.message
		for _ in 0 ..< 300 {
			Thread.sleep(forTimeInterval: 1)
			let output = try mountOnce(
				dataDirectory: dataDirectory,
				generation: generation,
				at: mountPath,
				cache: cache,
				principal: principal,
				socket: socket,
			)
			if output.status == 0 {
				Task { @MainActor [weak self] in
					self?.showExtensionApprovalConfirmation(generation: generation)
				}
				return
			}
			lastMessage = output.message
		}
		throw VfsBrokerError.extensionApprovalTimedOut(lastMessage)
	}

	@MainActor
	private func showExtensionApprovalConfirmation(generation: UInt64) {
		guard isActive(generation) else {
			return
		}
		let alert = NSAlert()
		alert.messageText = "Tangram Filesystem Is Ready"
		alert.informativeText = "Tangram mounted its artifact store using the file system extension."
		alert.addButton(withTitle: "Done")
		NSApp.activate()
		alert.runModal()
	}

	private func mountOptions(
		_ cache: VfsBrokerCache?,
		principal: String?,
		socket: String,
	) -> String {
		var options = ["nobrowse", "nodev", "nosuid"]
		options.append("socket=\(socket)")
		if let principal, !principal.isEmpty {
			if !principal.contains(",") {
				options.append("principal=\(principal)")
			} else {
				logger.error("the principal contains a comma, so it cannot be sent to the file system extension")
			}
		}
		if let cache {
			options.append("cache_kind=\(cache.kind)")
			options.append("cache_map_size=\(cache.mapSize)")
			if !cache.path.contains(",") {
				options.append("cache_path=\(cache.path)")
			} else {
				logger.error("the cache path contains a comma, so it cannot be sent to the file system extension")
			}
			if let posixSemPrefix = cache.posixSemPrefix {
				if !posixSemPrefix.contains(",") {
					options.append("cache_posix_sem_prefix=\(posixSemPrefix)")
				} else {
					logger.error("the cache semaphore prefix contains a comma, so it cannot be sent to the file system extension")
				}
			}
		}
		return options.joined(separator: ",")
	}

	private func mountOnce(
		dataDirectory: String,
		generation: UInt64,
		at mountPath: String,
		cache: VfsBrokerCache?,
		principal: String?,
		socket: String,
	) throws -> (status: Int32, message: String) {
		let mountURL = URL(filePath: mountPath, directoryHint: .isDirectory).standardizedFileURL
		let path = mountURL.path()
		let state = withState {
			(active: generation == self.generation, mounted: mountedPaths.contains(path))
		}
		guard state.active else {
			throw VfsBrokerError.mountFailed("the VFS broker stopped")
		}
		guard !state.mounted else {
			return (0, "")
		}

		let arguments = [
			"-F",
			"-t", fileSystemName,
			"-o", mountOptions(cache, principal: principal, socket: socket),
			URL(filePath: dataDirectory, directoryHint: .isDirectory).standardizedFileURL.path(),
			path,
		]

		logger.info("mounting: /sbin/mount \(arguments.joined(separator: " "), privacy: .public)")

		let output = try run(
			executable: URL(filePath: "/sbin/mount"),
			arguments: arguments,
		)
		if output.status == 0 {
			let active = withState {
				guard generation == self.generation else {
					return false
				}
				mountedPaths.insert(path)
				return true
			}
			guard active else {
				try? unmount(mountURL)
				throw VfsBrokerError.mountFailed("the VFS broker stopped")
			}
		}
		return output
	}

	private func isActive(_ generation: UInt64) -> Bool {
		withState { generation == self.generation }
	}

	private func withState<T>(_ operation: () -> T) -> T {
		stateLock.lock()
		defer { stateLock.unlock() }

		return operation()
	}

	private func unmount(_ mountURL: URL) throws {
		let output = try run(
			executable: URL(filePath: "/sbin/umount"),
			arguments: [mountURL.path()],
		)
		if output.status != 0 {
			throw VfsBrokerError.mountFailed(output.message)
		}
	}

	private func run(executable: URL, arguments: [String]) throws -> (status: Int32, message: String) {
		let process = Process()
		let pipe = Pipe()
		process.executableURL = executable
		process.arguments = arguments
		process.standardOutput = pipe
		process.standardError = pipe
		try process.run()
		let data = pipe.fileHandleForReading.readDataToEndOfFile()
		process.waitUntilExit()
		let message = String(decoding: data, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines)
		return (process.terminationStatus, message)
	}

	private func readLine(from fd: Int32) throws -> Data {
		var data = Data()
		var byte: UInt8 = 0
		while true {
			let count = Darwin.read(fd, &byte, 1)
			if count == 1 {
				if byte == 0x0a {
					return data
				}
				data.append(byte)
			} else if count == 0 {
				return data
			} else if errno != EINTR {
				throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
			}
		}
	}

	private func write(_ response: VfsBrokerResponse, to fd: Int32) throws {
		var data = try JSONEncoder().encode(response)
		data.append(0x0a)
		try data.withUnsafeBytes { buffer in
			var written = 0
			while written < buffer.count {
				let count = Darwin.write(fd, buffer.baseAddress!.advanced(by: written), buffer.count - written)
				if count > 0 {
					written += count
				} else if errno != EINTR {
					throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
				}
			}
		}
	}
}

@MainActor
private final class AppModel: ObservableObject {
	@Published var details = ""
	@Published var isServerRunning = false
	@Published var launchAtLogin = false
	@Published var launchAtLoginError: String?
	@Published var log = ""
	@Published var selectedTab = Tab.info
	@Published var serverStatus = "Server: stopped"

	var restartServer: () -> Void = {}
	var setLaunchAtLogin: (Bool) -> Void = { _ in }
	var startServer: () -> Void = {}
	var stopServer: () -> Void = {}
}

@MainActor
final class AppDelegate: NSObject, NSApplicationDelegate, NSWindowDelegate, NSToolbarDelegate {
	private let updater: SPUStandardUpdaterController? = {
		guard let key = Bundle.main.object(forInfoDictionaryKey: "SUPublicEDKey") as? String,
		      let publicKey = Data(base64Encoded: key), publicKey.count == 32
		else {
			return nil
		}
		return SPUStandardUpdaterController(startingUpdater: false, updaterDelegate: nil, userDriverDelegate: nil)
	}()
	private let model = AppModel()
	private let statusItem = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
	private let serverMenuItem = NSMenuItem(title: "Server: stopped", action: nil, keyEquivalent: "")
	private let tabControl = NSSegmentedControl(
		labels: Tab.allCases.map(\.rawValue),
		trackingMode: .selectOne,
		target: nil,
		action: nil,
	)
	private var window: NSWindow?
	private var process: Process?
	private var logPipe: Pipe?
	private var logReadFile: URL?
	private var logReadOffset: UInt64 = 0
	private var logTailTimer: Timer?
	private var lastError: String?
	private var isStopping = false
	private var isTerminating = false
	private var serverTask: Task<Void, Never>?
	// The lock of a running server that another manager started, which the app leaves running.
	private var otherServer: ServerLock?
	private var vfsBroker: VfsBroker?
	private let launchAtLoginPromptKey = "TangramLaunchAtLoginPrompted"

	private var homeDirectory: URL {
		FileManager.default.homeDirectoryForCurrentUser
	}

	private var realHomeDirectory: URL {
		guard let passwd = getpwuid(getuid()) else {
			return homeDirectory
		}
		return URL(filePath: String(cString: passwd.pointee.pw_dir), directoryHint: .isDirectory)
	}

	private var dataDirectory: URL {
		realHomeDirectory.appending(path: ".tangram", directoryHint: .isDirectory)
	}

	private var configFile: URL {
		homeDirectory.appending(path: ".config/tangram/config.json")
	}

	private var logDirectory: URL {
		dataDirectory.appending(path: "log", directoryHint: .isDirectory)
	}

	private var pidFile: URL {
		dataDirectory.appending(path: "lock")
	}

	private var storePath: URL {
		dataDirectory.appending(path: "store", directoryHint: .isDirectory)
	}

	private var fskitExecutable: URL {
		Bundle.main.bundleURL
			.appending(path: "Contents/Extensions/TangramFSKit.appex/Contents/MacOS/TangramFSKit")
			.standardizedFileURL
	}

	private var tangramExecutable: URL {
		Bundle.main.bundleURL.appending(path: "Contents/Helpers/tangram").standardizedFileURL
	}

	func applicationDidFinishLaunching(_ notification: Notification) {
		installMenuBarItem()
		installMainMenu()
		installActions()
		enqueueServerAction { await self.startServer() }
		showWindow(nil)
		refreshLaunchAtLoginStatus()
		promptForLaunchAtLoginIfNeeded()
		CommandLineTool.promptIfNeeded()
		updater?.startUpdater()
	}

	func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
		showWindow(nil)
		return true
	}

	func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool {
		false
	}

	func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
		guard !isTerminating else { return .terminateLater }
		isTerminating = true
		Task { @MainActor in
			await serverTask?.value
			stopTailingLog()
			await stopServer()
			sender.reply(toApplicationShouldTerminate: true)
		}
		return .terminateLater
	}

	func windowShouldClose(_ sender: NSWindow) -> Bool {
		hideWindow()
		return false
	}

	@objc func showWindow(_ sender: Any?) {
		NSApp.setActivationPolicy(.regular)
		let window = window ?? makeWindow()
		self.window = window
		updateStatus()
		window.makeKeyAndOrderFront(nil)
		NSApp.activate(ignoringOtherApps: true)
	}

	func hideWindow() {
		window?.orderOut(nil)
		NSApp.setActivationPolicy(.accessory)
	}

	@objc private func installCommandLineTools(_ sender: Any?) {
		CommandLineTool.offerInstallation()
	}

	private var serverStatus: String {
		if let process, process.isRunning {
			"running, pid \(process.processIdentifier)"
		} else if let otherServer {
			otherServerStatus(otherServer)
		} else if let lastError {
			"stopped, \(lastError)"
		} else {
			"stopped"
		}
	}

	// Serialize server actions while the main actor services the UI and process callbacks.
	private func enqueueServerAction(_ action: @escaping @MainActor () async -> Void) {
		guard !isTerminating else { return }
		let previous = serverTask
		serverTask = Task { @MainActor in
			await previous?.value
			await action()
		}
	}

	private func installActions() {
		model.startServer = { [weak self] in
			self?.enqueueServerAction { await self?.startServer() }
		}
		model.stopServer = { [weak self] in
			self?.enqueueServerAction { await self?.stopServer() }
		}
		model.restartServer = { [weak self] in
			self?.enqueueServerAction {
				await self?.stopServer()
				await self?.startServer()
			}
		}
		model.setLaunchAtLogin = { [weak self] enabled in
			self?.setLaunchAtLogin(enabled)
		}
	}

	private func startServer() async {
		guard !isTerminating, process?.isRunning != true else {
			return
		}

		appendDiagnostic("starting the server")
		appendDiagnostic("home: \(homeDirectory.path())")
		appendDiagnostic("real home: \(realHomeDirectory.path())")
		appendDiagnostic("data: \(dataDirectory.path())")
		appendDiagnostic("config: \(configFile.path())")
		appendDiagnostic("log: \(logDirectory.path())")
		appendDiagnostic("tangram: \(tangramExecutable.path())")
		appendDiagnostic("tangram exists: \(FileManager.default.fileExists(atPath: tangramExecutable.path()))")

		// Stop a server that the app started in an earlier launch, and leave running a server that another manager started, along with its VFS state.
		do {
			otherServer = try await stopExistingServer()
		} catch {
			appendDiagnostic("failed to stop the existing server: \(error.localizedDescription)")
			lastError = error.localizedDescription
			updateStatus()
			return
		}
		if let otherServer {
			appendDiagnostic("left running the server with pid \(otherServer.pid), which the app did not start")
			updateStatus()
			return
		}

		do {
			try FileManager.default.createDirectory(at: dataDirectory, withIntermediateDirectories: true)
			appendDiagnostic("created the data directory")
			// Ensure the shared app group container exists so the server can bind its
			// socket there for the sandboxed file system extension to connect to.
			if let groupContainer = FileManager.default.containerURL(
				forSecurityApplicationGroupIdentifier: appGroupIdentifier,
			) {
				try? FileManager.default.createDirectory(at: groupContainer, withIntermediateDirectories: true)
				appendDiagnostic("app group container: \(groupContainer.path())")
			} else {
				appendDiagnostic("failed to resolve the app group container")
			}
			for directory in [
				homeDirectory.appending(path: "tmp", directoryHint: .isDirectory),
				homeDirectory.appending(path: ".cache", directoryHint: .isDirectory),
				homeDirectory.appending(path: ".local/share", directoryHint: .isDirectory),
			] {
				try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
			}
			try FileManager.default.createDirectory(
				at: configFile.deletingLastPathComponent(),
				withIntermediateDirectories: true,
			)
			if !FileManager.default.fileExists(atPath: configFile.path()) {
				try Data("{\"vfs\":{}}\n".utf8).write(to: configFile)
				appendDiagnostic("created the config file")
			}
			await cleanupExistingVfsState()
			guard !isTerminating else { return }
			appendDiagnostic("stopped any existing server and VFS")
			let process = Process()
			let vfsBroker = VfsBroker(socketDirectory: dataDirectory)
			try vfsBroker.start()
			appendDiagnostic("started the VFS broker at \(vfsBroker.socketPath.path())")
			self.vfsBroker = vfsBroker
			process.executableURL = tangramExecutable
			process.arguments = serverArguments()
			appendDiagnostic("server arguments: \(process.arguments?.joined(separator: " ") ?? "")")
			process.currentDirectoryURL = homeDirectory
			var environment = ProcessInfo.processInfo.environment
			environment["HOME"] = homeDirectory.path()
			environment["PWD"] = homeDirectory.path()
			environment["TMPDIR"] = homeDirectory.appending(path: "tmp", directoryHint: .isDirectory).path()
			environment["XDG_CACHE_HOME"] = homeDirectory.appending(path: ".cache", directoryHint: .isDirectory).path()
			environment["XDG_CONFIG_HOME"] = homeDirectory.appending(path: ".config", directoryHint: .isDirectory).path()
			environment["XDG_DATA_HOME"] = homeDirectory.appending(path: ".local/share", directoryHint: .isDirectory).path()
			environment["TANGRAM_MACOS_FS_NAME"] = fileSystemName
			environment["TANGRAM_MACOS_APP_SOCKET"] = vfsBroker.socketPath.path()
			environment["TANGRAM_MACOS_APP_TOKEN"] = vfsBroker.token
			if let groupContainer = FileManager.default.containerURL(
				forSecurityApplicationGroupIdentifier: appGroupIdentifier,
			) {
				environment["TANGRAM_MACOS_APP_GROUP_SOCKET"] = groupContainer.appending(path: "socket").path(percentEncoded: false)
			}
			// Pass the app group identifier so the server opens the cache's
			// lock semaphores under a name the sandboxed file system extension can
			// also open. The server appends 'r' and 'w' to form the two names.
			environment["TANGRAM_MACOS_APP_GROUP_IDENTIFIER"] = appGroupIdentifier
			process.environment = environment
			process.standardInput = FileHandle.nullDevice
			// Show the server's output from before it redirects its output to its log directory, and stop reading when the pipe ends.
			let logPipe = Pipe()
			logPipe.fileHandleForReading.readabilityHandler = { [weak self] handle in
				let data = handle.availableData
				guard !data.isEmpty else {
					handle.readabilityHandler = nil
					return
				}
				let text = String(decoding: data, as: UTF8.self)
				Task { @MainActor in
					self?.appendDiagnostic(text.trimmingCharacters(in: .newlines))
				}
			}
			process.standardOutput = logPipe
			process.standardError = logPipe
			process.terminationHandler = { [weak self] process in
				Task { @MainActor in
					self?.enqueueServerAction { await self?.serverDidExit(process) }
				}
			}

			try process.run()
			appendDiagnostic("started the server process with pid \(process.processIdentifier)")
			self.process = process
			self.logPipe = logPipe
			startTailingLog()
			lastError = nil
		} catch {
			self.process = nil
			self.logPipe = nil
			await cleanupExistingVfsState()
			appendDiagnostic("failed to start the server: \(error.localizedDescription)")
			lastError = error.localizedDescription
		}
		updateStatus()
	}

	private func stopServer() async {
		// Without a server that the app started, clean up the VFS state only if no other manager's server is running, so that the app never tears down a server that it did not start.
		guard let process else {
			if let lock = try? readHeldServerLock(), lock.manager != "app" {
				otherServer = lock
			} else {
				otherServer = nil
				await cleanupExistingVfsState()
			}
			updateStatus()
			return
		}

		isStopping = true
		do {
			try await stopProcess(process.processIdentifier) {
				process.isRunning
			}
		} catch {
			lastError = error.localizedDescription
		}
		if !process.isRunning {
			await serverDidExit(process)
		}
		isStopping = false
	}

	// Stop a running server whose manager is the app, and return the lock of a running server that another manager or no manager started, which the app leaves running.
	private func stopExistingServer() async throws -> ServerLock? {
		guard let lock = try readHeldServerLock(), lock.pid != getpid() else {
			return nil
		}
		guard lock.manager == "app" else {
			return lock
		}
		let pid = lock.pid
		try await stopProcess(pid) {
			self.processIsRunning(pid)
		}
		return nil
	}

	// Describe a running server that another manager or no manager started, with a hint for how to stop it that matches the CLI's hint.
	private func otherServerStatus(_ lock: ServerLock) -> String {
		switch lock.manager {
		case "cli":
			"a server started by the CLI is running, pid \(lock.pid); run `tangram server stop`"
		case "openrc":
			"a server managed by OpenRC is running, pid \(lock.pid); run `rc-service tangram stop`"
		case "systemd":
			"a server managed by systemd is running, pid \(lock.pid); run `systemctl stop tangram`"
		case .none:
			"a server started by hand is running, pid \(lock.pid); stop the process that is running `tangram server run`"
		case let .some(manager):
			"a server managed by \(manager) is running, pid \(lock.pid)"
		}
	}

	private func cleanupExistingVfsState() async {
		if let broker = vfsBroker {
			vfsBroker = nil
			await Task.detached { broker.stop() }.value
		}
		if await runForCleanup("/sbin/umount", arguments: [storePath.path()]) {
			appendDiagnostic("unmounted the store VFS")
		}
		if await runForCleanup("/usr/bin/pkill", arguments: ["-f", fskitExecutable.path()]) {
			appendDiagnostic("stopped lingering FSKit extension instances")
		}
	}

	private func runForCleanup(_ path: String, arguments: [String]) async -> Bool {
		await Task.detached {
			let process = Process()
			process.executableURL = URL(filePath: path)
			process.arguments = arguments
			process.standardOutput = FileHandle.nullDevice
			process.standardError = FileHandle.nullDevice
			do {
				try process.run()
			} catch {
				return false
			}
			process.waitUntilExit()
			return process.terminationStatus == 0
		}.value
	}

	private func serverArguments() -> [String] {
		var arguments = ["-c", configFile.path()]
		arguments += ["-d", dataDirectory.path(), "serve", "--log", "--manager", "app"]
		return arguments
	}

	private func serverDidExit(_ exitedProcess: Process) async {
		guard process === exitedProcess else {
			return
		}
		appendDiagnostic("server process exited with status \(exitedProcess.terminationStatus)")
		process = nil
		await cleanupExistingVfsState()
		logPipe?.fileHandleForReading.readabilityHandler = nil
		logPipe = nil
		if !isStopping, exitedProcess.terminationStatus != 0 {
			lastError = "server exited with status \(exitedProcess.terminationStatus)"
		}
		updateStatus()
	}

	private func startTailingLog() {
		stopTailingLog()
		logReadFile = nil
		logReadOffset = 0
		model.log = ""
		appendAvailableLogData()
		logTailTimer = Timer.scheduledTimer(withTimeInterval: 0.5, repeats: true) { [weak self] _ in
			Task { @MainActor in
				self?.appendAvailableLogData()
			}
		}
	}

	private func stopTailingLog() {
		logTailTimer?.invalidate()
		logTailTimer = nil
	}

	// Append what the server wrote to the newest file in its log directory, moving to a new file when the server starts one.
	private func appendAvailableLogData() {
		do {
			let names = try FileManager.default.contentsOfDirectory(atPath: logDirectory.path())
			guard let name = names.filter({ $0.hasSuffix(".log") }).max() else {
				return
			}
			let logFile = logDirectory.appending(path: name)
			if logFile != logReadFile {
				logReadFile = logFile
				logReadOffset = 0
			}
			let handle = try FileHandle(forReadingFrom: logFile)
			defer {
				try? handle.close()
			}
			let endOffset = try handle.seekToEnd()
			if endOffset < logReadOffset {
				logReadOffset = 0
				model.log = ""
			}
			guard endOffset > logReadOffset else {
				return
			}
			try handle.seek(toOffset: logReadOffset)
			let data = try handle.read(upToCount: Int(endOffset - logReadOffset)) ?? Data()
			logReadOffset = endOffset
			guard !data.isEmpty else {
				return
			}
			model.log += String(decoding: data, as: UTF8.self)
		} catch {
			if model.log.isEmpty {
				model.log = "failed to read the log: \(error.localizedDescription)"
			}
		}
	}

	private func appendDiagnostic(_ message: String) {
		let line = "[app] \(message)\n"
		logger.info("\(line.trimmingCharacters(in: .newlines), privacy: .public)")
		model.log += line
	}

	// Read the server's lock file, returning nil if it is missing, empty, or invalid, or if no process holds its lock, because the server that wrote it exited without truncating it.
	private func readHeldServerLock() throws -> ServerLock? {
		// Open the lock file.
		let fd = open(pidFile.path(), O_RDONLY | O_CLOEXEC)
		if fd < 0 {
			let error = errno
			if error == ENOENT {
				return nil
			}
			throw POSIXError(POSIXErrorCode(rawValue: error) ?? .EIO)
		}
		let handle = FileHandle(fileDescriptor: fd, closeOnDealloc: true)
		defer {
			try? handle.close()
		}

		// Check whether a process holds the server's lock by trying to take a shared lock, and release it at once. A starting server waits briefly for the lock, so the check cannot make it fail.
		if flock(fd, LOCK_SH | LOCK_NB) == 0 {
			_ = flock(fd, LOCK_UN)
			return nil
		}
		let error = errno
		if error != EWOULDBLOCK {
			throw POSIXError(POSIXErrorCode(rawValue: error) ?? .EIO)
		}

		// Read the contents of the lock file.
		let data = try handle.readToEnd() ?? Data()
		guard let lock = try? JSONDecoder().decode(ServerLock.self, from: data), lock.pid > 0 else {
			return nil
		}

		return lock
	}

	private func processIsRunning(_ pid: pid_t) -> Bool {
		if kill(pid, 0) == 0 {
			return true
		}
		return errno != ESRCH
	}

	private func stopProcess(_ pid: pid_t, isRunning: () -> Bool) async throws {
		if isRunning() {
			try sendSignal(SIGTERM, to: pid)
			try await waitBriefly(while: isRunning, attempts: 200)
		}
		if isRunning() {
			try sendSignal(SIGTERM, to: pid)
			try await waitBriefly(while: isRunning)
		}
		if isRunning() {
			try sendSignal(SIGKILL, to: pid)
			try await waitBriefly(while: isRunning)
		}
		if isRunning() {
			throw AppError.failedToStopServer
		}
	}

	private func sendSignal(_ signal: Int32, to pid: pid_t) throws {
		if kill(pid, signal) == 0 {
			return
		}
		let error = errno
		if error == ESRCH {
			return
		}
		throw POSIXError(POSIXErrorCode(rawValue: error) ?? .EPERM)
	}

	private func waitBriefly(while isRunning: () -> Bool, attempts: Int = 40) async throws {
		for _ in 0..<attempts {
			guard isRunning() else { return }
			try await Task.sleep(for: .milliseconds(50))
		}
	}

	private func refreshLaunchAtLoginStatus() {
		let status = SMAppService.mainApp.status
		model.launchAtLogin = matches(status, .enabled) || matches(status, .requiresApproval)
	}

	private func promptForLaunchAtLoginIfNeeded() {
		let defaults = UserDefaults.standard
		guard !defaults.bool(forKey: launchAtLoginPromptKey),
		      matches(SMAppService.mainApp.status, .notRegistered)
		else {
			return
		}
		defaults.set(true, forKey: launchAtLoginPromptKey)

		let alert = NSAlert()
		alert.messageText = "Open Tangram at Login?"
		alert.informativeText = "Tangram can start automatically when you log in."
		alert.addButton(withTitle: "Open at Login")
		alert.addButton(withTitle: "Not Now")
		if alert.runModal() == .alertFirstButtonReturn {
			setLaunchAtLogin(true)
		}
	}

	private func setLaunchAtLogin(_ enabled: Bool) {
		do {
			let status = SMAppService.mainApp.status
			if enabled {
				if !matches(status, .enabled), !matches(status, .requiresApproval) {
					try SMAppService.mainApp.register()
				}
			} else if !matches(status, .notRegistered) {
				try SMAppService.mainApp.unregister()
			}
			model.launchAtLoginError = nil
		} catch {
			model.launchAtLoginError = error.localizedDescription
		}
		refreshLaunchAtLoginStatus()
	}

	private func matches(_ status: SMAppService.Status, _ other: SMAppService.Status) -> Bool {
		status.rawValue == other.rawValue
	}

	private func updateStatus() {
		let status = serverStatus
		let isRunning = process?.isRunning == true
		serverMenuItem.title = "Server: \(status)"
		model.serverStatus = "Server: \(status)"
		model.isServerRunning = isRunning
		model.details = [
			"Data: \(dataDirectory.path())",
			"Config: \(configFile.path())",
			"Log: \(logDirectory.path())",
			"PID: \(pidFile.path())",
		].joined(separator: "\n")
	}

	private func makeWindow() -> NSWindow {
		let window = NSWindow(
			contentRect: NSRect(x: 0, y: 0, width: 720, height: 480),
			styleMask: [.titled, .closable, .miniaturizable, .resizable],
			backing: .buffered,
			defer: false,
		)
		window.title = "Tangram"
		window.titleVisibility = .hidden
		window.toolbarStyle = .unified
		window.isReleasedWhenClosed = false
		window.delegate = self
		window.center()
		installToolbar(for: window)
		window.contentView = NSHostingView(rootView: RootView(model: model))
		return window
	}

	private func installToolbar(for window: NSWindow) {
		let toolbar = NSToolbar(identifier: Toolbar.identifier)
		toolbar.delegate = self
		toolbar.displayMode = .iconOnly
		toolbar.allowsUserCustomization = false
		toolbar.autosavesConfiguration = false
		toolbar.centeredItemIdentifier = Toolbar.tabs
		window.toolbar = toolbar
	}

	private func configureTabControl() {
		tabControl.selectedSegment = Tab.allCases.firstIndex(of: model.selectedTab) ?? 0
		tabControl.target = self
		tabControl.action = #selector(tabDidChange(_:))
		tabControl.controlSize = .regular
		tabControl.segmentStyle = .texturedSquare
		tabControl.frame = NSRect(x: 0, y: 0, width: 220, height: 28)
	}

	@objc private func tabDidChange(_ sender: NSSegmentedControl) {
		guard Tab.allCases.indices.contains(sender.selectedSegment) else {
			return
		}
		model.selectedTab = Tab.allCases[sender.selectedSegment]
	}

	func toolbarDefaultItemIdentifiers(_ toolbar: NSToolbar) -> [NSToolbarItem.Identifier] {
		[.flexibleSpace, Toolbar.tabs, .flexibleSpace]
	}

	func toolbarAllowedItemIdentifiers(_ toolbar: NSToolbar) -> [NSToolbarItem.Identifier] {
		[.flexibleSpace, Toolbar.tabs]
	}

	func toolbar(
		_ toolbar: NSToolbar,
		itemForItemIdentifier itemIdentifier: NSToolbarItem.Identifier,
		willBeInsertedIntoToolbar flag: Bool,
	) -> NSToolbarItem? {
		guard itemIdentifier == Toolbar.tabs else {
			return nil
		}
		configureTabControl()
		let item = NSToolbarItem(itemIdentifier: itemIdentifier)
		item.label = "Tabs"
		item.paletteLabel = "Tabs"
		item.view = tabControl
		return item
	}

	private func installMenuBarItem() {
		statusItem.button?.image = menuBarImage()
		statusItem.button?.toolTip = "Tangram"

		let menu = NSMenu()
		menu.addItem(menuItem("Show Window", #selector(showWindow(_:))))
		if CommandLineTool.canInstall {
			menu.addItem(menuItem("Install Command-Line Tools…", #selector(installCommandLineTools(_:))))
		}
		menu.addItem(.separator())
		serverMenuItem.isEnabled = false
		menu.addItem(serverMenuItem)
		menu.addItem(.separator())
		menu.addItem(withTitle: "Quit Tangram", action: #selector(NSApplication.terminate(_:)), keyEquivalent: "q")
		statusItem.menu = menu
	}

	private func installMainMenu() {
		let mainMenu = NSMenu()
		let appItem = NSMenuItem()
		mainMenu.addItem(appItem)

		let appMenu = NSMenu()
		appItem.submenu = appMenu
		appMenu.addItem(menuItem("Show Window", #selector(showWindow(_:))))
		if CommandLineTool.canInstall {
			appMenu.addItem(menuItem("Install Command-Line Tools…", #selector(installCommandLineTools(_:))))
		}
		if let updater {
			let item = NSMenuItem(title: "Check for Updates…", action: #selector(SPUStandardUpdaterController.checkForUpdates(_:)), keyEquivalent: "")
			item.target = updater
			appMenu.addItem(item)
		}
		appMenu.addItem(.separator())
		appMenu.addItem(withTitle: "Quit Tangram", action: #selector(NSApplication.terminate(_:)), keyEquivalent: "q")
		NSApp.mainMenu = mainMenu
	}

	private func menuItem(_ title: String, _ action: Selector) -> NSMenuItem {
		let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
		item.target = self
		return item
	}

	private func menuBarImage() -> NSImage? {
		if let image = NSImage(named: "MenuBarIcon") {
			image.size = NSSize(width: 18, height: 18)
			return image
		}
		let image = NSImage(systemSymbolName: "triangle.fill", accessibilityDescription: "Tangram")
		image?.isTemplate = true
		return image
	}
}

private struct RootView: View {
	@ObservedObject var model: AppModel

	var body: some View {
		Group {
			switch model.selectedTab {
			case .info:
				InfoView(model: model)
			case .logs:
				LogsView(log: model.log)
			}
		}
		.frame(maxWidth: .infinity, maxHeight: .infinity)
	}
}

private struct InfoView: View {
	@ObservedObject var model: AppModel

	var body: some View {
		VStack(alignment: .leading, spacing: 12) {
			Text(model.serverStatus)
				.font(.system(size: 15, weight: .bold))
			Text(model.details)
				.font(.system(size: 12, design: .monospaced))
				.textSelection(.enabled)
			HStack(spacing: 8) {
				Button("Start", action: model.startServer)
					.disabled(model.isServerRunning)
				Button("Stop", action: model.stopServer)
					.disabled(!model.isServerRunning)
				Button("Restart", action: model.restartServer)
					.disabled(!model.isServerRunning)
			}
			Toggle("Open at Login", isOn: Binding(
				get: { model.launchAtLogin },
				set: { enabled in model.setLaunchAtLogin(enabled) },
			))
			if let error = model.launchAtLoginError {
				Text(error)
					.font(.system(size: 12))
					.foregroundStyle(.red)
					.textSelection(.enabled)
			}
		}
		.frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
		.padding(20)
	}
}

private struct LogsView: View {
	let log: String

	var body: some View {
		LogTextView(text: log)
	}
}

private struct LogTextView: NSViewRepresentable {
	let text: String

	func makeCoordinator() -> Coordinator {
		Coordinator()
	}

	func makeNSView(context: Context) -> NSScrollView {
		let scrollView = NSScrollView()
		scrollView.hasVerticalScroller = true
		scrollView.hasHorizontalScroller = true
		scrollView.autohidesScrollers = false
		scrollView.borderType = .noBorder

		let textView = NSTextView()
		textView.isEditable = false
		textView.isSelectable = true
		textView.drawsBackground = true
		textView.backgroundColor = .textBackgroundColor
		textView.textColor = .labelColor
		textView.font = .monospacedSystemFont(ofSize: 12, weight: .regular)
		textView.textContainerInset = NSSize(width: 12, height: 12)
		textView.minSize = NSSize(width: 0, height: scrollView.contentSize.height)
		textView.maxSize = NSSize(
			width: CGFloat.greatestFiniteMagnitude,
			height: CGFloat.greatestFiniteMagnitude,
		)
		textView.isVerticallyResizable = true
		textView.isHorizontallyResizable = true
		textView.autoresizingMask = [.width, .height]
		textView.textContainer?.widthTracksTextView = false
		textView.textContainer?.containerSize = NSSize(
			width: CGFloat.greatestFiniteMagnitude,
			height: CGFloat.greatestFiniteMagnitude,
		)
		scrollView.documentView = textView
		context.coordinator.textView = textView
		return scrollView
	}

	func updateNSView(_ scrollView: NSScrollView, context: Context) {
		guard let textView = context.coordinator.textView else {
			return
		}
		if text.hasPrefix(context.coordinator.text) {
			let suffix = String(text.dropFirst(context.coordinator.text.count))
			if !suffix.isEmpty {
				append(suffix, to: textView)
			}
		} else if textView.string != text {
			textView.string = text
		}
		context.coordinator.text = text
		textView.scrollRangeToVisible(NSRange(location: textView.string.utf16.count, length: 0))
	}

	private func append(_ string: String, to textView: NSTextView) {
		let attributes: [NSAttributedString.Key: Any] = [
			.font: NSFont.monospacedSystemFont(ofSize: 12, weight: .regular),
			.foregroundColor: NSColor.labelColor,
		]
		textView.textStorage?.append(NSAttributedString(string: string, attributes: attributes))
	}

	final class Coordinator {
		var text = ""
		weak var textView: NSTextView?
	}
}
