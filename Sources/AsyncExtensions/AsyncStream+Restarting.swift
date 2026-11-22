import Foundation

public extension AsyncStream where Element: Sendable {
    static func restartingAfterFailure(
        makeStream: @escaping @Sendable () async -> AsyncThrowingStream<Element, any Error>,
        retryDelay: UInt64 = 1_000_000_000,
        onError: @escaping @Sendable (Error) -> Void
    ) -> Self {
        AsyncStream { continuation in
            let task = Task {
                defer { continuation.finish() }

                while !Task.isCancelled {
                    do {
                        for try await value in await makeStream() {
                            continuation.yield(value)
                        }
                    }
                    catch is CancellationError {
                        break
                    }
                    catch {
                        onError(error)
                    }

                    do {
                        try await Task.sleep(nanoseconds: retryDelay)
                    }
                    catch {
                        break
                    }
                }
            }

            continuation.onTermination = { _ in
                task.cancel()
            }
        }
    }
}
