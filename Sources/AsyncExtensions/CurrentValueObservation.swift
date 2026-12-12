/// A read-only projection with a separate subscription for each iterator.
public struct CurrentValueObservation<Element: Sendable>: AsyncSequence, Sendable {
    let subscribe: @Sendable (AsyncStream<Element>.Continuation) async -> Void

    public func makeAsyncIterator() -> AsyncStream<Element>.Iterator {
        AsyncStream<Element> { continuation in
            Task { await subscribe(continuation) }
        }.makeAsyncIterator()
    }

    /// Completes registration and buffers the current value before returning.
    public func stream(
        bufferingPolicy: AsyncStream<Element>.Continuation.BufferingPolicy = .unbounded
    ) async -> AsyncStream<Element> {
        let (stream, continuation) = AsyncStream<Element>.makeStream(bufferingPolicy: bufferingPolicy)
        await subscribe(continuation)
        return stream
    }
}
