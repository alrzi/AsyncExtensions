import AsyncExtensions
import Testing

@Suite("Sequence and subscription lifetimes", .timeLimit(.minutes(1)))
@MainActor
struct SequenceLifetimeTests {
    @Test
    func `a passthrough iterator finishes when its source is released`() async throws {
        weak var reference: PassthroughAsyncSequence<Int>?
        var iterator: AsyncStream<Int>.Iterator
        do {
            let source = PassthroughAsyncSequence<Int>()
            reference = source
            iterator = source.readOnly().makeAsyncIterator()
        }

        try #require(await eventually { reference == nil })
        #expect(await iterator.next() == nil)
    }

    @Test
    func `an erased current value iterator finishes when its source is released`() async throws {
        weak var reference: CurrentValueAsyncSequence<Int>?
        var iterator: AnyAsyncSequence<Int>.Iterator
        do {
            let source = CurrentValueAsyncSequence(42)
            reference = source
            iterator = source.readOnly().eraseToAnyAsyncSequence().makeAsyncIterator()
            #expect(try await iterator.next() == 42)
        }

        try #require(await eventually { reference == nil })
        #expect(try await iterator.next() == nil)
    }

    @Test
    func `cancelling a subscriber releases its projection while the source is alive`() async throws {
        let source = CurrentValueAsyncSequence(0)
        weak var reference: Token?
        let projected: AsyncStream<Int>
        do {
            let token = Token()
            reference = token
            projected = await source.stream(bufferingPolicy: .bufferingNewest(1)) { _ in token.value }
        }

        var iterator = projected.makeAsyncIterator()
        #expect(await iterator.next() == 42)
        #expect(reference != nil)
        let consumer = Task {
            for await _ in projected {}
        }
        consumer.cancel()
        await consumer.value

        #expect(try await eventually { reference == nil })
        #expect(await source.value == 0)
    }

    @Test
    func `dropping a restarting stream releases the object captured by its factory`() async throws {
        weak var reference: Token?
        do {
            let stream: AsyncStream<Int>
            do {
                let token = Token()
                reference = token
                stream = .restartingAfterFailure(makeStream: {
                    AsyncThrowingStream { $0.yield(token.value) }
                }, onError: { _ in Issue.record("Unexpected upstream error") })
            }
            var iterator = stream.makeAsyncIterator()
            #expect(await iterator.next() == 42)
            #expect(reference != nil)
        }

        #expect(try await eventually { reference == nil })
    }

    @Test
    func `upstream cancellation releases the waiting consumer`() async throws {
        let stream = AsyncStream<Int>.restartingAfterFailure(makeStream: {
            AsyncThrowingStream { $0.finish(throwing: CancellationError()) }
        }, onError: { _ in Issue.record("Cancellation should finish the stream") })

        weak var reference: Token?
        let consumer: Task<Int, Never>
        do {
            let token = Token()
            reference = token
            consumer = Task {
                for await _ in stream {}
                return token.value
            }
        }
        defer { consumer.cancel() }

        try #require(await eventually { reference == nil })
        #expect(await consumer.value == 42)
    }

    @Test
    func `dropping an erased iterator releases a superseded buffered value`() async throws {
        let source = CurrentValueAsyncSequence<Token?>(nil)
        weak var reference: Token?
        do {
            var iterator = source.readOnly().eraseToAnyAsyncSequence().makeAsyncIterator()
            guard case .some(.none) = try await iterator.next() else {
                Issue.record("Expected the initial nil value")
                return
            }

            do {
                let value = Token()
                reference = value
                await source.setValue(value)
            }
            await source.setValue(nil)
            withExtendedLifetime(iterator) { #expect(reference != nil) }
        }

        #expect(try await eventually { reference == nil })
        #expect(await source.value == nil)
    }

    @Test
    func `dropping a passthrough iterator releases unread values while the source stays active`() async throws {
        let source = PassthroughAsyncSequence<Token?>()
        weak var reference: Token?
        do {
            var iterator = source.makeAsyncIterator()
            let handshake = Task {
                while !Task.isCancelled {
                    await source.send(nil)
                    try await Task.sleep(nanoseconds: 1_000_000)
                }
            }
            defer { handshake.cancel() }
            guard case .some(.none) = await iterator.next() else {
                Issue.record("Expected a registration acknowledgement")
                return
            }
            handshake.cancel()
            _ = await handshake.result

            do {
                let value = Token()
                reference = value
                await source.send(value)
            }
            withExtendedLifetime(iterator) { #expect(reference != nil) }
        }

        #expect(try await eventually { reference == nil })
        await source.finish()
    }

    @Test
    func `dropping a restarting stream during backoff releases its error handler`() async throws {
        let (failures, signal) = AsyncStream<Void>.makeStream()
        weak var reference: Token?
        do {
            let stream: AsyncStream<Int>
            do {
                let token = Token()
                reference = token
                stream = .restartingAfterFailure(
                    makeStream: {
                        AsyncThrowingStream { $0.finish(throwing: Disconnected()) }
                    },
                    retryDelay: 60_000_000_000
                ) { _ in
                    _ = withExtendedLifetime(token) { signal.yield(()) }
                }
            }
            var errors = failures.makeAsyncIterator()
            _ = await errors.next()
            withExtendedLifetime(stream) { #expect(reference != nil) }
        }

        #expect(try await eventually { reference == nil })
    }

    private struct Disconnected: Error {}
}

private final class Token: Sendable {
    let value = 42
}

// Registration and cleanup run in separate tasks. Bound the wait so a retain cycle fails the test.
@MainActor
private func eventually(_ condition: () -> Bool) async throws -> Bool {
    for _ in 0 ..< 200 {
        if condition() {
            return true
        }
        try await Task.sleep(nanoseconds: 10_000_000)
    }
    return condition()
}
