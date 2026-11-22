import AsyncExtensions
import Testing

@Suite("Restarting streams", .timeLimit(.minutes(1)))
@MainActor
struct AsyncStreamRestartingTests {
    @Test
    func `a new stream delivers values after the previous attempt fails`() async {
        let attempts = AttemptCounter()
        let stream = AsyncStream<Int>.restartingAfterFailure(
            makeStream: {
                let attempt = await attempts.next()

                return AsyncThrowingStream { continuation in
                    if attempt == 1 {
                        continuation.finish(throwing: TestError.expected)
                    }
                    else {
                        continuation.yield(42)
                    }
                }
            },
            retryDelay: 0
        ) { error in
            #expect(error as? TestError == .expected)
        }
        var iterator = stream.makeAsyncIterator()

        let value = await iterator.next()

        let attemptCount = await attempts.value
        #expect(value == 42)
        #expect(attemptCount == 2)
    }

    @Test
    func `a normally finished upstream reconnects and cancellation ends the new stream`() async {
        let attempts = AttemptCounter()
        let stream = AsyncStream<Int>.restartingAfterFailure(
            makeStream: {
                let attempt = await attempts.next()
                return AsyncThrowingStream { continuation in
                    continuation.yield(attempt)
                    if attempt == 1 {
                        continuation.finish()
                    }
                    else {
                        continuation.finish(throwing: CancellationError())
                    }
                }
            },
            retryDelay: 0
        ) { _ in Issue.record("Normal completion and cancellation should skip error reporting") }

        var values: [Int] = []
        for await value in stream {
            values.append(value)
        }
        #expect(values == [1, 2])
        #expect(await attempts.value == 2)
    }
}

private actor AttemptCounter {
    private var count = 0

    var value: Int {
        count
    }

    func next() -> Int {
        count += 1
        return count
    }
}

private enum TestError: Error {
    case expected
}
