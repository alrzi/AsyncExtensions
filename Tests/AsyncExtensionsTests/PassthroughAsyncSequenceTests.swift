import AsyncExtensions
import Testing

@Suite("Passthrough subscriptions", .timeLimit(.minutes(1)))
@MainActor
struct PassthroughAsyncSequenceTests {
    @Test
    func `active subscribers receive the same values and finish together`() async throws {
        let source = PassthroughAsyncSequence<Int>()
        let (ready, signal) = AsyncStream<Void>.makeStream()
        async let first = collect(source, ready: signal)
        async let second = collect(source, ready: signal)

        // Passthrough registration is asynchronous. Each subscriber acknowledges its first zero.
        let handshake = Task {
            while !Task.isCancelled {
                await source.send(0)
                try await Task.sleep(nanoseconds: 1_000_000)
            }
        }
        defer { handshake.cancel() }
        var acknowledgements = ready.makeAsyncIterator()
        _ = await acknowledgements.next()
        _ = await acknowledgements.next()
        handshake.cancel()
        _ = await handshake.result

        await source.send(1)
        await source.send(2)
        await source.finish()
        await source.finish()

        let results = await [first, second]
        #expect(results == [[1, 2], [1, 2]])
    }

    private func collect(_ source: PassthroughAsyncSequence<Int>, ready: AsyncStream<Void>.Continuation) async -> [Int] {
        var acknowledged = false
        var values: [Int] = []
        for await value in source {
            if value != 0 {
                values.append(value)
            }
            else if !acknowledged {
                acknowledged = true
                ready.yield(())
            }
        }
        return values
    }
}
