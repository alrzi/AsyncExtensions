import AsyncExtensions
import Testing

@Suite("Current value property observation", .timeLimit(.minutes(1)))
@MainActor
struct CurrentValueObservationTests {
    private struct State: Sendable {
        var progress = 0
        var label: String?
    }

    @Test
    func `observation skips unchanged properties but preserves returning values`() async {
        let source = CurrentValueAsyncSequence(State())
        var changes = source.observe(\.progress).makeAsyncIterator()
        #expect(await changes.next() == 0)
        await source.withValue { $0.label = "Loading" }
        await source.withValue { $0.progress = 1 }
        await source.setValue(State(progress: 1))
        await source.setValue(State())
        #expect(await changes.next() == 1)
        #expect(await changes.next() == 0)
    }

    @Test
    func `each iterator replays the value at its own subscription time`() async {
        let source = CurrentValueAsyncSequence(State())
        let observation = source.readOnly().observe(\.progress)
        var first = observation.makeAsyncIterator()
        #expect(await first.next() == 0)
        await source.withValue { $0.progress = 10 }
        var second = observation.makeAsyncIterator()
        #expect(await second.next() == 10)
        await source.withValue { $0.progress = 20 }
        #expect(await first.next() == 10)
        #expect(await first.next() == 20)
        #expect(await second.next() == 20)
    }

    @Test
    func `nil is a projected value and repeats are suppressed`() async {
        let source = CurrentValueAsyncSequence(State())
        var iterator = await source.observe(\.label).stream().makeAsyncIterator()
        await source.withValue { $0.progress = 5 }
        await source.withValue { $0.label = "Ready" }
        await source.withValue { $0.label = nil }
        #expect(await iterator.next() == .some(nil))
        #expect(await iterator.next() == .some("Ready"))
        #expect(await iterator.next() == .some(nil))
    }

    @Test
    func `unrelated updates do not evict buffered changes`() async {
        let source = CurrentValueAsyncSequence(State())
        var iterator = await source.observe(\.progress).stream(bufferingPolicy: .bufferingNewest(2)).makeAsyncIterator()
        await source.withValue { $0.progress = 1 }
        await source.withValue { $0.progress = 2 }
        await source.withValue { $0.label = "Only the label changed" }
        #expect(await iterator.next() == 1)
        #expect(await iterator.next() == 2)
    }

    @Test
    func `cancelling one subscription leaves another active`() async {
        let source = CurrentValueAsyncSequence(State())
        let observation = source.observe(\.progress)
        let stream = await observation.stream()
        var remaining = await observation.stream().makeAsyncIterator()
        let consumer = Task {
            for await _ in stream {}
        }
        consumer.cancel()
        await consumer.value
        await source.withValue { $0.progress = 3 }
        #expect(await remaining.next() == 0)
        #expect(await remaining.next() == 3)
    }

    @Test
    func `a projected iterator finishes when its source is released`() async throws {
        var source: CurrentValueAsyncSequence<State>? = CurrentValueAsyncSequence(State())
        let stream = try #require(await source?.observe(\.progress).stream())
        var iterator = stream.makeAsyncIterator()
        source = nil
        #expect(await iterator.next() == 0)
        #expect(await iterator.next() == nil)
    }
}
