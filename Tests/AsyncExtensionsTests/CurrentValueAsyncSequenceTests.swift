import AsyncExtensions
import Testing

@Suite("Current value subscriptions", .timeLimit(.minutes(1)))
@MainActor
struct CurrentValueAsyncSequenceTests {
    @Test
    func `each subscriber chooses its own buffer`() async {
        let source = CurrentValueAsyncSequence(10)
        var unbounded = await source.stream().makeAsyncIterator()
        var newest = await source.stream(bufferingPolicy: .bufferingNewest(1)).makeAsyncIterator()
        var oldest = await source.readOnly().stream(bufferingPolicy: .bufferingOldest(1)).makeAsyncIterator()

        #expect(await newest.next() == 10)
        await source.setValue(20)
        await source.setValue(30)
        #expect(await newest.next() == 30)
        #expect(await oldest.next() == 10)
        #expect(await unbounded.next() == 10)
        #expect(await unbounded.next() == 20)
        #expect(await unbounded.next() == 30)

        var late = await source.stream(bufferingPolicy: .bufferingNewest(1)).makeAsyncIterator()
        #expect(await late.next() == 30)
    }

    @Test
    func `projected subscriptions wait for the first value and finish with their source`() async throws {
        var source: CurrentValueAsyncSequence<Int?>? = CurrentValueAsyncSequence(nil)
        let stream = try #require(await source?.stream(bufferingPolicy: .bufferingNewest(1)) { $0 })
        var observer = stream.makeAsyncIterator()
        await source?.setValue(42)
        await source?.setValue(nil)
        #expect(await observer.next() == 42)

        source = nil
        #expect(await observer.next() == nil)
    }

    @Test
    func `default iteration preserves nil elements and intermediate updates`() async {
        let source = CurrentValueAsyncSequence<Int?>(nil)
        var observer = source.makeAsyncIterator()
        guard case .some(.none) = await observer.next() else {
            Issue.record("Expected nil as an element of the sequence")
            return
        }
        await source.setValue(1)
        await source.setValue(2)
        #expect(await observer.next() == 1)
        #expect(await observer.next() == 2)
    }

    @Test
    func `mutating a value publishes the update and returns the closure result`() async {
        let source = CurrentValueAsyncSequence([2])
        var iterator = await source.stream().makeAsyncIterator()
        #expect(await iterator.next() == [2])

        let count = await source.withValue { values in
            values.append(3)
            return values.count
        }
        #expect(count == 2)
        #expect(await publishedCount(of: source) == 2)
        #expect(await iterator.next() == [2, 3])
    }

    @Test
    func `mutations before a thrown error are visible to subscribers`() async {
        let source = CurrentValueAsyncSequence(3)
        var iterator = await source.stream().makeAsyncIterator()
        #expect(await iterator.next() == 3)

        await #expect(throws: MutationError.interrupted) {
            try await source.withValue { value in
                value += 1
                throw MutationError.interrupted
            }
        }
        #expect(await source.value == 4)
        #expect(await iterator.next() == 4)
    }

    @Test
    func `dropping an iterator before registration preserves later subscriptions`() async {
        let source = CurrentValueAsyncSequence(1)
        await source.withValue { _ in
            // Registration waits for this actor turn to end, while the unused iterator is released here.
            _ = source.makeAsyncIterator()
        }
        var observer = source.makeAsyncIterator()
        #expect(await observer.next() == 1)
        await source.setValue(2)
        #expect(await observer.next() == 2)
    }

    private enum MutationError: Error {
        case interrupted
    }
}

private func publishedCount(of source: isolated CurrentValueAsyncSequence<[Int]>) -> Int {
    source.count
}
