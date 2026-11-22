import AsyncExtensions
import Testing

@Suite("Type-erased async sequences")
@MainActor
struct AnyAsyncSequenceTests {
    @Test
    func `an erased iterator delivers buffered values then the original upstream error`() async throws {
        let (stream, continuation) = AsyncThrowingStream<Int, any Error>.makeStream()
        var iterator = stream.eraseToAnyAsyncSequence().makeAsyncIterator()
        continuation.yield(17)
        continuation.finish(throwing: Failure.disconnected)

        #expect(try await iterator.next() == 17)
        do {
            _ = try await iterator.next()
            Issue.record("Expected the original upstream error")
        }
        catch {
            #expect(error as? Failure == .disconnected)
        }
        #expect(try await iterator.next() == nil)
    }

    private enum Failure: Error {
        case disconnected
    }
}
