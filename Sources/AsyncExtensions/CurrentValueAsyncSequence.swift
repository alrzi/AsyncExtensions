// The Swift Programming Language
// https://docs.swift.org/swift-book

import Foundation

@dynamicMemberLookup
public actor CurrentValueAsyncSequence<Value>: AsyncSequence where Value: Sendable {
    private struct Subscription: Sendable {
        let yield: @Sendable (Value, Value) -> Void
        let finish: @Sendable () -> Void
    }

    private var subscriptions: [UUID: Subscription] = [:]

    public typealias Element = Value

    public init(_ value: Value) {
        self.value = value
    }

    deinit {
        subscriptions.values.forEach { $0.finish() }
    }

    public private(set) var value: Value {
        didSet { subscriptions.values.forEach { $0.yield(oldValue, value) } }
    }

    public subscript<T>(dynamicMember keyPath: KeyPath<Value, T>) -> T {
        self.value[keyPath: keyPath]
    }

    public nonisolated func makeAsyncIterator() -> AsyncStream<Value>.Iterator {
        AsyncStream<Value> { continuation in
            Task { await self.subscribe(continuation) { .some($0) } }
        }.makeAsyncIterator()
    }

    /// Registers a subscriber and replays the current value in the same actor turn.
    public func stream(
        bufferingPolicy: AsyncStream<Value>.Continuation.BufferingPolicy = .unbounded
    ) -> AsyncStream<Value> {
        stream(bufferingPolicy: bufferingPolicy) { .some($0) }
    }

    /// Applies the transform before buffering, so omitted values do not displace pending ones.
    public func stream<Output: Sendable>(
        bufferingPolicy: AsyncStream<Output>.Continuation.BufferingPolicy,
        compactMap transform: @escaping @Sendable (Value) -> Output?
    ) -> AsyncStream<Output> {
        AsyncStream(bufferingPolicy: bufferingPolicy) { continuation in
            subscribe(continuation, compactMap: transform)
        }
    }

    /// Each iterator receives the current property and then consecutive changes to it.
    /// Filtering happens before buffering. Other properties do not trigger an update.
    public nonisolated func observe<Output: Equatable & Sendable>(
        _ keyPath: KeyPath<Value, Output> & Sendable
    ) -> CurrentValueObservation<Output> {
        CurrentValueObservation { continuation in
            await self.subscribe(
                continuation,
                when: { $0[keyPath: keyPath] != $1[keyPath: keyPath] },
                compactMap: { .some($0[keyPath: keyPath]) }
            )
        }
    }

    public func setValue(_ value: Value) {
        self.value = value
    }

    @discardableResult
    public func withValue<T>(_ operation: @Sendable (inout Value) throws -> T) rethrows -> T {
        var value = self.value
        defer { self.value = value }
        return try operation(&value)
    }

    private func subscribe<Output: Sendable>(
        _ continuation: AsyncStream<Output>.Continuation,
        when shouldPublish: @escaping @Sendable (Value, Value) -> Bool = { _, _ in true },
        compactMap transform: @escaping @Sendable (Value) -> Output?
    ) {
        let id = UUID()
        continuation.onTermination = { [weak self] _ in
            Task { await self?.remove(id) }
        }
        if let initial = transform(value), case .terminated = continuation.yield(initial) {
            return
        }
        subscriptions[id] = Subscription(
            yield: { previous, current in
                if shouldPublish(previous, current), let output = transform(current) {
                    continuation.yield(output)
                }
            },
            finish: { continuation.finish() }
        )
    }

    private func remove(_ id: UUID) {
        subscriptions[id] = nil
    }
}

public struct CurrentValueAsyncSequenceReadOnly<Value>: AsyncSequence where Value: Sendable {
    private let source: CurrentValueAsyncSequence<Value>

    init(_ source: CurrentValueAsyncSequence<Value>) {
        self.source = source
    }

    public func stream(
        bufferingPolicy: AsyncStream<Value>.Continuation.BufferingPolicy = .unbounded
    ) async -> AsyncStream<Value> {
        await source.stream(bufferingPolicy: bufferingPolicy)
    }

    public func observe<Output: Equatable & Sendable>(
        _ keyPath: KeyPath<Value, Output> & Sendable
    ) -> CurrentValueObservation<Output> {
        source.observe(keyPath)
    }

    public func makeAsyncIterator() -> AsyncStream<Value>.Iterator {
        source.makeAsyncIterator()
    }
}

extension CurrentValueAsyncSequence {
    public nonisolated func readOnly() -> CurrentValueAsyncSequenceReadOnly<Value> {
        CurrentValueAsyncSequenceReadOnly(self)
    }
}
