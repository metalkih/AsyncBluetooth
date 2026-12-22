import Foundation
import XCTest
@testable import AsyncBluetooth

final class WriteWithoutResponseGateTests: XCTestCase {

    private final class AsyncSignal: @unchecked Sendable {
        private let lock = NSLock()
        private var signaled = false
        private var continuation: CheckedContinuation<Void, Never>?

        func signal() {
            let cont: CheckedContinuation<Void, Never>? = lock.withLock {
                if let existing = continuation {
                    continuation = nil
                    signaled = true
                    return existing
                }
                signaled = true
                return nil
            }
            cont?.resume()
        }

        func wait() async {
            await withCheckedContinuation { continuation in
                let shouldResumeImmediately: Bool = lock.withLock {
                    if signaled {
                        return true
                    }
                    self.continuation = continuation
                    return false
                }
                if shouldResumeImmediately {
                    continuation.resume()
                }
            }
        }
    }

    private final class MockState: @unchecked Sendable {
        private let lock = NSLock()
        private var _connected: Bool
        private var _ready: Bool
        private var _writes: [Int] = []
        private var _flipReadyFalseOnWrite: Bool

        init(connected: Bool = true, ready: Bool = true, flipReadyFalseOnWrite: Bool = false) {
            self._connected = connected
            self._ready = ready
            self._flipReadyFalseOnWrite = flipReadyFalseOnWrite
        }

        var connected: Bool {
            get { lock.withLock { _connected } }
            set { lock.withLock { _connected = newValue } }
        }

        var ready: Bool {
            get { lock.withLock { _ready } }
            set { lock.withLock { _ready = newValue } }
        }

        var writes: [Int] {
            lock.withLock { _writes }
        }

        func recordWrite(_ id: Int) {
            lock.withLock {
                _writes.append(id)
                if _flipReadyFalseOnWrite {
                    _ready = false
                }
            }
        }
    }

    func testWritesImmediatelyWhenReady() async throws {
        let gate = WriteWithoutResponseGate()
        let state = MockState(connected: true, ready: true)

        try await gate.performWrite(
            isConnected: { state.connected },
            isReady: { state.ready },
            write: { state.recordWrite(1) }
        )

        XCTAssertEqual(state.writes, [1])
        let pending = await gate.pendingWaiterCount
        XCTAssertEqual(pending, 0)
    }

    func testThrowsWhenDisconnected() async {
        let gate = WriteWithoutResponseGate()
        let state = MockState(connected: false, ready: true)

        do {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                write: { state.recordWrite(1) }
            )
            XCTFail("Expected noConnectionToPeripheralExists")
        } catch BluetoothError.noConnectionToPeripheralExists {
            XCTAssertTrue(state.writes.isEmpty)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }

    func testWaitsUntilSignalReadyAndPreservesFIFOOrder() async throws {
        let gate = WriteWithoutResponseGate(maxReadinessWaitNanoseconds: nil)
        let state = MockState(connected: true, ready: false, flipReadyFalseOnWrite: true)
        let firstEnqueued = AsyncSignal()
        let secondEnqueued = AsyncSignal()

        let write1 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { firstEnqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await firstEnqueued.wait()

        let write2 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { secondEnqueued.signal() },
                write: { state.recordWrite(2) }
            )
        }
        await secondEnqueued.wait()

        XCTAssertTrue(state.writes.isEmpty)
        let pendingBefore = await gate.pendingWaiterCount
        XCTAssertEqual(pendingBefore, 2)

        // First ready callback should only unblock write 1 (which flips ready back to false).
        state.ready = true
        await gate.signalReady()
        try await write1.value
        XCTAssertEqual(state.writes, [1])

        let pendingAfterFirst = await gate.pendingWaiterCount
        XCTAssertEqual(pendingAfterFirst, 1)

        // Second ready callback unblocks write 2.
        state.ready = true
        await gate.signalReady()
        try await write2.value
        XCTAssertEqual(state.writes, [1, 2])
    }

    func testCascadesToNextWaiterWhenPeripheralRemainsReady() async throws {
        let gate = WriteWithoutResponseGate(maxReadinessWaitNanoseconds: nil)
        let state = MockState(connected: true, ready: false, flipReadyFalseOnWrite: false)
        let firstEnqueued = AsyncSignal()
        let secondEnqueued = AsyncSignal()

        let write1 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { firstEnqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await firstEnqueued.wait()

        let write2 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { secondEnqueued.signal() },
                write: { state.recordWrite(2) }
            )
        }
        await secondEnqueued.wait()

        // Single ready signal should drain both waiters because ready stays true after write 1.
        state.ready = true
        await gate.signalReady()

        try await write1.value
        try await write2.value
        XCTAssertEqual(state.writes, [1, 2])
    }

    func testFlushUnblocksWaitingWritesWithError() async {
        let gate = WriteWithoutResponseGate(maxReadinessWaitNanoseconds: nil)
        let state = MockState(connected: true, ready: false)
        let enqueued = AsyncSignal()

        let writeTask = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { enqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await enqueued.wait()

        await gate.flush(error: BluetoothError.operationCancelled)

        do {
            try await writeTask.value
            XCTFail("Expected operationCancelled")
        } catch BluetoothError.operationCancelled {
            XCTAssertTrue(state.writes.isEmpty)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }

    func testTaskCancellationUnblocksOnlyCancelledWaiter() async throws {
        let gate = WriteWithoutResponseGate(maxReadinessWaitNanoseconds: nil)
        let state = MockState(connected: true, ready: false)
        let firstEnqueued = AsyncSignal()
        let secondEnqueued = AsyncSignal()

        let write1 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { firstEnqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await firstEnqueued.wait()

        let write2 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { secondEnqueued.signal() },
                write: { state.recordWrite(2) }
            )
        }
        await secondEnqueued.wait()

        write1.cancel()

        do {
            try await write1.value
            XCTFail("Expected CancellationError")
        } catch is CancellationError {
            // Expected
        }

        state.ready = true
        await gate.signalReady()
        try await write2.value
        XCTAssertEqual(state.writes, [2])
    }

    func testSpuriousReadySignalKeepsWaiterQueuedUntilActuallyReady() async throws {
        let gate = WriteWithoutResponseGate(maxReadinessWaitNanoseconds: nil)
        let state = MockState(connected: true, ready: false)
        let firstEnqueued = AsyncSignal()
        let secondEnqueued = AsyncSignal()
        let enqueueCount = MockState(connected: true, ready: true)

        let writeTask = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: {
                    enqueueCount.recordWrite(1)
                    if enqueueCount.writes.count == 1 {
                        firstEnqueued.signal()
                    } else {
                        secondEnqueued.signal()
                    }
                },
                write: { state.recordWrite(1) }
            )
        }
        await firstEnqueued.wait()

        // Signal while ready is still false; waiter should re-enqueue without writing.
        await gate.signalReady()
        await secondEnqueued.wait()
        XCTAssertTrue(state.writes.isEmpty)

        state.ready = true
        await gate.signalReady()
        try await writeTask.value
        XCTAssertEqual(state.writes, [1])
    }

    func testThrowsNoConnectionWhenDisconnectedWhileWaiting() async {
        let gate = WriteWithoutResponseGate(maxReadinessWaitNanoseconds: nil)
        let state = MockState(connected: true, ready: false)
        let enqueued = AsyncSignal()

        let writeTask = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { enqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await enqueued.wait()

        state.connected = false
        await gate.signalReady()

        do {
            try await writeTask.value
            XCTFail("Expected noConnectionToPeripheralExists")
        } catch BluetoothError.noConnectionToPeripheralExists {
            XCTAssertTrue(state.writes.isEmpty)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }

    func testRecoversViaReadinessMonitorWhenDelegateCallbackIsMissed() async throws {
        let gate = WriteWithoutResponseGate(readinessPollIntervalNanoseconds: 5_000_000)
        let state = MockState(connected: true, ready: false)
        let enqueued = AsyncSignal()

        let writeTask = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { enqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await enqueued.wait()

        // Flip ready to true without invoking signalReady() to simulate a dropped CoreBluetooth callback.
        state.ready = true

        try await writeTask.value
        XCTAssertEqual(state.writes, [1])
    }

    func testBoundedReadinessWaitProceedsInFIFOOrderWhenStuckNotReady() async throws {
        final class FakeClock: @unchecked Sendable {
            private let lock = NSLock()
            private var _now: UInt64 = 1_000_000_000
            var now: UInt64 {
                get { lock.withLock { _now } }
                set { lock.withLock { _now = newValue } }
            }
        }

        let clock = FakeClock()
        let gate = WriteWithoutResponseGate(
            readinessPollIntervalNanoseconds: 0,
            maxReadinessWaitNanoseconds: 200_000_000,
            nowNanoseconds: { clock.now }
        )
        let state = MockState(connected: true, ready: false)
        let firstEnqueued = AsyncSignal()
        let secondEnqueued = AsyncSignal()

        let write1 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { firstEnqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await firstEnqueued.wait()

        let write2 = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { secondEnqueued.signal() },
                write: { state.recordWrite(2) }
            )
        }
        await secondEnqueued.wait()

        // Before 200ms bound, neither waiter writes.
        clock.now += 150_000_000
        _ = await gate.pollHeadReadinessForTesting()
        XCTAssertTrue(state.writes.isEmpty)

        // At 200ms, only waiter 1 proceeds; waiter 2 remains paced for another 200ms.
        clock.now += 50_000_000
        _ = await gate.pollHeadReadinessForTesting()
        try await write1.value
        XCTAssertEqual(state.writes, [1])
        let pendingAfterFirst = await gate.pendingWaiterCount
        XCTAssertEqual(pendingAfterFirst, 1)

        // 100ms after waiter 1 proceeded, waiter 2 is still paced.
        clock.now += 100_000_000
        _ = await gate.pollHeadReadinessForTesting()
        XCTAssertEqual(state.writes, [1])

        // 200ms after waiter 1 proceeded, waiter 2 proceeds.
        clock.now += 100_000_000
        _ = await gate.pollHeadReadinessForTesting()
        try await write2.value
        XCTAssertEqual(state.writes, [1, 2])
    }

    func testBoundedReadinessWaitDoesNotWriteIfDisconnected() async {
        final class FakeClock: @unchecked Sendable {
            private let lock = NSLock()
            private var _now: UInt64 = 1_000_000_000
            var now: UInt64 {
                get { lock.withLock { _now } }
                set { lock.withLock { _now = newValue } }
            }
        }

        let clock = FakeClock()
        let gate = WriteWithoutResponseGate(
            readinessPollIntervalNanoseconds: 0,
            maxReadinessWaitNanoseconds: 200_000_000,
            nowNanoseconds: { clock.now }
        )
        let state = MockState(connected: true, ready: false)
        let enqueued = AsyncSignal()

        let writeTask = Task {
            try await gate.performWrite(
                isConnected: { state.connected },
                isReady: { state.ready },
                onWaiterEnqueued: { enqueued.signal() },
                write: { state.recordWrite(1) }
            )
        }
        await enqueued.wait()

        state.connected = false
        clock.now += 300_000_000
        _ = await gate.pollHeadReadinessForTesting()

        do {
            try await writeTask.value
            XCTFail("Expected noConnectionToPeripheralExists")
        } catch BluetoothError.noConnectionToPeripheralExists {
            XCTAssertTrue(state.writes.isEmpty)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }
}
