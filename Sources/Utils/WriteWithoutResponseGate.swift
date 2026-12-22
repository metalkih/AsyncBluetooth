//  Copyright (c) 2021 Manuel Fernandez-Peix Perez. All rights reserved.

import Foundation

/// Serializes `writeWithoutResponse` operations in FIFO order and coordinates suspension
/// with `CBPeripheral.canSendWriteWithoutResponse` and `peripheralIsReady(toSendWriteWithoutResponse:)`.
actor WriteWithoutResponseGate: FlushableExecutor {

    private struct Waiter {
        let id: UUID
        let enqueuedAtNanoseconds: UInt64
        let isConnected: @Sendable () -> Bool
        let isReady: @Sendable () -> Bool
        let continuation: CheckedContinuation<WakeReason, Error>
    }

    private enum WakeReason: Sendable {
        case readySignal
        case readinessWaitBoundReached
    }

    private let readinessPollIntervalNanoseconds: UInt64
    private let maxReadinessWaitNanoseconds: UInt64?
    private let nowNanoseconds: @Sendable () -> UInt64
    private var waiters: [Waiter] = []
    private var activeWaiterID: UUID?
    private var lastBoundedProceedNanoseconds: UInt64 = 0
    private var flushGeneration: UInt64 = 0
    private var lastFlushError: Error?
    private var readinessMonitorTask: Task<Void, Never>?

    /// - Parameters:
    ///   - readinessPollIntervalNanoseconds: Lazy polling interval while waiters are queued (default 50ms).
    ///   - maxReadinessWaitNanoseconds: Upper bound to wait when `canSendWriteWithoutResponse` stays `false`
    ///     despite the link remaining connected (default 200ms). On iOS, especially in background mode or on
    ///     shared peripheral handles, `bluetoothd` can delay or drop `peripheralIsReady(toSendWriteWithoutResponse:)`
    ///     even after the controller has already completed prior packets (`HCI NumCompletedPkts` in ~35–90ms).
    ///     Pass `nil` to disable the bounded-wait escape valve.
    ///   - nowNanoseconds: Monotonic nanosecond clock for deterministic testing.
    init(
        readinessPollIntervalNanoseconds: UInt64 = 50_000_000,
        maxReadinessWaitNanoseconds: UInt64? = 200_000_000,
        nowNanoseconds: @escaping @Sendable () -> UInt64 = { DispatchTime.now().uptimeNanoseconds }
    ) {
        self.readinessPollIntervalNanoseconds = readinessPollIntervalNanoseconds
        self.maxReadinessWaitNanoseconds = maxReadinessWaitNanoseconds
        self.nowNanoseconds = nowNanoseconds
    }

    var pendingWaiterCount: Int {
        self.waiters.count
    }

    func performWrite(
        isConnected: @Sendable @escaping () -> Bool,
        isReady: @Sendable @escaping () -> Bool,
        onWaiterEnqueued: (@Sendable () -> Void)? = nil,
        write: @Sendable () -> Void
    ) async throws {
        guard isConnected() else {
            throw BluetoothError.noConnectionToPeripheralExists
        }
        try Task.checkCancellation()

        if self.activeWaiterID == nil && self.waiters.isEmpty && isReady() {
            write()
            return
        }

        var prioritizeRequeue = false
        let initialEnqueuedAt = self.nowNanoseconds()

        while true {
            guard isConnected() else {
                throw BluetoothError.noConnectionToPeripheralExists
            }
            try Task.checkCancellation()

            if self.activeWaiterID == nil && self.waiters.isEmpty && isReady() {
                write()
                return
            }

            let waiterID = UUID()
            let capturedGeneration = self.flushGeneration

            let wakeReason: WakeReason = try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<WakeReason, Error>) in
                    if !isConnected() {
                        continuation.resume(throwing: BluetoothError.noConnectionToPeripheralExists)
                        return
                    }
                    if Task.isCancelled {
                        continuation.resume(throwing: CancellationError())
                        return
                    }
                    if self.activeWaiterID == nil && self.waiters.isEmpty && isReady() {
                        self.activeWaiterID = waiterID
                        continuation.resume(returning: .readySignal)
                        return
                    }

                    let waiter = Waiter(
                        id: waiterID,
                        enqueuedAtNanoseconds: initialEnqueuedAt,
                        isConnected: isConnected,
                        isReady: isReady,
                        continuation: continuation
                    )
                    if prioritizeRequeue {
                        self.waiters.insert(waiter, at: 0)
                    } else {
                        self.waiters.append(waiter)
                    }
                    self.startReadinessMonitorIfNeeded()
                    onWaiterEnqueued?()
                }
            } onCancel: {
                Task { [weak self] in
                    await self?.cancelWaiter(id: waiterID)
                }
            }

            let wasActive = (self.activeWaiterID == waiterID)
            defer {
                if wasActive && self.activeWaiterID == waiterID {
                    self.activeWaiterID = nil
                }
                if isConnected() && isReady() {
                    self.wakeNextIfPossible(reason: .readySignal)
                }
                self.stopReadinessMonitorIfIdle()
            }

            if self.flushGeneration != capturedGeneration {
                throw self.lastFlushError ?? BluetoothError.operationCancelled
            }
            guard isConnected() else {
                throw BluetoothError.noConnectionToPeripheralExists
            }
            try Task.checkCancellation()

            if isReady() {
                write()
                return
            }

            if wakeReason == .readinessWaitBoundReached {
                self.lastBoundedProceedNanoseconds = self.nowNanoseconds()
                write()
                return
            }

            prioritizeRequeue = true
        }
    }

    func signalReady() {
        self.wakeNextIfPossible(reason: .readySignal)
        self.stopReadinessMonitorIfIdle()
    }

    func flush(error: Error) async {
        self.flushGeneration &+= 1
        self.lastFlushError = error
        self.activeWaiterID = nil

        let currentWaiters = self.waiters
        self.waiters.removeAll()
        self.stopReadinessMonitorIfIdle()
        for waiter in currentWaiters {
            waiter.continuation.resume(throwing: error)
        }
    }

    private func wakeNextIfPossible(reason: WakeReason) {
        guard self.activeWaiterID == nil, !self.waiters.isEmpty else {
            return
        }
        let next = self.waiters.removeFirst()
        self.activeWaiterID = next.id
        next.continuation.resume(returning: reason)
    }

    private func cancelWaiter(id: UUID) {
        guard let index = self.waiters.firstIndex(where: { $0.id == id }) else {
            return
        }
        let waiter = self.waiters.remove(at: index)
        self.stopReadinessMonitorIfIdle()
        waiter.continuation.resume(throwing: CancellationError())
    }

    /// CoreBluetooth occasionally updates `canSendWriteWithoutResponse` back to `true` after
    /// link-layer completion without delivering `peripheralIsReady(toSendWriteWithoutResponse:)`,
    /// or leaves `canSendWriteWithoutResponse` stuck `false` in background mode / shared handles.
    /// Poll lazily only while waiters exist.
    private func startReadinessMonitorIfNeeded() {
        guard self.readinessMonitorTask == nil,
              self.readinessPollIntervalNanoseconds > 0,
              !self.waiters.isEmpty else {
            return
        }
        let interval = self.readinessPollIntervalNanoseconds
        self.readinessMonitorTask = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(nanoseconds: interval)
                guard !Task.isCancelled, let self else { return }
                let shouldContinue = await self.pollHeadReadiness()
                if !shouldContinue {
                    return
                }
            }
        }
    }

    func pollHeadReadinessForTesting() -> Bool {
        self.pollHeadReadiness()
    }

    private func pollHeadReadiness() -> Bool {
        guard let head = self.waiters.first else {
            self.readinessMonitorTask = nil
            return false
        }
        if self.activeWaiterID == nil {
            if !head.isConnected() || head.isReady() {
                self.wakeNextIfPossible(reason: .readySignal)
            } else if let maxWait = self.maxReadinessWaitNanoseconds {
                let now = self.nowNanoseconds()
                let waitBaseline = max(head.enqueuedAtNanoseconds, self.lastBoundedProceedNanoseconds)
                if now >= waitBaseline && (now - waitBaseline) >= maxWait {
                    self.wakeNextIfPossible(reason: .readinessWaitBoundReached)
                }
            }
        }
        if self.waiters.isEmpty {
            self.readinessMonitorTask = nil
            return false
        }
        return true
    }

    private func stopReadinessMonitorIfIdle() {
        guard self.waiters.isEmpty else { return }
        self.readinessMonitorTask?.cancel()
        self.readinessMonitorTask = nil
    }
}
