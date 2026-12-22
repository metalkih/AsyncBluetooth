//  Copyright (c) 2021 Manuel Fernandez-Peix Perez. All rights reserved.

import Foundation

/// Serializes `writeWithoutResponse` operations in FIFO order and coordinates suspension
/// with `CBPeripheral.canSendWriteWithoutResponse` and `peripheralIsReady(toSendWriteWithoutResponse:)`.
actor WriteWithoutResponseGate: FlushableExecutor {

    private struct Waiter {
        let id: UUID
        let isConnected: @Sendable () -> Bool
        let isReady: @Sendable () -> Bool
        let continuation: CheckedContinuation<Void, Error>
    }

    private let readinessPollIntervalNanoseconds: UInt64
    private var waiters: [Waiter] = []
    private var activeWaiterID: UUID?
    private var flushGeneration: UInt64 = 0
    private var lastFlushError: Error?
    private var readinessMonitorTask: Task<Void, Never>?

    init(readinessPollIntervalNanoseconds: UInt64 = 50_000_000) {
        self.readinessPollIntervalNanoseconds = readinessPollIntervalNanoseconds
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

            try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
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
                        continuation.resume(returning: ())
                        return
                    }

                    let waiter = Waiter(
                        id: waiterID,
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
                    self.wakeNextIfPossible()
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

            prioritizeRequeue = true
        }
    }

    func signalReady() {
        self.wakeNextIfPossible()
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

    private func wakeNextIfPossible() {
        guard self.activeWaiterID == nil, !self.waiters.isEmpty else {
            return
        }
        let next = self.waiters.removeFirst()
        self.activeWaiterID = next.id
        next.continuation.resume(returning: ())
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
    /// especially on shared peripheral handles. Poll lazily only while waiters exist.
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

    private func pollHeadReadiness() -> Bool {
        guard let head = self.waiters.first else {
            self.readinessMonitorTask = nil
            return false
        }
        if self.activeWaiterID == nil && (!head.isConnected() || head.isReady()) {
            self.wakeNextIfPossible()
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
