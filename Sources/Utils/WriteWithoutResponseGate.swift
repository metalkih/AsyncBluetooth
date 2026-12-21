//  Copyright (c) 2021 Manuel Fernandez-Peix Perez. All rights reserved.

import Foundation

/// Serializes `writeWithoutResponse` operations in FIFO order and coordinates suspension
/// with `CBPeripheral.canSendWriteWithoutResponse` and `peripheralIsReady(toSendWriteWithoutResponse:)`.
actor WriteWithoutResponseGate: FlushableExecutor {

    private struct Waiter {
        let id: UUID
        let continuation: CheckedContinuation<Void, Error>
    }

    private var waiters: [Waiter] = []
    private var activeWaiterID: UUID?
    private var flushGeneration: UInt64 = 0
    private var lastFlushError: Error?

    var pendingWaiterCount: Int {
        self.waiters.count
    }

    func performWrite(
        isConnected: @Sendable () -> Bool,
        isReady: @Sendable () -> Bool,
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

                    let waiter = Waiter(id: waiterID, continuation: continuation)
                    if prioritizeRequeue {
                        self.waiters.insert(waiter, at: 0)
                    } else {
                        self.waiters.append(waiter)
                    }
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
    }

    func flush(error: Error) async {
        self.flushGeneration &+= 1
        self.lastFlushError = error
        self.activeWaiterID = nil

        let currentWaiters = self.waiters
        self.waiters.removeAll()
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
        waiter.continuation.resume(throwing: CancellationError())
    }
}
