#if canImport(CloudKit)
  import CloudKit
  import ConcurrencyExtras
  import SQLiteData
  import Testing

  extension BaseCloudKitTests {
    @MainActor
    final class CancelOperationsTests: BaseCloudKitTests, @unchecked Sendable {
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func cancelsBothEngines() async throws {
        await syncEngine.cancelOperations().value

        #expect(syncEngine.private._cancelOperationsCount.value == 1)
        #expect(syncEngine.shared._cancelOperationsCount.value == 1)
        #expect(syncEngine.isRunning)
      }

      // NB: An expiration handler has one synchronous step to do both in.
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func cancelThenStopReachesTheEnginesStopDrops() async throws {
        let (privateSyncEngine, sharedSyncEngine) = (syncEngine.private, syncEngine.shared)

        let cancellation = syncEngine.cancelOperations()
        syncEngine.stop()
        #expect(!syncEngine.isRunning)
        await cancellation.value

        #expect(privateSyncEngine._cancelOperationsCount.value == 1)
        #expect(sharedSyncEngine._cancelOperationsCount.value == 1)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func cancelKeepsStoppedEnginesAliveUntilItIsDone() async throws {
        weak let privateSyncEngine = syncEngine.private
        weak let sharedSyncEngine = syncEngine.shared
        let gate = AsyncStream<Void>.makeStream()
        syncEngine.private._onCancelOperations.setValue { for await _ in gate.stream {} }
        syncEngine.shared._onCancelOperations.setValue { for await _ in gate.stream {} }

        let cancellation = syncEngine.cancelOperations()
        syncEngine.stop()
        await Task.megaYield()
        #expect(privateSyncEngine != nil)
        #expect(sharedSyncEngine != nil)

        gate.continuation.finish()
        await cancellation.value
        await Task.megaYield()
        #expect(privateSyncEngine == nil)
        #expect(sharedSyncEngine == nil)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func cancelReachesStoppedEnginesThatAnOperationKeepsAlive() async throws {
        // NB: What a fetch in flight does to a real engine.
        let inFlight = syncEngine.private
        syncEngine.stop()

        await syncEngine.cancelOperations().value

        #expect(inFlight._cancelOperationsCount.value == 1)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func stopDoesNotKeepIdleEnginesAlive() async throws {
        weak let privateSyncEngine = syncEngine.private
        weak let sharedSyncEngine = syncEngine.shared

        syncEngine.stop()

        #expect(privateSyncEngine == nil)
        #expect(sharedSyncEngine == nil)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func cancelBeforeARestartLeavesTheNewEnginesAlone() async throws {
        let inFlight = syncEngine.private
        syncEngine.stop()

        let cancellation = syncEngine.cancelOperations()
        try await syncEngine.start()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)
        await cancellation.value

        #expect(inFlight._cancelOperationsCount.value == 1)
        #expect(syncEngine.private !== inFlight)
        #expect(syncEngine.private._cancelOperationsCount.value == 0)
        #expect(syncEngine.shared._cancelOperationsCount.value == 0)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aCancelledSaveIsQueuedAgain() async throws {
        try await userDatabase.userWrite { db in
          try db.seed { RemindersList(id: 1, title: "Personal") }
        }
        let recordID = RemindersList.recordID(for: 1)
        let batch = await syncEngine.nextRecordZoneChangeBatch(syncEngine: syncEngine.private)
        let record = try #require(batch?.recordsToSave.first)
        #expect(syncEngine.private.state.pendingRecordZoneChanges.isEmpty)

        await syncEngine.handleSentRecordZoneChanges(
          failedRecordSaves: [(record: record, error: CKError(.operationCancelled))],
          syncEngine: syncEngine.private
        )

        #expect(syncEngine.private.state.pendingRecordZoneChanges == [.saveRecord(recordID)])
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(try syncEngine.private.database.record(for: recordID).recordID == recordID)
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aCancelledDeleteIsQueuedAgain() async throws {
        try await userDatabase.userWrite { db in
          try db.seed { RemindersList(id: 1, title: "Personal") }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await userDatabase.userWrite { db in
          try RemindersList.find(1).delete().execute(db)
        }
        let recordID = RemindersList.recordID(for: 1)
        // NB: What a send in flight has taken from the state.
        syncEngine.private.state.remove(pendingRecordZoneChanges: [.deleteRecord(recordID)])

        await syncEngine.handleSentRecordZoneChanges(
          failedRecordDeletes: [recordID: CKError(.operationCancelled)],
          syncEngine: syncEngine.private
        )

        #expect(syncEngine.private.state.pendingRecordZoneChanges == [.deleteRecord(recordID)])
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        #expect(throws: CKError.self) {
          try self.syncEngine.private.database.record(for: recordID)
        }
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aCancelledChangeGivesWayToANewerOneOfTheSameRecord() async throws {
        let (first, second) = (RemindersList.recordID(for: 1), RemindersList.recordID(for: 2))
        try await userDatabase.userWrite { db in
          try db.seed { RemindersList(id: 1, title: "Put back") }
        }
        syncEngine.private.state.add(pendingRecordZoneChanges: [.deleteRecord(second)])

        await syncEngine.handleSentRecordZoneChanges(
          failedRecordSaves: [
            (
              record: CKRecord(recordType: RemindersList.tableName, recordID: second),
              error: CKError(.operationCancelled)
            )
          ],
          failedRecordDeletes: [first: CKError(.operationCancelled)],
          syncEngine: syncEngine.private
        )

        #expect(
          syncEngine.private.state.pendingRecordZoneChanges == [
            .saveRecord(first), .deleteRecord(second),
          ]
        )
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
      }
    }
  }
#endif
