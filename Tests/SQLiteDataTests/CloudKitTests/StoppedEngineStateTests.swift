#if canImport(CloudKit)
  import CloudKit
  import ConcurrencyExtras
  import GRDB
  import SQLiteData
  import Testing

  extension BaseCloudKitTests {
    @MainActor
    final class StoppedEngineStateTests: BaseCloudKitTests, @unchecked Sendable {
      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aStoppedEngineThatLostABatchCannotSaveItsState() async throws {
        let stopped = syncEngine.private
        try await saveState("before", from: stopped)
        syncEngine.stop()

        try await whileTheDatabaseRefuses {
          await fetchAList(with: stopped)
        }
        try await saveState("past the lost batch", from: stopped)

        #expect(try await savedState() == "before")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aBatchLostJustBeforeTheStopCountsToo() async throws {
        let stopped = syncEngine.private
        try await saveState("before", from: stopped)

        try await whileTheDatabaseRefuses {
          await fetchAList(with: stopped)
        }
        syncEngine.stop()
        try await saveState("past the lost batch", from: stopped)

        #expect(try await savedState() == "before")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aLostDeletionCountsToo() async throws {
        let stopped = syncEngine.private
        try await userDatabase.userWrite { db in
          try db.seed { RemindersList(id: 1, title: "Personal") }
        }
        try await syncEngine.processPendingRecordZoneChanges(scope: .private)
        try await saveState("before", from: stopped)
        syncEngine.stop()

        try await whileTheDatabaseRefuses {
          await syncEngine.handleEvent(
            .fetchedRecordZoneChanges(
              modifications: [],
              deletions: [(RemindersList.recordID(for: 1), RemindersList.tableName)]
            ),
            syncEngine: stopped
          )
        }
        try await saveState("past the lost batch", from: stopped)

        #expect(try await savedState() == "before")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aLostDatabaseChangeCountsToo() async throws {
        let stopped = syncEngine.private
        try await saveState("before", from: stopped)
        syncEngine.stop()

        try await whileTheDatabaseRefuses {
          await syncEngine.handleEvent(
            .fetchedDatabaseChanges(
              modifications: [],
              deletions: [(syncEngine.defaultZone.zoneID, .deleted)]
            ),
            syncEngine: stopped
          )
        }
        try await saveState("past the lost change", from: stopped)

        #expect(try await savedState() == "before")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aRunningEngineGoesOnSavingItsState() async throws {
        try await saveState("before", from: syncEngine.private)

        try await whileTheDatabaseRefuses {
          await fetchAList(with: syncEngine.private)
        }
        try await saveState("after", from: syncEngine.private)

        #expect(try await savedState() == "after")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func aStoppedEngineThatLostNothingGoesOnSavingItsState() async throws {
        let stopped = syncEngine.private
        syncEngine.stop()

        await fetchAList(with: stopped)
        try await saveState("after", from: stopped)

        #expect(try await savedState() == "after")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      @Test func theEngineStartedAfterItSavesItsOwn() async throws {
        let stopped = syncEngine.private
        syncEngine.stop()
        try await whileTheDatabaseRefuses {
          await fetchAList(with: stopped)
        }
        try await syncEngine.start()
        try await syncEngine.processPendingDatabaseChanges(scope: .private)

        try await saveState("the new engine", from: syncEngine.private)
        try await saveState("the old engine", from: stopped)

        #expect(try await savedState() == "the new engine")
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      private func fetchAList(with engine: MockSyncEngine) async {
        let record = CKRecord(
          recordType: RemindersList.tableName,
          recordID: RemindersList.recordID(for: 7)
        )
        record.setValue(7, forKey: "id", at: 0)
        record.setValue("Fetched", forKey: "title", at: 0)
        await syncEngine.handleEvent(
          .fetchedRecordZoneChanges(modifications: [record], deletions: []),
          syncEngine: engine
        )
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      private func saveState(_ name: String, from engine: MockSyncEngine) async throws {
        let json = #"{"data":"\#(Data(name.utf8).base64EncodedString())"}"#
        await syncEngine.handleEvent(
          .stateUpdate(
            stateSerialization: try JSONDecoder()
              .decode(CKSyncEngine.State.Serialization.self, from: Data(json.utf8))
          ),
          syncEngine: engine
        )
      }

      @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
      private func savedState() async throws -> String? {
        try await syncEngine.metadatabase.read { db in
          let state = try Data.fetchOne(
            db,
            sql: """
              SELECT "data" FROM "sqlitedata_icloud_stateSerialization" WHERE "scope" = ?
              """,
            arguments: ["\(CKDatabase.Scope.private.rawValue)"]
          )
          guard let state else { return nil }
          let json = try JSONDecoder().decode([String: String].self, from: state)
          return json["data"].flatMap { Data(base64Encoded: $0) }
            .map { String(decoding: $0, as: UTF8.self) }
        }
      }

      // NB: Refuses every write whole, as a database suspended with the app does.
      private func whileTheDatabaseRefuses(
        _ operation: () async -> Void
      ) async throws {
        let refusal = Refusal()
        userDatabase.database.add(transactionObserver: refusal, extent: .databaseLifetime)
        await withKnownIssue { await operation() }
        userDatabase.database.remove(transactionObserver: refusal)
      }
    }
  }

  private final class Refusal: TransactionObserver {
    func observes(eventsOfKind eventKind: DatabaseEventKind) -> Bool { true }
    func databaseDidChange(with event: DatabaseEvent) {}
    func databaseWillCommit() throws { throw DatabaseError(resultCode: .SQLITE_ABORT) }
    func databaseDidCommit(_ db: Database) {}
    func databaseDidRollback(_ db: Database) {}
  }
#endif
