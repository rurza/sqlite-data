#if canImport(CloudKit)
  public import CloudKit
  package import ConcurrencyExtras
  import Dependencies
  public import GRDB
  public import IssueReporting
  import OrderedCollections
  public import OSLog
  import Observation
  public import StructuredQueries
  import StructuredQueriesSQLite
  #if EXCLUDE_EXPORTS
    public import StructuredQueriesSQLiteCore
  #endif
  import SwiftData
  import TabularData

  #if canImport(UIKit)
    import UIKit
  #endif

  /// An object that manages the synchronization of local and remote SQLite data.
  ///
  /// See <doc:CloudKitSync> for more information.
  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  public final class SyncEngine: Observable, Sendable {
    package let userDatabase: UserDatabase
    package let logger: Logger
    package let metadatabase: any DatabaseWriter
    package let tables: [any SynchronizableTable]
    package let privateTables: [any SynchronizableTable]
    let tablesByName: [String: any SynchronizableTable]
    package let tablesByOrder: [String: Int]
    let foreignKeysByTableName: [String: [ForeignKey]]
    package let syncEngines = LockIsolated<SyncEngines>(SyncEngines())
    /// The engines ``stop()`` dropped that something else still holds, which is what an operation
    /// in flight does. Held weakly, so that an idle engine is let go of and never syncs again.
    private let stoppedSyncEngines = LockIsolated<[WeakSyncEngine]>([])
    /// The engines with a fetched change the database refused. Once such an engine is stopped, its
    /// state is not saved again: see ``canSaveState(of:)``.
    private let syncEnginesWithLostChanges = LockIsolated<[WeakSyncEngine]>([])
    package let defaultZone: CKRecordZone
    package let delegate: (any SyncEngineDelegate)?
    /// The parents of rows of a table that references itself that were sent again, in this
    /// process, because CloudKit refused a row for lacking them. A parent is sent again once: a
    /// second refusal sets the row loose instead.
    let resentParentRecordIDs = LockIsolated<Set<CKRecord.ID>>([])
    let defaultSyncEngines:
      @Sendable (any DatabaseReader, SyncEngine)
        -> (private: any SyncEngineProtocol, shared: any SyncEngineProtocol)
    package let container: any CloudContainer
    let dataManager = Dependency(\.dataManager)
    let uuid = Dependency(\.uuid)
    private let observationRegistrar = ObservationRegistrar()
    private let notificationsObserver = LockIsolated<(any NSObjectProtocol)?>(nil)
    private let pendingRecordZoneChangesObserver =
      LockIsolated<PendingRecordZoneChangesObserver?>(nil)
    private let hasUncommittedPendingRecordZoneChanges = LockIsolated(false)
    private let activityCounts = LockIsolated(ActivityCounts())
    private let startTask = LockIsolated<Task<Void, Never>?>(nil)
    private let quotaExceeded = LockIsolated([CKDatabase.Scope.private: false, .shared: false])
    #if DEBUG && canImport(DeveloperToolsSupport)
      private let previewTimerTask = LockIsolated<Task<Void, Never>?>(nil)
    #endif

    /// The error message used when a write occurs to a record for which the current user does not
    /// have permission.
    ///
    /// This error is thrown from any database write to a row for which the current user does
    /// not have permissions to write, as determined by its `CKShare` (if applicable). To catch
    /// this error try casting it to `DatabaseError` and checking its message:
    ///
    /// ```swift
    /// do {
    ///   try await database.write { db in
    ///     Reminder.find(id)
    ///       .update { $0.title = "Personal" }
    ///       .execute(db)
    ///   }
    /// } catch let error as DatabaseError where error.message == SyncEngine.writePermissionError {
    ///   // User does not have permission to write to this record.
    /// }
    /// ```
    public static let writePermissionError =
      "co.pointfree.SQLiteData.CloudKit.write-permission-error"
    public static let invalidRecordNameError =
      "co.pointfree.SQLiteData.CloudKit.invalid-record-name-error"

    /// Initialize a sync engine.
    ///
    /// - Parameters:
    ///   - database: The database to synchronize to CloudKit.
    ///   - tables: A list of tables that you want to synchronize _and_ that you want to be
    ///     shareable with other users on CloudKit.
    ///   - privateTables: A list of tables that you want to synchronize to CloudKit but that
    ///     you do not want to be shareable with other users.
    ///   - containerIdentifier: The container identifier in CloudKit to synchronize to. If omitted
    ///     the container will be determined from the entitlements of your app.
    ///   - defaultZone: The zone for all records to be stored in.
    ///   - startImmediately: Determines if the sync engine starts right away or requires an
    ///     explicit call to ``start()``. By default this argument is `true`.
    ///   - delegate: A delegate object that can be notified of events and override default sync
    ///     engine behavior.
    ///   - logger: The logger used to log events in the sync engine. By default a `.disabled`
    ///     logger is used, which means logs are not printed.
    public convenience init<
      each T1: PrimaryKeyedTable & _SendableMetatype,
      each T2: PrimaryKeyedTable & _SendableMetatype
    >(
      for database: any DatabaseWriter,
      tables: repeat (each T1).Type,
      privateTables: repeat (each T2).Type,
      containerIdentifier: String? = nil,
      defaultZone: CKRecordZone = CKRecordZone(zoneName: "co.pointfree.SQLiteData.defaultZone"),
      startImmediately: Bool? = nil,
      delegate: (any SyncEngineDelegate)? = nil,
      logger: Logger = isTesting
        ? Logger(.disabled) : Logger(subsystem: "SQLiteData", category: "CloudKit")
    ) throws
    where
      repeat (each T1).PrimaryKey.QueryOutput: IdentifierStringConvertible,
      repeat (each T1).TableColumns.PrimaryColumn: WritableTableColumnExpression,
      repeat (each T2).PrimaryKey.QueryOutput: IdentifierStringConvertible,
      repeat (each T2).TableColumns.PrimaryColumn: WritableTableColumnExpression
    {
      @Dependency(\.context) var context
      let containerIdentifier =
        containerIdentifier
        ?? ModelConfiguration(groupContainer: .automatic).cloudKitContainerIdentifier
        ?? (context != .live ? "container" : nil)
      var allTables: [any SynchronizableTable] = []
      var allPrivateTables: [any SynchronizableTable] = []
      for table in repeat each tables {
        allTables.append(SynchronizedTable(for: table))
      }
      for privateTable in repeat each privateTables {
        allPrivateTables.append(SynchronizedTable(for: privateTable))
      }
      let userDatabase = UserDatabase(database: database)

      guard context == .live
      else {
        let privateDatabase = MockCloudDatabase(databaseScope: .private)
        let sharedDatabase = MockCloudDatabase(databaseScope: .shared)
        let container = MockCloudContainer(
          containerIdentifier: containerIdentifier ?? "iCloud.co.pointfree.SQLiteData.Tests",
          privateCloudDatabase: privateDatabase,
          sharedCloudDatabase: sharedDatabase
        )
        privateDatabase.set(container: container)
        sharedDatabase.set(container: container)
        try self.init(
          container: container,
          defaultZone: defaultZone,
          defaultSyncEngines: { _, syncEngine in
            (
              private: MockSyncEngine(
                database: privateDatabase,
                parentSyncEngine: syncEngine,
                state: MockSyncEngineState()
              ),
              shared: MockSyncEngine(
                database: sharedDatabase,
                parentSyncEngine: syncEngine,
                state: MockSyncEngineState()
              )
            )
          },
          userDatabase: userDatabase,
          logger: logger,
          delegate: delegate,
          tables: allTables,
          privateTables: allPrivateTables
        )
        try setUpSyncEngine()
        if startImmediately ?? !isTesting {
          _ = try start()
        }
        return
      }

      guard let containerIdentifier else {
        throw SchemaError.noCloudKitContainer
      }

      let container = CKContainer(identifier: containerIdentifier)
      try self.init(
        container: container,
        defaultZone: defaultZone,
        defaultSyncEngines: { metadatabase, syncEngine in
          (
            private: CKSyncEngine(
              CKSyncEngine.Configuration(
                database: container.privateCloudDatabase,
                stateSerialization: try? metadatabase.read { db in
                  try StateSerialization
                    .find(#bind(.private))
                    .select(\.data)
                    .fetchOne(db)
                },
                delegate: syncEngine
              )
            ),
            shared: CKSyncEngine(
              CKSyncEngine.Configuration(
                database: container.sharedCloudDatabase,
                stateSerialization: try? metadatabase.read { db in
                  try StateSerialization
                    .find(#bind(.shared))
                    .select(\.data)
                    .fetchOne(db)
                },
                delegate: syncEngine
              )
            )
          )
        },
        userDatabase: userDatabase,
        logger: logger,
        delegate: delegate,
        tables: allTables,
        privateTables: allPrivateTables
      )
      try setUpSyncEngine()
      if startImmediately ?? !isTesting {
        _ = try start()
      }
    }

    package init(
      container: any CloudContainer,
      defaultZone: CKRecordZone,
      defaultSyncEngines:
        @escaping @Sendable (
          any DatabaseReader,
          SyncEngine
        ) -> (private: any SyncEngineProtocol, shared: any SyncEngineProtocol),
      userDatabase: UserDatabase,
      logger: Logger,
      delegate: (any SyncEngineDelegate)?,
      tables: [any SynchronizableTable],
      privateTables: [any SynchronizableTable] = []
    ) throws {
      let allTables = OrderedSet((tables + privateTables).map(HashableSynchronizedTable.init))
        .map(\.type)
      self.tables = allTables
      self.privateTables = privateTables
      self.delegate = delegate

      let foreignKeysByTableName = Dictionary(
        uniqueKeysWithValues: try userDatabase.read { db in
          try allTables.map { table -> (String, [ForeignKey]) in
            func open<T>(
              _: some SynchronizableTable<T>
            ) throws -> (String, [ForeignKey]) {
              (
                T.tableName,
                try PragmaForeignKeyList<T>
                  .join(PragmaTableInfo<T>.all) { $0.from.eq($1.name) }
                  .select {
                    ForeignKey.Columns(
                      table: $0.table,
                      from: $0.from,
                      to: $0.to,
                      onUpdate: $0.onUpdate,
                      onDelete: $0.onDelete,
                      isNotNull: $1.isNotNull
                    )
                  }
                  .fetchAll(db)
              )
            }
            return try open(table)
          }
        }
      )
      self.container = container
      self.defaultZone = defaultZone
      self.defaultSyncEngines = defaultSyncEngines
      self.userDatabase = userDatabase
      self.logger = logger
      self.metadatabase = try defaultMetadatabase(
        logger: logger,
        url: try URL.metadatabase(
          databasePath: userDatabase.path,
          containerIdentifier: container.containerIdentifier
        ),
        configuration: userDatabase.configuration
      )
      self.tablesByName = Dictionary(
        uniqueKeysWithValues: self.tables.map { ($0.base.tableName, $0) }
      )
      self.foreignKeysByTableName = foreignKeysByTableName
      tablesByOrder = try SQLiteData.tablesByOrder(
        userDatabase: userDatabase,
        tables: allTables,
        tablesByName: tablesByName
      )
      #if os(iOS)
        @Dependency(\.defaultNotificationCenter) var defaultNotificationCenter
        notificationsObserver.withValue {
          $0 = defaultNotificationCenter.addObserver(
            forName: UIApplication.willResignActiveNotification,
            object: nil,
            queue: nil
          ) { [syncEngines] _ in
            _ = Task { @MainActor in
              let taskIdentifier = UIApplication.shared.beginBackgroundTask()
              defer { UIApplication.shared.endBackgroundTask(taskIdentifier) }
              let (privateSyncEngine, sharedSyncEngine) = syncEngines.withValue {
                ($0.private, $0.shared)
              }
              try await privateSyncEngine?.sendChanges(CKSyncEngine.SendChangesOptions())
              try await sharedSyncEngine?.sendChanges(CKSyncEngine.SendChangesOptions())
            }
          }
        }
      #endif
      try validateSchema()
    }

    deinit {
      notificationsObserver.withValue {
        guard let observer = $0
        else { return }
        NotificationCenter.default.removeObserver(observer)
      }
    }

    nonisolated package func setUpSyncEngine() throws {
      try userDatabase.write { db in
        try setUpSyncEngine(writableDB: db)
      }
    }

    nonisolated package func setUpSyncEngine(writableDB db: Database) throws {
      let attachedMetadatabasePath: String? =
        try PragmaDatabaseList
        .where { $0.name.eq(String.sqliteDataCloudKitSchemaName) }
        .select(\.file)
        .fetchOne(db)
      if let attachedMetadatabasePath {
        let metadatabaseName =
          metadatabase.path.isEmpty
          ? try URL.metadatabase(
            databasePath: "",
            containerIdentifier: self.container.containerIdentifier
          )
          .lastPathComponent
          : URL(filePath: metadatabase.path).lastPathComponent
        let attachedMetadatabaseName =
          URL(string: attachedMetadatabasePath)?.lastPathComponent ?? ""
        @Dependency(\.context) var context
        if metadatabaseName != attachedMetadatabaseName
          && !(context == .preview && attachedMetadatabaseName.isEmpty)
        {
          throw SchemaError(
            reason: .metadatabaseMismatch(
              attachedPath: attachedMetadatabasePath,
              syncEngineConfiguredPath: metadatabase.path
            ),
            debugDescription: """
              Metadatabase attached in 'prepareDatabase' does not match metadatabase prepared in \
              'SyncEngine.init'. Are different CloudKit container identifiers being provided?
              """
          )
        }
      } else {
        try #sql(
          """
          ATTACH DATABASE \(bind: metadatabase.path) AS \(quote: .sqliteDataCloudKitSchemaName)
          """
        )
        .execute(db)
      }
      db.add(function: $currentTime)
      db.add(function: SyncEngine.$isSynchronizing)
      db.add(function: $didUpdate)
      db.add(function: $didDelete)
      db.add(function: $hasPermission)
      db.add(function: $currentZoneName)
      db.add(function: $currentOwnerName)

      let pendingRecordZoneChangesObserver = PendingRecordZoneChangesObserver(syncEngine: self)
      db.add(transactionObserver: pendingRecordZoneChangesObserver, extent: .observerLifetime)
      self.pendingRecordZoneChangesObserver.withValue { $0 = pendingRecordZoneChangesObserver }

      for trigger in SyncMetadata.callbackTriggers(for: self) {
        try trigger.execute(db)
      }

      for table in tables {
        try table.base.createTriggers(
          foreignKeysByTableName: foreignKeysByTableName,
          tablesByName: tablesByName,
          defaultZone: defaultZone,
          privateTables: privateTables,
          db: db
        )
      }
    }

    /// Starts the sync engine if it is stopped.
    ///
    /// When a sync engine is started it will upload all data stored locally that has not yet
    /// been synchronized to CloudKit, and will download all changes from CloudKit since the
    /// last time it synchronized.
    ///
    /// > Note: By default, sync engines start syncing when initialized.
    public func start() async throws {
      try await start().value
    }

    /// Determines if the sync engine is currently sending local changes to the CloudKit server.
    ///
    /// It is an observable value, which means if it is accessed in a SwiftUI view, or some other
    /// observable context, then the view will automatically re-render when the value changes. As
    /// such, it can be useful for displaying a progress view to indicate that work is currently
    /// being done to synchronize changes.
    public var isSendingChanges: Bool {
      sendingChangesCount > 0
    }

    /// Determines if the sync engine is currently processing changes being sent to the device
    /// from CloudKit.
    ///
    /// It is an observable value, which means if it is accessed in a SwiftUI view, or some other
    /// observable context, then the view will automatically re-render when the value changes. As
    /// such, it can be useful for displaying a progress view to indicate that work is currently
    /// being done to synchronize changes.
    public var isFetchingChanges: Bool {
      fetchingChangesCount > 0
    }

    /// Determines if the sync engine is currently sending or receiving changes from CloudKit.
    ///
    /// This value is true if either of ``isSendingChanges`` or ``isFetchingChanges`` is true.
    /// It is an observable value, which means if it is accessed in a SwiftUI view, or some other
    /// observable context, then the view will automatically re-render when the value changes. As
    /// such, it can be useful for displaying a progress view to indicate that work is currently
    /// being done to synchronize changes.
    public var isSynchronizing: Bool {
      isSendingChanges || isFetchingChanges
    }

    /// Stops the sync engine if it is running.
    ///
    /// All edits made after stopping the sync engine will not be synchronized to CloudKit.
    /// You must start the sync engine again using ``start()`` to synchronize the changes.
    ///
    /// > Note: Stopping does not end a fetch or a send already in flight. It goes on, and its
    /// changes are still written to the database. Use ``cancelOperations()`` to end it.
    public func stop() {
      guard isRunning else { return }
      #if DEBUG && canImport(DeveloperToolsSupport)
        previewTimerTask.withValue {
          $0?.cancel()
          $0 = nil
        }
      #endif
      // NB: Remembered before they are dropped, so that a cancellation never misses them.
      let running = runningSyncEngines.map(WeakSyncEngine.init)
      stoppedSyncEngines.withValue {
        $0.removeAll { $0.syncEngine == nil }
        $0 += running
      }
      observationRegistrar.withMutation(of: self, keyPath: \.isRunning) {
        syncEngines.withValue {
          $0 = SyncEngines()
        }
      }
    }

    /// Cancels every fetch and send in flight or scheduled, in both the private and the shared
    /// database.
    ///
    /// Use this method to end work that ``stop()`` leaves running, for example when the system is
    /// about to suspend your app in the middle of a long download. What was already written to the
    /// database stays, along with the position it was fetched up to, so the next fetch goes on from
    /// there.
    ///
    /// The engines to cancel are chosen before this method returns: the running ones, and any that
    /// ``stop()`` dropped with an operation still in flight. They are kept alive until the
    /// cancellation is done, so it is safe to call ``stop()`` immediately after, in the same
    /// synchronous step. Engines created by a later ``start()`` are not affected.
    ///
    /// > Note: A save or a deletion that is cancelled is queued again, and sent by the next send, unless
    /// its record was changed again in the meantime.
    ///
    /// - Returns: A task that finishes once CloudKit has taken the request. As `CKSyncEngine`
    ///   documents, operations can still complete after that. ``isFetchingChanges`` turns `false`
    ///   when the fetch itself has ended.
    @discardableResult
    public func cancelOperations() -> Task<Void, Never> {
      let stopped = stoppedSyncEngines.withValue { $0.compactMap(\.syncEngine) }
      let syncEngines = runningSyncEngines + stopped
      return Task {
        await withTaskGroup(of: Void.self) { group in
          for syncEngine in syncEngines {
            group.addTask { await syncEngine.cancelOperations() }
          }
        }
      }
    }

    private func fetchedChangeWasLost(by syncEngine: any SyncEngineProtocol) {
      syncEnginesWithLostChanges.withValue {
        $0.removeAll { $0.syncEngine == nil || $0.syncEngine === syncEngine }
        $0.append(WeakSyncEngine(syncEngine: syncEngine))
      }
    }

    /// Whether what an engine says of its position may be written down.
    ///
    /// An engine's fetch can outlive ``stop()``, and a database suspended with the app refuses
    /// what it brings. The engine does not know, and its next state is past the refused changes:
    /// saved once the database is awake again, it would have the engine started next go on from
    /// there, and those changes would never be fetched again. So a stopped engine that lost a
    /// change has its state ignored, and the next engine fetches from before the loss. A running
    /// engine goes on saving its state whatever was refused.
    private func canSaveState(of syncEngine: any SyncEngineProtocol) -> Bool {
      guard !runningSyncEngines.contains(where: { $0 === syncEngine })
      else { return true }
      return syncEnginesWithLostChanges.withValue { syncEngines in
        !syncEngines.contains { $0.syncEngine === syncEngine }
      }
    }

    private var runningSyncEngines: [any SyncEngineProtocol] {
      syncEngines.withValue {
        $0.isRunning ? [$0.private, $0.shared].compactMap(\.self) : []
      }
    }

    /// Determines if the sync engine is currently running or not.
    public var isRunning: Bool {
      observationRegistrar.access(self, keyPath: \.isRunning)
      return syncEngines.withValue {
        $0.isRunning
      }
    }

    private func start() throws -> Task<Void, Never> {
      guard !isRunning else { return Task {} }
      observationRegistrar.withMutation(of: self, keyPath: \.isRunning) {
        syncEngines.withValue {
          let (privateSyncEngine, sharedSyncEngine) = defaultSyncEngines(metadatabase, self)
          $0 = SyncEngines(
            private: privateSyncEngine,
            shared: sharedSyncEngine
          )
        }
      }

      let previousRecordTypes = try metadatabase.read { db in
        try RecordType.all.fetchAll(db)
      }
      let currentRecordTypes = try userDatabase.read { db in
        let namesAndSchemas =
          try SQLiteSchema
          .where {
            $0.type.eq(#bind(.table))
              && $0.tableName.in(tables.map { $0.base.tableName })
          }
          .fetchAll(db)
        return try namesAndSchemas.compactMap { schema -> RecordType? in
          guard let sql = schema.sql, let table = tablesByName[schema.name]
          else { return nil }
          func open<T>(_: some SynchronizableTable<T>) throws -> RecordType {
            try RecordType(
              tableName: schema.name,
              schema: sql,
              tableInfo: Set(
                PragmaTableInfo<T>
                  .select {
                    TableInfo.Columns(
                      defaultValue: $0.defaultValue,
                      isPrimaryKey: $0.isPrimaryKey,
                      name: $0.name,
                      isNotNull: $0.isNotNull,
                      type: $0.type
                    )
                  }
                  .fetchAll(db)
              )
            )
          }
          return try open(table)
        }
      }
      let previousRecordTypeByTableName = Dictionary(
        uniqueKeysWithValues: previousRecordTypes.map {
          ($0.tableName, $0)
        }
      )
      let currentRecordTypeByTableName = Dictionary(
        uniqueKeysWithValues: currentRecordTypes.map {
          ($0.tableName, $0)
        }
      )

      #if DEBUG && canImport(DeveloperToolsSupport)
        @Dependency(\.context) var context
        @Dependency(\.continuousClock) var clock
        if context == .preview {
          previewTimerTask.withValue {
            $0?.cancel()
            $0 = Task { @Sendable [weak self] in
              await withErrorReporting {
                while true {
                  guard let self else { break }
                  try await clock.sleep(for: .seconds(1))
                  try await self.syncChanges()
                }
              }
            }
          }
        }
      #endif
      let startTask = Task<Void, Never> {
        await withErrorReporting(.sqliteDataCloudKitFailure) {
          guard try await container.accountStatus() == .available
          else { return }
          syncEngines.withValue {
            $0.private?.state.add(pendingDatabaseChanges: [.saveZone(defaultZone)])
          }
          try await uploadRecordsToCloudKit(
            previousRecordTypeByTableName: previousRecordTypeByTableName,
            currentRecordTypeByTableName: currentRecordTypeByTableName
          )
          try await updateLocalFromSchemaChange(
            previousRecordTypeByTableName: previousRecordTypeByTableName,
            currentRecordTypeByTableName: currentRecordTypeByTableName
          )
          // NB: Filling in parents is a repair, and its failure must not keep the record types
          //     from being cached, or every launch would upload the whole library again.
          await withErrorReporting(.sqliteDataCloudKitFailure) {
            try await fillInHierarchicalParents()
          }
          try await cacheUserTables(recordTypes: currentRecordTypes)
        }
      }
      self.startTask.withValue {
        $0?.cancel()
        $0 = startTask
      }
      return startTask
    }

    /// Fetches pending remote changes from the server.
    ///
    /// Use this method to ensure the sync engine immediately fetches all pending remote changes
    /// before your app continues. This isn't necessary in normal use, as the engine automatically
    /// syncs your app's records. It is useful, however, in scenarios where you require more control
    /// over sync, such as pull-to-refresh.
    ///
    /// - Parameter options: The options to use when fetching changes.
    public func fetchChanges(
      _ options: CKSyncEngine.FetchChangesOptions = CKSyncEngine.FetchChangesOptions()
    ) async throws {
      await startTask.withValue(\.self)?.value
      let (privateSyncEngine, sharedSyncEngine) = syncEngines.withValue {
        ($0.private, $0.shared)
      }
      guard let privateSyncEngine, let sharedSyncEngine
      else { return }
      async let `private`: Void = privateSyncEngine.fetchChanges(options)
      async let shared: Void = sharedSyncEngine.fetchChanges(options)
      _ = try await (`private`, shared)
    }

    /// Sends pending local changes to the server.
    ///
    /// Use this method to ensure the sync engine sends all pending local changes to the server
    /// before your app continues. This isn't necessary in normal use, as the engine automatically
    /// syncs your app's records. It is useful, however, in scenarios where you require greater
    /// control over sync, such as a "Backup now" button.
    ///
    /// - Parameter options: The options to use when sending changes.
    public func sendChanges(
      _ options: CKSyncEngine.SendChangesOptions = CKSyncEngine.SendChangesOptions()
    ) async throws {
      await startTask.withValue(\.self)?.value
      let (privateSyncEngine, sharedSyncEngine) = syncEngines.withValue {
        ($0.private, $0.shared)
      }
      guard let privateSyncEngine, let sharedSyncEngine
      else { return }
      privateSyncEngine.state.hasPendingUntrackedChanges = true
      sharedSyncEngine.state.hasPendingUntrackedChanges = true
      defer {
        privateSyncEngine.state.hasPendingUntrackedChanges = false
        sharedSyncEngine.state.hasPendingUntrackedChanges = false
      }
      async let `private`: Void = privateSyncEngine.sendChanges(options)
      async let shared: Void = sharedSyncEngine.sendChanges(options)
      _ = try await (`private`, shared)
    }

    /// Synchronizes local and remote pending changes.
    ///
    /// Use this method to ensure the sync engine immediately fetches all pending remote changes
    /// _and_ sends all pending local changes to the server. This isn't necessary in normal use,
    /// as the engine automatically syncs your app's records. It is useful, however, in scenarios
    /// where you require greater control over sync.
    ///
    /// - Parameters:
    ///   - fetchOptions: The options to use when fetching changes.
    ///   - sendOptions: The options to use when sending changes.
    public func syncChanges(
      fetchOptions: CKSyncEngine.FetchChangesOptions = CKSyncEngine.FetchChangesOptions(),
      sendOptions: CKSyncEngine.SendChangesOptions = CKSyncEngine.SendChangesOptions()
    ) async throws {
      try await sendChanges(sendOptions)
      try await fetchChanges(fetchOptions)
    }

    private func cacheUserTables(recordTypes: [RecordType]) async throws {
      try await userDatabase.write { db in
        try RecordType
          .upsert { recordTypes.map { RecordType.Draft($0) } }
          .execute(db)
      }
    }

    private func uploadRecordsToCloudKit(
      previousRecordTypeByTableName: [String: RecordType],
      currentRecordTypeByTableName: [String: RecordType]
    ) async throws {
      try await enqueueLocallyPendingChanges()
      try await userDatabase.write { db in
        let newTableNames = currentRecordTypeByTableName.keys.filter { tableName in
          previousRecordTypeByTableName[tableName] == nil
        }

        try $_isSynchronizingChanges.withValue(false) {
          for tableName in newTableNames {
            try self.uploadRecordsToCloudKit(tableName: tableName, db: db)
          }
        }
      }
    }

    private func enqueueLocallyPendingChanges(scope: CKDatabase.Scope? = nil) async throws {
      let pendingRecordZoneChanges = try await userDatabase.write { db in
        try takePendingRecordZoneChanges(scope: scope, db: db)
      }
      addToSyncEngines(pendingRecordZoneChanges: pendingRecordZoneChanges)
    }

    private func takePendingRecordZoneChanges(
      scope: CKDatabase.Scope?,
      db: Database
    ) throws -> [CKSyncEngine.PendingRecordZoneChange] {
      let scopedPendingRecordZoneChanges = PendingRecordZoneChange.where {
        $0.databaseScope.is(#bind(scope))
          .or(#bind(scope, as: CKDatabase.Scope?.RawRepresentation.self).is(nil))
      }
      let changes =
        try scopedPendingRecordZoneChanges
        .order { _ in #sql("rowid") }
        .select(\.pendingRecordZoneChange)
        .fetchAll(db)
      try scopedPendingRecordZoneChanges.delete().execute(db)
      return changes
    }

    private func addToSyncEngines(
      pendingRecordZoneChanges: [CKSyncEngine.PendingRecordZoneChange]
    ) {
      guard !pendingRecordZoneChanges.isEmpty
      else { return }
      let changesByScope = [CKDatabase.Scope?: _](grouping: pendingRecordZoneChanges) {
        switch $0 {
        case .deleteRecord(let recordID), .saveRecord(let recordID):
          recordID.zoneID.ownerName == CKCurrentUserDefaultName
            ? CKDatabase.Scope.private
            : .shared
        @unknown default:
          nil
        }
      }
      syncEngines.withValue {
        $0.private?.state.add(pendingRecordZoneChanges: changesByScope[.private] ?? [])
        $0.shared?.state.add(pendingRecordZoneChanges: changesByScope[.shared] ?? [])
      }
    }

    private func savePendingRecordZoneChanges(
      _ changes: [CKSyncEngine.PendingRecordZoneChange]
    ) {
      guard !changes.isEmpty
      else { return }
      withErrorReporting(.sqliteDataCloudKitFailure) {
        try userDatabase.unsafeReentrantWrite { db in
          try PendingRecordZoneChange
            .insert {
              for change in changes {
                PendingRecordZoneChange(
                  change,
                  databaseScope: change.id?.zoneID.databaseScope
                )
              }
            }
            .execute(db)
        }
        hasUncommittedPendingRecordZoneChanges.withValue { $0 = true }
      }
    }

    fileprivate func databaseDidCommit(db: Database) {
      let hasPendingRecordZoneChanges = hasUncommittedPendingRecordZoneChanges.withValue {
        hasUncommittedPendingRecordZoneChanges in
        defer { hasUncommittedPendingRecordZoneChanges = false }
        return hasUncommittedPendingRecordZoneChanges
      }
      guard hasPendingRecordZoneChanges, isRunning
      else { return }
      withErrorReporting(.sqliteDataCloudKitFailure) {
        let pendingRecordZoneChanges = try $_isSynchronizingChanges.withValue(true) {
          try takePendingRecordZoneChanges(scope: nil, db: db)
        }
        addToSyncEngines(pendingRecordZoneChanges: pendingRecordZoneChanges)
      }
    }

    fileprivate func databaseDidRollback() {
      hasUncommittedPendingRecordZoneChanges.withValue { $0 = false }
    }

    private func enqueueUnknownRecordsForCloudKit() async throws {
      try await userDatabase.write { db in
        try $_isSynchronizingChanges.withValue(false) {
          try SyncMetadata
            .where { !$0.hasLastKnownServerRecord }
            .update { $0.recordPrimaryKey = $0.recordPrimaryKey }
            .execute(db)
        }
      }
    }

    private func uploadRecordsToCloudKit<T>(
      table: some SynchronizableTable<T>,
      db: Database
    ) throws {
      // try T.update { $0.primaryKey = $0.primaryKey }.execute(db)
      try #sql(
        """
        UPDATE \(T.self) SET \(quote: T.primaryKey.name) = \(quote: T.primaryKey.name)
        """
      )
      .execute(db)
    }

    private func uploadRecordsToCloudKit(tableName: String, db: Database) throws {
      guard let table = self.tablesByName[tableName]
      else { return }
      func open<T>(_ table: some SynchronizableTable<T>) throws {
        try uploadRecordsToCloudKit(table: table, db: db)
      }
      try open(table)
    }

    private func updateLocalFromSchemaChange(
      previousRecordTypeByTableName: [String: RecordType],
      currentRecordTypeByTableName: [String: RecordType]
    ) async throws {
      let tablesWithChangedSchemas = currentRecordTypeByTableName.filter { tableName, recordType in
        previousRecordTypeByTableName[tableName]?.schema != recordType.schema
      }

      for (tableName, currentRecordType) in tablesWithChangedSchemas {
        guard let table = tablesByName[tableName]
        else { continue }
        func open<T>(_ table: some SynchronizableTable<T>) async throws {
          let previousRecordType = previousRecordTypeByTableName[tableName]
          let changedColumns = currentRecordType.tableInfo.subtracting(
            previousRecordType?.tableInfo ?? []
          )
          .map(\.name)
          let lastKnownServerRecords = try await metadatabase.read { db in
            try SyncMetadata
              .where { $0.recordType.eq(tableName) }
              .select(\._lastKnownServerRecordAllFields)
              .fetchAll(db)
          }
          var refreshedRecords: [CKRecord.ID: CKRecord] = [:]
          let recordIDsByDatabaseScope = Dictionary(
            grouping: lastKnownServerRecords.compactMap { record -> CKRecord.ID? in
              guard
                let record,
                changedColumns.contains(where: {
                  $0 != T.primaryKey.name && record.hasSet(key: $0) && record[$0] is CKAsset
                })
              else { return nil }
              return record.recordID
            },
            by: {
              $0.zoneID.ownerName == CKCurrentUserDefaultName ? CKDatabase.Scope.private : .shared
            }
          )
          for (scope, recordIDs) in recordIDsByDatabaseScope {
            try await container.database(for: scope).records(for: recordIDs) { results in
              for (recordID, result) in results {
                refreshedRecords[recordID] = try result.get()
              }
            }
          }
          for case .some(let lastKnownServerRecord) in lastKnownServerRecords {
            let query = updateQuery(
              for: table,
              record: refreshedRecords[lastKnownServerRecord.recordID] ?? lastKnownServerRecord,
              columnNames: T.TableColumns.writableColumns.map(\.name),
              changedColumnNames: changedColumns
            )
            try await userDatabase.write { db in
              try #sql(query).execute(db)
            }
          }
        }
        try await open(table)
      }
    }

    /// Writes the parent of every row of a table that references itself into its metadata,
    /// where the metadata does not have it, and sends exactly those rows.
    ///
    /// The triggers record a row's parent only when the row is written. A table that gained its
    /// reference to itself by being rebuilt — which is how SQLite adds a foreign key — was rebuilt
    /// before the triggers existed, so every row already there still says it has no parent, and
    /// would be sent without one, outside its root's share, for as long as nobody edits it.
    ///
    /// The rows are sent as they are: only the parent changes, and the time of the last edit is
    /// left alone, so a value another device changed and this one has not fetched yet is not
    /// overwritten by this one's older value. On a library already filled in, this writes nothing.
    private func fillInHierarchicalParents() async throws {
      for tableName in selfReferencingTableNames {
        guard
          let table = tablesByName[tableName],
          let foreignKey = foreignKeysByTableName[tableName]?.first
        else { continue }
        func open<T>(_: some SynchronizableTable<T>) async throws {
          let parent = """
            (SELECT CAST(\(foreignKey.from.quotedDatabaseIdentifier) AS TEXT) \
            FROM \(T.tableName.quotedDatabaseIdentifier) \
            WHERE \(T.primaryKey.name.quotedDatabaseIdentifier) = "metadata"."recordPrimaryKey")
            """
          let rowExists = """
            EXISTS (SELECT 1 FROM \(T.tableName.quotedDatabaseIdentifier) \
            WHERE \(T.primaryKey.name.quotedDatabaseIdentifier) = "metadata"."recordPrimaryKey")
            """
          try await userDatabase.write { db in
            // NB: Outside 'isSynchronizing', so that the metadata's own trigger queues the save.
            try $_isSynchronizingChanges.withValue(false) {
              try db.execute(
                sql: """
                  UPDATE \(SyncMetadata.tableName.quotedDatabaseIdentifier) AS "metadata"
                  SET
                    "parentRecordPrimaryKey" = \(parent),
                    "parentRecordType" = CASE WHEN \(parent) IS NULL THEN NULL ELSE ? END
                  WHERE "metadata"."recordType" = ?
                    AND NOT "metadata"."_isDeleted"
                    AND \(rowExists)
                    AND "metadata"."parentRecordPrimaryKey" IS NOT \(parent)
                  """,
                arguments: [T.tableName, T.tableName]
              )
            }
          }
        }
        try await open(table)
      }
    }

    package func tearDownSyncEngine() throws {
      try userDatabase.write { db in
        for table in tables.reversed() {
          try table.base
            .dropTriggers(defaultZone: defaultZone, privateTables: privateTables, db: db)
        }
        for trigger in SyncMetadata.callbackTriggers(for: self).reversed() {
          try trigger.drop().execute(db)
        }
        let pendingRecordZoneChangesObserver = pendingRecordZoneChangesObserver.withValue {
          pendingRecordZoneChangesObserver in
          defer { pendingRecordZoneChangesObserver = nil }
          return pendingRecordZoneChangesObserver
        }
        if let pendingRecordZoneChangesObserver {
          db.remove(transactionObserver: pendingRecordZoneChangesObserver)
        }
      }
      try metadatabase.erase()
      try migrate(metadatabase: metadatabase)
    }

    /// Deletes synchronized data locally on device and restarts the sync engine.
    ///
    /// This method is called automatically by the sync engine when it detects the device's iCloud
    /// account has logged out or changed. To customize this behavior, provide a
    /// ``SyncEngineDelegate`` to the sync engine and implement
    /// ``SyncEngineDelegate/syncEngine(_:accountChanged:)``.
    ///
    /// > Important: It is only appropriate to call this method when the device's iCloud account
    /// > logs out or changes.
    public func deleteLocalData() async throws {
      stop()
      try tearDownSyncEngine()
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await userDatabase.write { db in
          for table in tables {
            func open<T>(_: some SynchronizableTable<T>) {
              withErrorReporting(.sqliteDataCloudKitFailure) {
                try T.delete().execute(db)
              }
            }
            open(table)
          }
          try setUpSyncEngine(writableDB: db)
        }
      }
      try await start()
    }

    @DatabaseFunction(
      "sqlitedata_icloud_didUpdate",
      as: ((
        String,
        String,
        String,
        String,
        String,
        [String]?.JSONRepresentation
      ) -> Void).self
    )
    func didUpdate(
      recordName: String,
      zoneName: String,
      ownerName: String,
      oldZoneName: String,
      oldOwnerName: String,
      descendantRecordNames: [String]?
    ) {
      var oldChanges: [CKSyncEngine.PendingRecordZoneChange] = []
      var newChanges: [CKSyncEngine.PendingRecordZoneChange] = []

      let oldZoneID = CKRecordZone.ID(zoneName: oldZoneName, ownerName: oldOwnerName)
      let zoneID = CKRecordZone.ID(zoneName: zoneName, ownerName: ownerName)

      if oldZoneID != zoneID {
        oldChanges.append(.deleteRecord(CKRecord.ID(recordName: recordName, zoneID: oldZoneID)))
        for descendantRecordName in descendantRecordNames ?? [] {
          oldChanges.append(
            .deleteRecord(CKRecord.ID(recordName: descendantRecordName, zoneID: oldZoneID))
          )
        }
        newChanges.append(.saveRecord(CKRecord.ID(recordName: recordName, zoneID: zoneID)))
        for descendantRecordName in descendantRecordNames ?? [] {
          newChanges.append(
            .saveRecord(CKRecord.ID(recordName: descendantRecordName, zoneID: zoneID))
          )
        }
      } else {
        newChanges.append(
          .saveRecord(CKRecord.ID(recordName: recordName, zoneID: zoneID))
        )
      }

      savePendingRecordZoneChanges(oldChanges + newChanges)
    }

    @DatabaseFunction(
      "sqlitedata_icloud_didDelete",
      as: ((String, CKRecord?.SystemFieldsRepresentation, CKShare?.SystemFieldsRepresentation)
        -> Void).self
    )
    func didDelete(recordName: String, record: CKRecord?, share: CKShare?) {
      let zoneID = record?.recordID.zoneID ?? defaultZone.zoneID
      var changes: [CKSyncEngine.PendingRecordZoneChange] = [
        .deleteRecord(
          CKRecord.ID(
            recordName: recordName,
            zoneID: zoneID
          )
        )
      ]
      if let share {
        changes.append(.deleteRecord(share.recordID))
      }
      savePendingRecordZoneChanges(changes)
    }

    package func acceptShare(metadata: ShareMetadata) async throws {
      guard let rootRecordID = metadata.hierarchicalRootRecordID
      else {
        reportIssue("Attempting to share without root record information.")
        return
      }
      let container = type(of: container).createContainer(identifier: metadata.containerIdentifier)
      _ = try await container.accept(metadata)
      try await syncEngines.shared?.fetchChanges(
        CKSyncEngine.FetchChangesOptions(
          scope: .zoneIDs([rootRecordID.zoneID]),
          operationGroup: nil
        )
      )
    }

    /// Whether or not the ``SyncEngine`` is currently writing changes to the database.
    ///
    /// See <doc:CloudKitSync#Updating-triggers-to-be-compatible-with-synchronization> for more info.
    @DatabaseFunction("sqlitedata_icloud_syncEngineIsSynchronizingChanges")
    public static var isSynchronizing: Bool {
      if _isCreatingTemporaryTrigger {
        reportIssue(
          """
          Invoked 'SyncEngine.isSynchronizing' at trigger creation, which is unexpected. Use \
          'SyncEngine.$isSynchronizing' to invoke at trigger execution, instead.
          """
        )
      }
      return _isSynchronizingChanges
    }

    @available(*, deprecated, message: "Use 'SyncEngine.$isSynchronizing', instead.")
    public static func isSynchronizingChanges() -> some QueryExpression<Bool> {
      $isSynchronizing
    }

    private var sendingChangesCount: Int {
      get {
        observationRegistrar.access(self, keyPath: \.isSendingChanges)
        return activityCounts.withValue(\.sendingChangesCount)
      }
      set {
        observationRegistrar.withMutation(of: self, keyPath: \.isSendingChanges) {
          activityCounts.withValue { $0.sendingChangesCount = newValue }
        }
      }
    }
    private var fetchingChangesCount: Int {
      get {
        observationRegistrar.access(self, keyPath: \.isFetchingChanges)
        return activityCounts.withValue(\.fetchingChangesCount)
      }
      set {
        observationRegistrar.withMutation(of: self, keyPath: \.isFetchingChanges) {
          activityCounts.withValue { $0.fetchingChangesCount = newValue }
        }
      }
    }
  }

  extension PrimaryKeyedTable {
    @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
    fileprivate static func createTriggers(
      foreignKeysByTableName: [String: [ForeignKey]],
      tablesByName: [String: any SynchronizableTable],
      defaultZone: CKRecordZone,
      privateTables: [any SynchronizableTable],
      db: Database
    ) throws {
      let parentForeignKey =
        foreignKeysByTableName[tableName]?.count == 1
        ? foreignKeysByTableName[tableName]?.first
        : nil

      for trigger in metadataTriggers(
        parentForeignKey: parentForeignKey,
        defaultZone: defaultZone,
        privateTables: privateTables
      ) {
        try trigger.execute(db)
      }
    }

    @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
    fileprivate static func dropTriggers(
      defaultZone: CKRecordZone,
      privateTables: [any SynchronizableTable],
      db: Database
    ) throws {
      for trigger in metadataTriggers(
        parentForeignKey: nil,
        defaultZone: defaultZone,
        privateTables: privateTables
      )
      .reversed() {
        try trigger.drop().execute(db)
      }
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  extension SyncEngine: CKSyncEngineDelegate {
    public func handleEvent(_ event: CKSyncEngine.Event, syncEngine: CKSyncEngine) async {
      guard let event = Event(event)
      else {
        reportIssue("Unrecognized event received: \(event)")
        return
      }
      await handleEvent(event, syncEngine: syncEngine)
    }

    package func handleEvent(_ event: Event, syncEngine: any SyncEngineProtocol) async {
      #if DEBUG
        logger.log(event, syncEngine: syncEngine)
      #endif

      switch event {
      case .accountChange(let changeType):
        await handleAccountChange(changeType: changeType, syncEngine: syncEngine)
      case .stateUpdate(let stateSerialization):
        await handleStateUpdate(stateSerialization: stateSerialization, syncEngine: syncEngine)
      case .fetchedDatabaseChanges(let modifications, let deletions):
        await handleFetchedDatabaseChanges(
          modifications: modifications,
          deletions: deletions,
          syncEngine: syncEngine
        )
      case .sentDatabaseChanges:
        break
      case .fetchedRecordZoneChanges(let modifications, let deletions):
        await handleFetchedRecordZoneChanges(
          modifications: modifications,
          deletions: deletions,
          syncEngine: syncEngine
        )
      case .sentRecordZoneChanges(
        let savedRecords,
        let failedRecordSaves,
        let deletedRecordIDs,
        let failedRecordDeletes
      ):
        await handleSentRecordZoneChanges(
          savedRecords: savedRecords,
          failedRecordSaves: failedRecordSaves,
          deletedRecordIDs: deletedRecordIDs,
          failedRecordDeletes: failedRecordDeletes,
          syncEngine: syncEngine
        )

      case .willFetchRecordZoneChanges:
        await MainActor.run {
          fetchingChangesCount += 1
        }
      case .didFetchRecordZoneChanges:
        await MainActor.run {
          fetchingChangesCount -= 1
        }

      case .willFetchChanges:
        await MainActor.run {
          fetchingChangesCount += 1
        }
      case .didFetchChanges:
        await MainActor.run {
          fetchingChangesCount -= 1
        }

      case .willSendChanges:
        await MainActor.run {
          sendingChangesCount += 1
        }
      case .didSendChanges:
        await MainActor.run {
          sendingChangesCount -= 1
        }

      @unknown default:
        break
      }
    }

    public func nextRecordZoneChangeBatch(
      _ context: CKSyncEngine.SendChangesContext,
      syncEngine: CKSyncEngine
    ) async -> CKSyncEngine.RecordZoneChangeBatch? {
      await nextRecordZoneChangeBatch(
        reason: context.reason,
        options: context.options,
        syncEngine: syncEngine
      )
    }

    package func nextRecordZoneChangeBatch(
      reason: CKSyncEngine.SyncReason = .scheduled,
      options: CKSyncEngine.SendChangesOptions = CKSyncEngine.SendChangesOptions(scope: .all),
      syncEngine: any SyncEngineProtocol
    ) async -> CKSyncEngine.RecordZoneChangeBatch? {
      // NB: The changes kept in the database go into the engine's state first, so that the parents
      //     of the rows among them are read too.
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await enqueueLocallyPendingChanges(scope: syncEngine.database.databaseScope)
      }
      // NB: Read before 'pendingRecordZoneChanges', which forgets the metadata of deleted records.
      let parentRecordNames = await selfReferencingParentRecordNames(
        for: syncEngine.state.pendingRecordZoneChanges.filter(options.scope.contains)
      )
      var changes = await pendingRecordZoneChanges(options: options, syncEngine: syncEngine)
      guard !changes.isEmpty
      else { return nil }
      changes.sort { lhs, rhs in
        switch (lhs, rhs) {
        case (.saveRecord(let lhs), .saveRecord(let rhs)):
          return topologicallyAscending(
            lhsTableName: lhs.tableName,
            rhsTableName: rhs.tableName,
            rootFirst: true
          )
        case (.deleteRecord(let lhs), .deleteRecord(let rhs)):
          return topologicallyAscending(
            lhsTableName: lhs.tableName,
            rhsTableName: rhs.tableName,
            rootFirst: false
          )
        case (.saveRecord, .deleteRecord):
          return false
        case (.deleteRecord, .saveRecord):
          return true
        default:
          return false
        }
      }
      // NB: Within a table that references itself, a parent is saved before its children and
      //     deleted after them, so that no batch refers to a parent CloudKit does not have.
      for tableName in selfReferencingTableNames {
        changes.orderHierarchically(
          isMember: { $0.isSave && $0.id?.tableName == tableName },
          depth: { depth(of: $0.id?.recordName, parentRecordNames: parentRecordNames) },
          deepestFirst: false
        )
        changes.orderHierarchically(
          isMember: { !$0.isSave && $0.id?.tableName == tableName },
          depth: { depth(of: $0.id?.recordName, parentRecordNames: parentRecordNames) },
          deepestFirst: true
        )
      }

      #if DEBUG
        let state = LockIsolated(NextRecordZoneChangeBatchLoggingState())
        defer {
          let state = state.withValue(\.self)
          if let tabularDescription = state.tabularDescription {
            logger.debug(
              """
              SQLiteData (\(syncEngine.database.databaseScope.label).db) \
              nextRecordZoneChangeBatch: \(reason)
                \(tabularDescription)
              """
            )
          }
        }
      #endif

      let batch = await syncEngine.recordZoneChangeBatch(pendingChanges: changes) { recordID in
        guard
          let (metadata, allFields) = await withErrorReporting(
            .sqliteDataCloudKitFailure,
            catching: {
              try await metadatabase.read { db in
                try SyncMetadata
                  .find(recordID)
                  .select { ($0, $0._lastKnownServerRecordAllFields) }
                  .fetchOne(db)
              }
            }
          )
            ?? nil
        else {
          syncEngine.state.remove(pendingRecordZoneChanges: [.saveRecord(recordID)])
          return nil
        }

        var missingTable: CKRecord.ID?
        var missingRecord: CKRecord.ID?
        var sentRecord: CKRecord.ID?
        #if DEBUG
          defer {
            state.withValue { [missingTable, missingRecord, sentRecord] in
              if let missingTable {
                $0.events.append("⚠️ Missing table")
                $0.recordTypes.append(metadata.recordType)
                $0.recordNames.append(missingTable.recordName)
              }
              if let missingRecord {
                $0.events.append("⚠️ Missing record")
                $0.recordTypes.append(metadata.recordType)
                $0.recordNames.append(missingRecord.recordName)
              }
              if let sentRecord {
                $0.events.append("➡️ Sending")
                $0.recordTypes.append(metadata.recordType)
                $0.recordNames.append(sentRecord.recordName)
              }
            }
          }
        #endif

        guard let table = tablesByName[metadata.recordType]
        else {
          syncEngine.state.remove(pendingRecordZoneChanges: [.saveRecord(recordID)])
          missingTable = recordID
          return nil
        }
        func open<T>(_: some SynchronizableTable<T>) async -> CKRecord? {
          let row =
            await withErrorReporting(.sqliteDataCloudKitFailure) {
              // NB: Fake 'sending' result.
              nonisolated(unsafe) var result: T.QueryOutput?
              try await userDatabase.read { db in
                result =
                  try T
                  .unscoped
                  .where {
                    #sql("\($0.primaryKey) = \(bind: metadata.recordPrimaryKey)")
                  }
                  .fetchOne(db)
              }
              return result
            }
            ?? nil
          guard let row
          else {
            syncEngine.state.remove(pendingRecordZoneChanges: [.saveRecord(recordID)])
            missingRecord = recordID
            return nil
          }

          let record =
            allFields
            ?? CKRecord(
              recordType: metadata.recordType,
              recordID: recordID
            )
          if let parentRecordName = metadata.parentRecordName,
            !privateTables.contains(where: { $0.base.tableName == metadata.recordType })
          {
            record.parent = CKRecord.Reference(
              recordID: CKRecord.ID(
                recordName: parentRecordName,
                zoneID: recordID.zoneID
              ),
              action: .none
            )
          } else {
            record.parent = nil
          }

          record.update(
            with: T(queryOutput: row),
            userModificationTime: metadata.userModificationTime
          )
          await refreshLastKnownServerRecord(record)
          sentRecord = recordID
          return record
        }
        return await open(table)
      }
      return batch
    }

    private func pendingRecordZoneChanges(
      options: CKSyncEngine.SendChangesOptions,
      syncEngine: any SyncEngineProtocol
    ) async -> [CKSyncEngine.PendingRecordZoneChange] {
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await enqueueLocallyPendingChanges(scope: syncEngine.database.databaseScope)
      }
      var changes = syncEngine.state.pendingRecordZoneChanges.filter(options.scope.contains)
      guard !changes.isEmpty
      else { return [] }

      let deletedRecordIDs: [CKRecord.ID] = changes.compactMap {
        switch $0 {
        case .saveRecord(_):
          return nil
        case .deleteRecord(let recordID):
          return recordID
        @unknown default:
          return nil
        }
      }

      if syncEngine.database.databaseScope == .shared {
        let (sharesToDelete, recordsWithRoot):
          ([CKShare?], [(lastKnownServerRecord: CKRecord?, rootLastKnownServerRecord: CKRecord?)]) =
            await withErrorReporting(.sqliteDataCloudKitFailure) {
              guard !deletedRecordIDs.isEmpty
              else { return ([], []) }

              return try await metadatabase.read { db in
                let sharesToDelete =
                  try SyncMetadata
                  .findAll(deletedRecordIDs)
                  .where(\.isShared)
                  .select(\.share)
                  .fetchAll(db)

                let recordsWithRoot =
                  try With {
                    SyncMetadata
                      .findAll(deletedRecordIDs)
                      .where { $0.parentRecordName.is(nil) }
                      .select {
                        RecordWithRoot.Columns(
                          parentRecordName: $0.parentRecordName,
                          recordName: $0.recordName,
                          lastKnownServerRecord: $0.lastKnownServerRecord,
                          rootRecordName: $0.recordName,
                          rootLastKnownServerRecord: $0.lastKnownServerRecord
                        )
                      }
                      .union(
                        all: true,
                        SyncMetadata
                          .join(RecordWithRoot.all) { $1.recordName.is($0.parentRecordName) }
                          .select { metadata, tree in
                            RecordWithRoot.Columns(
                              parentRecordName: metadata.parentRecordName,
                              recordName: metadata.recordName,
                              lastKnownServerRecord: metadata.lastKnownServerRecord,
                              rootRecordName: tree.rootRecordName,
                              rootLastKnownServerRecord: tree.rootLastKnownServerRecord
                            )
                          }
                      )
                  } query: {
                    RecordWithRoot
                      .select { ($0.lastKnownServerRecord, $0.rootLastKnownServerRecord) }
                  }
                  .fetchAll(db)

                return (sharesToDelete, recordsWithRoot)
              }
            }
            ?? ([], [])

        let shareRecordIDsToDelete = sharesToDelete.compactMap(\.?.recordID)

        for recordWithRoot in recordsWithRoot {
          guard
            let lastKnownServerRecord = recordWithRoot.lastKnownServerRecord,
            let rootLastKnownServerRecord = recordWithRoot.rootLastKnownServerRecord
          else { continue }
          guard let rootShareRecordID = rootLastKnownServerRecord.share?.recordID
          else { continue }
          guard shareRecordIDsToDelete.contains(rootShareRecordID)
          else { continue }
          changes.removeAll(where: { $0 == .deleteRecord(lastKnownServerRecord.recordID) })
          syncEngine.state.remove(
            pendingRecordZoneChanges: [.deleteRecord(lastKnownServerRecord.recordID)]
          )
        }
      }

      await withErrorReporting(.sqliteDataCloudKitFailure) {
        guard !deletedRecordIDs.isEmpty
        else { return }
        try await userDatabase.write { db in
          try SyncMetadata
            .findAll(deletedRecordIDs)
            .delete()
            .execute(db)
        }
      }

      return changes
    }

    package func handleAccountChange(
      changeType: CKSyncEngine.Event.AccountChange.ChangeType,
      syncEngine: any SyncEngineProtocol
    ) async {
      guard syncEngine === syncEngines.private
      else { return }

      switch changeType {
      case .signIn:
        syncEngine.state.add(pendingDatabaseChanges: [.saveZone(defaultZone)])
        await withErrorReporting {
          try await enqueueUnknownRecordsForCloudKit()
        }
        await delegate?.syncEngine(self, accountChanged: changeType)
      case .signOut, .switchAccounts:
        guard let delegate
        else {
          await withErrorReporting(.sqliteDataCloudKitFailure) {
            try await deleteLocalData()
          }
          return
        }
        await delegate.syncEngine(self, accountChanged: changeType)

      @unknown default:
        break
      }
    }

    package func handleStateUpdate(
      stateSerialization: CKSyncEngine.State.Serialization,
      syncEngine: any SyncEngineProtocol
    ) async {
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await userDatabase.write { db in
          guard canSaveState(of: syncEngine)
          else { return }
          try StateSerialization.upsert {
            StateSerialization.Draft(
              scope: syncEngine.database.databaseScope,
              data: stateSerialization
            )
          }
          .execute(db)
        }
      }
    }

    package func handleFetchedDatabaseChanges(
      modifications: [CKRecordZone.ID],
      deletions: [(zoneID: CKRecordZone.ID, reason: CKDatabase.DatabaseChange.Deletion.Reason)],
      syncEngine: any SyncEngineProtocol
    ) async {
      let defaultZoneDeleted =
        await withErrorReporting(.sqliteDataCloudKitFailure) {
          try await userDatabase.write { db in
            var defaultZoneDeleted = false
            for (zoneID, reason) in deletions {
              switch reason {
              case .deleted, .purged:
                try deleteRecords(in: zoneID, db: db)
                if zoneID == self.defaultZone.zoneID {
                  defaultZoneDeleted = true
                }
              case .encryptedDataReset:
                try uploadRecords(in: zoneID, db: db)
              @unknown default:
                reportIssue("Unknown deletion reason: \(reason)")
              }
            }
            return defaultZoneDeleted
          }
        }
      if defaultZoneDeleted == nil {
        fetchedChangeWasLost(by: syncEngine)
      }
      if defaultZoneDeleted == true {
        syncEngine.state.add(pendingDatabaseChanges: [.saveZone(self.defaultZone)])
      }
      @Sendable
      func deleteRecords(in zoneID: CKRecordZone.ID, db: Database) throws {
        let recordTypes = Dictionary(
          grouping:
            try SyncMetadata
            .where { $0.zoneName.eq(zoneID.zoneName) && $0.ownerName.eq(zoneID.ownerName) }
            .select { ($0.recordType, $0.recordPrimaryKey) }
            .fetchAll(db),
          by: \.0
        )
        .mapValues {
          $0.map(\.1)
        }
        for (recordType, primaryKeys) in recordTypes {
          guard let table = tablesByName[recordType]
          else { continue }
          func open<T: PrimaryKeyedTable>(_: some SynchronizableTable<T>) {
            withErrorReporting(.sqliteDataCloudKitFailure) {
              try T.unscoped.where { #sql("\($0.primaryKey)").in(primaryKeys) }.delete().execute(db)
            }
          }
          open(table)
        }
      }
      @Sendable
      func uploadRecords(in zoneID: CKRecordZone.ID, db: Database) throws {
        let recordTypes = Set(
          try SyncMetadata
            .where(\.hasLastKnownServerRecord)
            .select(\.lastKnownServerRecord)
            .fetchAll(db)
            .compactMap { $0?.recordID.zoneID == zoneID ? $0?.recordType : nil }
        )
        var pendingRecordZoneChanges: [CKSyncEngine.PendingRecordZoneChange] = []
        for recordType in recordTypes {
          guard let table = tablesByName[recordType]
          else { continue }
          func open<T>(_: some SynchronizableTable<T>) {
            withErrorReporting(.sqliteDataCloudKitFailure) {
              pendingRecordZoneChanges.append(
                contentsOf: try T.unscoped.select(\._recordName).fetchAll(db).map {
                  .saveRecord(CKRecord.ID(recordName: $0, zoneID: zoneID))
                }
              )
            }
          }
          open(table)
        }
        syncEngine.state.add(pendingRecordZoneChanges: pendingRecordZoneChanges)
      }
    }

    package func handleFetchedRecordZoneChanges(
      modifications: [CKRecord] = [],
      deletions: [(recordID: CKRecord.ID, recordType: CKRecord.RecordType)] = [],
      syncEngine: any SyncEngineProtocol
    ) async {
      let deletedRecordIDsByRecordType = OrderedDictionary(
        grouping: deletions.sorted { lhs, rhs in
          topologicallyAscending(
            lhsTableName: lhs.recordType,
            rhsTableName: rhs.recordType,
            rootFirst: false
          )
        },
        by: \.recordType
      )
      .mapValues { OrderedSet($0.map(\.recordID)) }
      for (recordType, recordIDs) in deletedRecordIDsByRecordType {
        if let table = tablesByName[recordType] {
          func open<T>(_ synchronizableTable: some SynchronizableTable<T>) async {
            let looseRecordIDs = await withErrorReporting(.sqliteDataCloudKitFailure) {
              try await userDatabase.write { db in
                // NB: In a table that references itself, a row deleted on another device can
                //     still have children here — moved under it there, or made under it on a
                //     device that had not heard of the deletion — and its 'ON DELETE SET NULL'
                //     sets them loose. They are sent at the top, or iCloud would hold them for
                //     ever under a parent it no longer has, which no other device can apply.
                let looseRecordPrimaryKeys = try childrenLeftBehind(
                  table: synchronizableTable,
                  deletedRecordIDs: Array(recordIDs),
                  db: db
                )

                try T
                  .unscoped
                  .where {
                    #sql("\($0.primaryKey)").in(
                      SyncMetadata.findAll(recordIDs)
                        .select(\.recordPrimaryKey)
                    )
                  }
                  .delete()
                  .execute(db)

                try UnsyncedRecordID
                  .findAll(recordIDs)
                  .delete()
                  .execute(db)

                guard !looseRecordPrimaryKeys.isEmpty
                else { return [CKRecord.ID]() }
                return try SyncMetadata
                  .where {
                    $0.recordType.eq(T.tableName)
                      && $0.recordPrimaryKey.in(looseRecordPrimaryKeys)
                      && !$0._isDeleted
                  }
                  .fetchAll(db)
                  .map {
                    CKRecord.ID(
                      recordName: $0.recordName,
                      zoneID: CKRecordZone.ID(zoneName: $0.zoneName, ownerName: $0.ownerName)
                    )
                  }
              }
            }
            guard let looseRecordIDs
            else {
              fetchedChangeWasLost(by: syncEngine)
              return
            }
            if !looseRecordIDs.isEmpty {
              syncEngine.state.add(pendingRecordZoneChanges: looseRecordIDs.map { .saveRecord($0) })
            }
          }
          await open(table)
        } else if recordType == CKRecord.SystemType.share {
          let deleted: Void? = await withErrorReporting(.sqliteDataCloudKitFailure) {
            try await deleteShares(shareRecordIDs: recordIDs)
          }
          if deleted == nil {
            fetchedChangeWasLost(by: syncEngine)
          }
        } else {
          // NB: Deleting a record from a table we do not currently recognize.
          let deleted: Void? = await withErrorReporting(.sqliteDataCloudKitFailure) {
            try await userDatabase.write { db in
              try SyncMetadata
                .findAll(recordIDs)
                .delete()
                .execute(db)
            }
          }
          if deleted == nil {
            fetchedChangeWasLost(by: syncEngine)
          }
        }
      }

      struct RecordAndAssets {
        let record: CKRecord
        let assets: [String: Data]
      }

      let modificationRecordIDs = Set(modifications.map(\.recordID))
      var (cachedUnsyncedRecords, unsyncedRecordIDs): ([RecordAndAssets], Set<CKRecord.ID>) =
        await withErrorReporting(.sqliteDataCloudKitFailure) {
          try await userDatabase.write { db in
            var unsyncedRecordIDsToDelete: Set<CKRecord.ID> = []
            var cachedUnsyncedRecords: [RecordAndAssets] = []
            var unsyncedRecordIDs: Set<CKRecord.ID> = []
            for unsyncedRecordID in try UnsyncedRecordID.all.fetchAll(db) {
              let recordID = CKRecord.ID(unsyncedRecordID: unsyncedRecordID)
              if modificationRecordIDs.contains(recordID) {
                unsyncedRecordIDsToDelete.insert(recordID)
              } else if let record = unsyncedRecordID.record?.copy() as? CKRecord {
                cachedUnsyncedRecords
                  .append(
                    RecordAndAssets(
                      record: record,
                      assets: unsyncedRecordID.assets
                    )
                  )
              } else {
                unsyncedRecordIDs.insert(recordID)
              }
            }
            if !unsyncedRecordIDsToDelete.isEmpty {
              try UnsyncedRecordID
                .findAll(unsyncedRecordIDsToDelete)
                .delete()
                .execute(db)
            }
            return (cachedUnsyncedRecords, unsyncedRecordIDs)
          }
        }
        ?? ([], [])

      var unsyncedRecords: [CKRecord] = []
      for recordAndAssets in cachedUnsyncedRecords {
        let (record, assets) = (recordAndAssets.record, recordAndAssets.assets)
        do {
          for (key, data) in assets {
            let url = URL.temporaryDirectory.appendingPathComponent(uuid.wrappedValue().uuidString)
            try dataManager.wrappedValue.save(data, to: url)
            record[key] = CKAsset.init(fileURL: url)
          }
          unsyncedRecords.append(record)
        } catch {
          unsyncedRecordIDs.insert(record.recordID)
        }
      }
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        let orderedUnsyncedRecordIDs = unsyncedRecordIDs.sorted {
          topologicallyAscending(
            lhsTableName: $0.tableName,
            rhsTableName: $1.tableName,
            rootFirst: true
          )
        }
        try await syncEngine.database.records(for: orderedUnsyncedRecordIDs) { results in
          for (recordID, result) in results {
            switch result {
            case .success(let record):
              unsyncedRecords.append(record)
            case .failure(let error as CKError) where error.code == .unknownItem:
              try await userDatabase.write { db in
                try UnsyncedRecordID.find(recordID).delete().execute(db)
              }
            case .failure:
              continue
            }
          }
        }
      }

      var orderedModifications = (modifications + unsyncedRecords).sorted { lhs, rhs in
        topologicallyAscending(
          lhsTableName: lhs.recordType,
          rhsTableName: rhs.recordType,
          rootFirst: true
        )
      }
      // NB: Within a table that references itself, a parent is written before its children, so
      //     that a hierarchy arriving in one batch does not wait for the next fetch.
      if !selfReferencingTableNames.isEmpty {
        let parentRecordNames = Dictionary(
          orderedModifications.map { ($0.recordID.recordName, $0.parent?.recordID.recordName) },
          uniquingKeysWith: { first, _ in first }
        )
        for tableName in selfReferencingTableNames {
          orderedModifications.orderHierarchically(
            isMember: { $0.recordType == tableName },
            depth: { depth(of: $0.recordID.recordName, parentRecordNames: parentRecordNames) },
            deepestFirst: false
          )
        }
      }
      let modifications = orderedModifications

      let written: ([CKShare], Set<CKRecord.ID>)? =
        await withErrorReporting(.sqliteDataCloudKitFailure) {
          try await userDatabase.write { db in
            var fetchedShares: [CKShare] = []
            var shareRecordIDs: Set<CKRecord.ID> = []
            for record in modifications {
              if let share = record as? CKShare {
                fetchedShares.append(share)
              } else {
                upsertFromServerRecord(record, db: db)
                if let shareReference = record.share {
                  shareRecordIDs.insert(shareReference.recordID)
                }
              }
            }
            shareRecordIDs.subtract(fetchedShares.map(\.recordID))
            return (fetchedShares, shareRecordIDs)
          }
        }
      if written == nil {
        fetchedChangeWasLost(by: syncEngine)
      }
      let (fetchedShares, shareRecordIDs) = written ?? ([], [])

      var shares = fetchedShares
      try? await syncEngine.database.records(for: Array(shareRecordIDs)) { results in
        for result in results.values {
          guard let share = try? result.get() as? CKShare
          else { continue }
          shares.append(share)
        }
      }

      await withTaskGroup(of: Void.self) { group in
        for share in shares {
          group.addTask {
            let cached: Void? = await withErrorReporting(.sqliteDataCloudKitFailure) {
              try await self.cacheShare(share)
            }
            if cached == nil {
              self.fetchedChangeWasLost(by: syncEngine)
            }
          }
        }
      }
    }

    /// What to do with a row of a table that references itself, whose save CloudKit refused
    /// because it does not have the row's parent.
    ///
    /// Never a deletion: the row may hold a whole subtree, moved there on purpose. The row's
    /// reference is set to `NULL` as a change of this device's — moving the row, and everything
    /// below it, to the top of the hierarchy — whenever sending the parent again would be wrong
    /// or useless:
    ///
    /// - the parent is not here, or is in another zone, so CloudKit can never have it there;
    /// - the parent is the row's own descendant — a ring, which CloudKit can never accept. It is
    ///   broken at the row with the lowest primary key, whichever row was refused, so that two
    ///   devices holding the same ring break it the same way;
    /// - iCloud has had the parent before — this device has its server record — so another
    ///   device deleted it, and sending it again would bring back a row someone deleted;
    /// - the parent was already sent again once, in this process, and the row is refused anyway.
    ///
    /// Only a parent iCloud has never had — made here, its own save not yet through — is sent
    /// again with the row, the parent first, since saves are ordered by depth.
    ///
    /// - Returns: The records to save again.
    private func resolveHierarchicalReferenceViolation<T>(
      table: some SynchronizableTable<T>,
      recordID: CKRecord.ID,
      recordPrimaryKey: String,
      foreignKey: ForeignKey,
      droppedRecordIDs: Set<CKRecord.ID>
    ) async throws -> [CKRecord.ID] {
      try await userDatabase.write { db in
        func parentKey(of primaryKey: String) throws -> String? {
          try String.fetchOne(
            db,
            sql: """
              SELECT CAST(\(foreignKey.from.quotedDatabaseIdentifier) AS TEXT) FROM \(T.tableName.quotedDatabaseIdentifier)
              WHERE \(T.primaryKey.name.quotedDatabaseIdentifier) = ?
              """,
            arguments: [primaryKey]
          )
        }
        /// Sets a row loose as this device's own edit, which its triggers queue to be sent.
        func setLoose(_ primaryKey: String) throws {
          guard !foreignKey.isNotNull
          else { return }
          try $_isSynchronizingChanges.withValue(false) {
            try db.execute(
              sql: """
                UPDATE \(T.tableName.quotedDatabaseIdentifier) SET \(foreignKey.from.quotedDatabaseIdentifier) = NULL
                WHERE \(T.primaryKey.name.quotedDatabaseIdentifier) = ?
                """,
              arguments: [primaryKey]
            )
          }
        }

        guard let parentRecordPrimaryKey = try parentKey(of: recordPrimaryKey)
        else {
          // NB: The row is a root now, or gone: whatever is sent next carries no parent.
          return try T.unscoped
            .where { #sql("\($0.primaryKey) = \(bind: recordPrimaryKey)") }
            .fetchCount(db) > 0
            ? [recordID]
            : []
        }
        let parentRecordID = CKRecord.ID(
          recordName: "\(parentRecordPrimaryKey):\(T.tableName)",
          zoneID: recordID.zoneID
        )
        let parentIsHere =
          try T.unscoped
          .where { #sql("\($0.primaryKey) = \(bind: parentRecordPrimaryKey)") }
          .fetchCount(db) > 0
        let parentIsInZone =
          try SyncMetadata
          .where {
            $0.recordPrimaryKey.eq(parentRecordPrimaryKey)
              && $0.recordType.eq(T.tableName)
              && $0.zoneName.eq(recordID.zoneID.zoneName)
              && $0.ownerName.eq(recordID.zoneID.ownerName)
          }
          .fetchCount(db) > 0
        guard parentIsHere, parentIsInZone
        else {
          try setLoose(recordPrimaryKey)
          return []
        }

        // NB: Followed up from the parent: a ring through the row comes back to it. Bounded by
        //     the rows already seen, so a ring above the row ends the walk too.
        var ring = [recordPrimaryKey]
        var ancestor: String? = parentRecordPrimaryKey
        while let current = ancestor, current != recordPrimaryKey, !ring.contains(current) {
          ring.append(current)
          ancestor = try parentKey(of: current)
        }
        if ancestor == recordPrimaryKey {
          let placeholders = Array(repeating: "?", count: ring.count).joined(separator: ", ")
          guard
            let lowest = try String.fetchOne(
              db,
              sql: """
                SELECT CAST(\(T.primaryKey.name.quotedDatabaseIdentifier) AS TEXT) \
                FROM \(T.tableName.quotedDatabaseIdentifier) \
                WHERE CAST(\(T.primaryKey.name.quotedDatabaseIdentifier) AS TEXT) IN (\(placeholders)) \
                ORDER BY \(T.primaryKey.name.quotedDatabaseIdentifier) LIMIT 1
                """,
              arguments: StatementArguments(ring)
            )
          else { return [] }
          try setLoose(lowest)
          return lowest == recordPrimaryKey ? [] : [recordID]
        }

        guard !droppedRecordIDs.contains(parentRecordID)
        else { return [] }

        let iCloudHadParent =
          try SyncMetadata
          .where {
            $0.recordPrimaryKey.eq(parentRecordPrimaryKey)
              && $0.recordType.eq(T.tableName)
              && $0.hasLastKnownServerRecord
          }
          .fetchCount(db) > 0
        let isFirstResend = resentParentRecordIDs.withValue { $0.insert(parentRecordID).inserted }
        guard !iCloudHadParent, isFirstResend
        else {
          try setLoose(recordPrimaryKey)
          return []
        }
        return [parentRecordID, recordID]
      }
    }

    /// The tables whose one foreign key references the table itself: a hierarchy of its own
    /// rows, each pointing at its parent row with `CKRecord.parent`.
    var selfReferencingTableNames: [String] {
      foreignKeysByTableName
        .compactMap { tableName, foreignKeys in
          foreignKeys.count == 1 && foreignKeys.first?.table == tableName ? tableName : nil
        }
        .sorted()
    }

    /// The primary keys of the rows of `table` whose parent is among `deletedRecordIDs` and that
    /// are not deleted with it: the rows the deletion's `ON DELETE SET NULL` will set loose.
    /// Empty for a table that does not reference itself with `ON DELETE SET NULL`.
    private func childrenLeftBehind<T>(
      table: some SynchronizableTable<T>,
      deletedRecordIDs: [CKRecord.ID],
      db: Database
    ) throws -> [String] {
      guard
        selfReferencingTableNames.contains(T.tableName),
        let foreignKey = foreignKeysByTableName[T.tableName]?.first,
        foreignKey.onDelete == .setNull,
        !deletedRecordIDs.isEmpty
      else { return [] }
      let deletedRecordPrimaryKeys = try SyncMetadata
        .findAll(deletedRecordIDs)
        .select(\.recordPrimaryKey)
        .fetchAll(db)
      guard !deletedRecordPrimaryKeys.isEmpty
      else { return [] }
      let placeholders = Array(repeating: "?", count: deletedRecordPrimaryKeys.count)
        .joined(separator: ", ")
      return try String.fetchAll(
        db,
        sql: """
          SELECT CAST(\(T.primaryKey.name.quotedDatabaseIdentifier) AS TEXT) \
          FROM \(T.tableName.quotedDatabaseIdentifier) \
          WHERE CAST(\(foreignKey.from.quotedDatabaseIdentifier) AS TEXT) IN (\(placeholders)) \
          AND CAST(\(T.primaryKey.name.quotedDatabaseIdentifier) AS TEXT) NOT IN (\(placeholders))
          """,
        arguments: StatementArguments(deletedRecordPrimaryKeys + deletedRecordPrimaryKeys)
      )
    }

    /// The parent of every synchronized row of a table that references itself, by record name,
    /// when any of the pending changes is to such a row.
    private func selfReferencingParentRecordNames(
      for changes: [CKSyncEngine.PendingRecordZoneChange]
    ) async -> [String: String?] {
      let tableNames = Set(selfReferencingTableNames)
      guard changes.contains(where: { $0.id?.tableName.map(tableNames.contains) ?? false })
      else { return [:] }
      return await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await metadatabase.read { db in
          Dictionary(
            try SyncMetadata
              .where { $0.recordType.in(tableNames) }
              .select { ($0.recordName, $0.parentRecordName) }
              .fetchAll(db),
            uniquingKeysWith: { first, _ in first }
          )
        }
      }
        ?? [:]
    }

    private func topologicallyAscending(
      lhsTableName: String?,
      rhsTableName: String?,
      rootFirst: Bool
    ) -> Bool {
      switch (lhsTableName, rhsTableName) {
      case (nil, nil), (nil, _):
        return false
      case (_, nil):
        return true
      case (.some(let lhs), .some(let rhs)):
        let lhsIndex = tablesByOrder[lhs] ?? (rootFirst ? .max : .min)
        let rhsIndex = tablesByOrder[rhs] ?? (rootFirst ? .max : .min)
        guard lhsIndex != rhsIndex
        else {
          return lhs < rhs
        }
        return rootFirst ? lhsIndex < rhsIndex : lhsIndex > rhsIndex
      }
    }

    package func handleSentRecordZoneChanges(
      savedRecords: [CKRecord] = [],
      failedRecordSaves: [(record: CKRecord, error: CKError)] = [],
      deletedRecordIDs: [CKRecord.ID] = [],
      failedRecordDeletes: [CKRecord.ID: CKError] = [:],
      syncEngine: any SyncEngineProtocol
    ) async {
      for savedRecord in savedRecords {
        await refreshLastKnownServerRecord(savedRecord)
      }
      // NB: A parent sent again and saved ends its refusal chain.
      if !savedRecords.isEmpty {
        resentParentRecordIDs.withValue { $0.subtract(savedRecords.map(\.recordID)) }
      }

      var newPendingRecordZoneChanges: [CKSyncEngine.PendingRecordZoneChange] = []
      var newPendingDatabaseChanges: [CKSyncEngine.PendingDatabaseChange] = []
      defer {
        syncEngine.state.add(pendingDatabaseChanges: newPendingDatabaseChanges)
        syncEngine.state.add(pendingRecordZoneChanges: newPendingRecordZoneChanges)
      }
      let wasCancelled =
        failedRecordSaves.contains { $0.error.code == .operationCancelled }
        || failedRecordDeletes.values.contains { $0.code == .operationCancelled }
      let recordIDsWithNewerChanges = Set(
        wasCancelled ? syncEngine.state.pendingRecordZoneChanges.compactMap(\.id) : []
      )
      var permissionFailedRecordTypes: [CKRecord.ID: String] = [:]
      // NB: Saves that failed for a reason that is not retried. A row of a table that references
      //     itself is not sent again behind a parent among them, which would fail the same way.
      let droppedRecordIDs = Set(
        failedRecordSaves.compactMap { failedRecord, error -> CKRecord.ID? in
          switch error.code {
          case .serverRecordChanged, .zoneNotFound, .unknownItem, .referenceViolation,
            .batchRequestFailed, .operationCancelled:
            return nil
          default:
            return failedRecord.recordID
          }
        }
      )
      // NB: Whether iCloud is out of room for this database: it refused a save of this batch for
      //     the quota, or of an earlier one and has saved nothing since. A parent refused for the
      //     quota waits with the pending changes, to go up once there is room. A row refused for
      //     lacking its parent meanwhile waits there too, behind it, rather than being deleted,
      //     moved or sent again ahead of it.
      let quotaIsExceeded =
        failedRecordSaves.contains { $0.1.code == .quotaExceeded }
        || quotaExceeded.withValue { $0[syncEngine.database.databaseScope] ?? false }
      for (failedRecord, error) in failedRecordSaves {
        func clearServerRecord() async {
          await withErrorReporting(.sqliteDataCloudKitFailure) {
            try await userDatabase.write { db in
              try SyncMetadata
                .find(failedRecord.recordID)
                .update { $0.setLastKnownServerRecord(nil) }
                .execute(db)
            }
          }
        }

        switch error.code {
        case .serverRecordChanged:
          guard let serverRecord = error.serverRecord else { continue }
          await upsertFromServerRecord(serverRecord)
          newPendingRecordZoneChanges.append(.saveRecord(failedRecord.recordID))

        case .zoneNotFound:
          let zone = CKRecordZone(zoneID: failedRecord.recordID.zoneID)
          newPendingDatabaseChanges.append(.saveZone(zone))
          newPendingRecordZoneChanges.append(.saveRecord(failedRecord.recordID))
          await clearServerRecord()

        case .unknownItem:
          newPendingRecordZoneChanges.append(.saveRecord(failedRecord.recordID))
          await clearServerRecord()

        case .serverRejectedRequest:
          await clearServerRecord()

        case .referenceViolation:
          guard
            let recordPrimaryKey = failedRecord.recordID.recordPrimaryKey,
            let table = tablesByName[failedRecord.recordType],
            foreignKeysByTableName[table.base.tableName]?.count == 1,
            let foreignKey = foreignKeysByTableName[table.base.tableName]?.first
          else {
            continue
          }
          if quotaIsExceeded {
            await withErrorReporting(.sqliteDataCloudKitFailure) {
              try await userDatabase.write { db in
                try PendingRecordZoneChange.insert {
                  PendingRecordZoneChange(
                    .saveRecord(failedRecord.recordID),
                    databaseScope: failedRecord.recordID.zoneID.databaseScope
                  )
                }
                .execute(db)
              }
            }
            continue
          }
          // NB: A row of a table that references itself is never deleted for a parent CloudKit
          //     does not have: the row may hold a whole subtree, moved there on purpose. Its
          //     parent is sent again with it when this device still has the parent, and otherwise
          //     the row is moved to the top of its hierarchy.
          if foreignKey.table == table.base.tableName {
            let recordIDsToSave = await withErrorReporting(.sqliteDataCloudKitFailure) {
              try await resolveHierarchicalReferenceViolation(
                table: table,
                recordID: failedRecord.recordID,
                recordPrimaryKey: recordPrimaryKey,
                foreignKey: foreignKey,
                droppedRecordIDs: droppedRecordIDs
              )
            }
            newPendingRecordZoneChanges.append(
              contentsOf: (recordIDsToSave ?? []).map { .saveRecord($0) }
            )
            continue
          }
          func open<T>(_: some SynchronizableTable<T>) async throws {
            try await userDatabase.write { db in
              try $_isSynchronizingChanges.withValue(false) {
                switch foreignKey.onDelete {
                case .cascade:
                  try T
                    .unscoped
                    .where { #sql("\($0.primaryKey) = \(bind: recordPrimaryKey)") }
                    .delete()
                    .execute(db)
                case .restrict:
                  preconditionFailure(
                    "'RESTRICT' foreign key actions not supported for parent relationships."
                  )
                case .setDefault:
                  guard
                    let recordType = try RecordType.find(T.tableName).fetchOne(db),
                    let columnInfo = recordType.tableInfo.first(where: {
                      $0.name == foreignKey.from
                    })
                  else { return }
                  let defaultValue = columnInfo.defaultValue ?? "NULL"
                  try #sql(
                    """
                    UPDATE \(T.self)
                    SET \(quote: foreignKey.from, delimiter: .identifier) = (\(raw: defaultValue))
                    WHERE (\(T.primaryKey)) = (\(bind: recordPrimaryKey))
                    """
                  )
                  .execute(db)
                  break
                case .setNull:
                  try #sql(
                    """
                    UPDATE \(T.self)
                    SET \(quote: foreignKey.from, delimiter: .identifier) = NULL
                    WHERE (\(T.primaryKey)) = (\(bind: recordPrimaryKey))
                    """
                  )
                  .execute(db)
                case .noAction:
                  preconditionFailure(
                    "'NO ACTION' foreign key actions not supported for parent relationships."
                  )
                }
              }
            }
          }
          await withErrorReporting(.sqliteDataCloudKitFailure) {
            try await open(table)
          }

        case .permissionFailure:
          guard
            failedRecord.recordID.recordPrimaryKey != nil,
            tablesByName[failedRecord.recordType] != nil
          else { continue }
          permissionFailedRecordTypes[failedRecord.recordID] = failedRecord.recordType

        case .batchRequestFailed:
          newPendingRecordZoneChanges.append(.saveRecord(failedRecord.recordID))
          break

        case .operationCancelled:
          // NB: A send ended by 'cancelOperations' is only put off. A change of the record made
          //     while the send was out is the newer one, and is what is sent.
          if !recordIDsWithNewerChanges.contains(failedRecord.recordID) {
            newPendingRecordZoneChanges.append(.saveRecord(failedRecord.recordID))
          }

        case .quotaExceeded:
          await withErrorReporting {
            try await userDatabase.write { db in
              try PendingRecordZoneChange.insert {
                PendingRecordZoneChange(
                  .saveRecord(failedRecord.recordID),
                  databaseScope: failedRecord.recordID.zoneID.databaseScope
                )
              }
              .execute(db)
            }
          }

        case .networkFailure, .networkUnavailable, .zoneBusy, .serviceUnavailable,
          .notAuthenticated, .internalError, .partialFailure, .badContainer, .requestRateLimited, .missingEntitlement,
          .invalidArguments, .resultsTruncated, .assetFileNotFound,
          .assetFileModified, .incompatibleVersion, .constraintViolation, .changeTokenExpired,
          .badDatabase, .limitExceeded, .userDeletedZone, .tooManyParticipants,
          .alreadyShared, .managedAccountRestricted, .participantMayNeedVerification,
          .serverResponseLost, .assetNotAvailable, .accountTemporarilyUnavailable:
          continue
        #if canImport(FoundationModels)
          case .participantAlreadyInvited:
            continue
        #endif
        @unknown default:
          continue
        }
      }

      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await container.sharedCloudDatabase.records(
          for: Array(permissionFailedRecordTypes.keys)
        ) { results in
          for (recordID, result) in results {
            await withErrorReporting(.sqliteDataCloudKitFailure) {
              do {
                await upsertFromServerRecord(try result.get(), force: true)
              } catch let error as CKError where error.code == .unknownItem {
                guard
                  let recordPrimaryKey = recordID.recordPrimaryKey,
                  let recordType = permissionFailedRecordTypes[recordID],
                  let table = tablesByName[recordType]
                else { return }
                // NB: iCloud has never had this record: it was written here under a share this
                //     device still believed writable. The row is the only copy of what was
                //     written, so it is never deleted. The delegate may give it a home it can be
                //     sent to; otherwise it is kept, left unsent, and reported.
                func open<T>(_: some SynchronizableTable<T>) async throws -> Bool {
                  try await userDatabase.write { db in
                    try $_isSynchronizingChanges.withValue(false) {
                      try delegate?.syncEngine(
                        self,
                        refusedNewRecord: recordID,
                        tableName: T.tableName,
                        primaryKey: recordPrimaryKey,
                        in: db
                      ) ?? false
                    }
                  }
                }
                if try await open(table) {
                  // NB: A row moved to another zone is deleted from the zone it left, where
                  //     iCloud never had it.
                  syncEngine.state.remove(pendingRecordZoneChanges: [.deleteRecord(recordID)])
                } else {
                  reportIssue(
                    """
                    iCloud refused a new record for lack of permission: \
                    \(recordID.recordName). The row is kept and left unsent.
                    """
                  )
                }
              }
            }
          }
        }
      }

      let enqueuedUnsyncedRecordID =
        await withErrorReporting(.sqliteDataCloudKitFailure) {
          try await userDatabase.write { db in
            var enqueuedUnsyncedRecordID = false
            for (failedRecordID, error) in failedRecordDeletes {
              switch error.code {
              case .referenceViolation:
                enqueuedUnsyncedRecordID = true
                try UnsyncedRecordID.insert {
                  UnsyncedRecordID(recordID: failedRecordID)
                } onConflictDoUpdate: { _ in
                }
                .execute(db)
                syncEngine.state.remove(pendingRecordZoneChanges: [.deleteRecord(failedRecordID)])
                break
              case .batchRequestFailed:
                syncEngine.state.add(pendingRecordZoneChanges: [.deleteRecord(failedRecordID)])
                break
              case .operationCancelled:
                if !recordIDsWithNewerChanges.contains(failedRecordID) {
                  syncEngine.state.add(pendingRecordZoneChanges: [.deleteRecord(failedRecordID)])
                }
              case .networkFailure, .networkUnavailable, .zoneBusy, .serviceUnavailable,
                .notAuthenticated, .internalError, .partialFailure,
                .badContainer, .requestRateLimited, .missingEntitlement, .invalidArguments,
                .resultsTruncated, .assetFileNotFound, .assetFileModified, .incompatibleVersion,
                .constraintViolation, .changeTokenExpired, .badDatabase, .quotaExceeded,
                .limitExceeded, .userDeletedZone, .tooManyParticipants, .alreadyShared,
                .managedAccountRestricted, .participantMayNeedVerification, .serverResponseLost,
                .assetNotAvailable, .accountTemporarilyUnavailable, .permissionFailure,
                .unknownItem, .serverRecordChanged, .serverRejectedRequest, .zoneNotFound:
                break
              #if canImport(FoundationModels)
                case .participantAlreadyInvited:
                  break
              #endif
              @unknown default:
                break
              }
            }
            return enqueuedUnsyncedRecordID
          }
        }
        ?? false
      if enqueuedUnsyncedRecordID {
        await handleFetchedRecordZoneChanges(syncEngine: syncEngine)
      }

      await updateQuotaExceeded(
        syncEngine: syncEngine,
        savedRecords: savedRecords,
        failedRecordSaves: failedRecordSaves
      )
    }

    private func updateQuotaExceeded(
      syncEngine: any SyncEngineProtocol,
      savedRecords: [CKRecord],
      failedRecordSaves: [(record: CKRecord, error: CKError)]
    ) async {
      let hasQuotaExceededFailure =
        failedRecordSaves
        .contains(where: { $0.error.code == .quotaExceeded })
      if hasQuotaExceededFailure {
        updateQuotaExceeded(
          isExceeded: true,
          scope: syncEngine.database.databaseScope
        )
      } else if !savedRecords.isEmpty {
        updateQuotaExceeded(
          isExceeded: false,
          scope: syncEngine.database.databaseScope
        )
        await withErrorReporting(.sqliteDataCloudKitFailure) {
          try await enqueueLocallyPendingChanges(scope: syncEngine.database.databaseScope)
        }
      }
      func updateQuotaExceeded(isExceeded: Bool, scope: CKDatabase.Scope) {
        let isExceeded = self.quotaExceeded.withValue { quotaExceeded -> Bool? in
          guard isExceeded != quotaExceeded[scope] else { return nil }
          defer { quotaExceeded[scope] = isExceeded }
          return isExceeded
        }
        guard let isExceeded
        else { return }
        delegate?.syncEngine(self, quotaExceeded: isExceeded, scope: scope)
      }
    }

    private func cacheShare(_ share: CKShare) async throws {
      let metadata = try await withRateLimiting {
        try await container.shareMetadata(for: share, shouldFetchRootRecord: false)
      }
      guard let rootRecordID = metadata.hierarchicalRootRecordID
      else { return }
      try await userDatabase.write { db in
        try SyncMetadata
          .find(rootRecordID)
          .update { $0.share = #bind(share) }
          .execute(db)
      }
    }

    func deleteShares(shareRecordIDs: OrderedSet<CKRecord.ID>) async throws {
      let rootRecordIDs = try await metadatabase.read { db in
        try SyncMetadata
          .where(\.isShared)
          .select { ($0.share, $0.recordName, $0.zoneName, $0.ownerName) }
          .fetchAll(db)
          .compactMap { share, recordName, zoneName, ownerName -> CKRecord.ID? in
            guard let share, shareRecordIDs.contains(share.recordID)
            else { return nil }
            return CKRecord.ID(
              recordName: recordName,
              zoneID: CKRecordZone.ID(zoneName: zoneName, ownerName: ownerName)
            )
          }
      }
      try await container.privateCloudDatabase.records(for: rootRecordIDs) { results in
        try await userDatabase.write { db in
          for (rootRecordID, result) in results {
            withErrorReporting(.sqliteDataCloudKitFailure) {
              let rootRecord = try result.get()
              try SyncMetadata
                .find(rootRecordID)
                .update {
                  $0.setLastKnownServerRecord(rootRecord)
                  $0.share = #bind(nil)
                }
                .execute(db)
            }
          }
        }
      }
    }

    private func upsertFromServerRecord(
      _ serverRecord: CKRecord,
      force: Bool = false
    ) async {
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await userDatabase.write { db in
          upsertFromServerRecord(serverRecord, force: force, db: db)
        }
      }
    }

    private func upsertFromServerRecord(
      _ serverRecord: CKRecord,
      force: Bool = false,
      db: Database
    ) {
      withErrorReporting(.sqliteDataCloudKitFailure) {
        guard
          let recordPrimaryKey = serverRecord.recordID.recordPrimaryKey,
          serverRecord.encryptedValues[CKRecord.userModificationTimeKey] != nil
        else {
          return
        }

        try SyncMetadata.insert {
          SyncMetadata(
            recordPrimaryKey: recordPrimaryKey,
            recordType: serverRecord.recordType,
            zoneName: serverRecord.recordID.zoneID.zoneName,
            ownerName: serverRecord.recordID.zoneID.ownerName,
            parentRecordPrimaryKey: serverRecord.parent?.recordID.recordPrimaryKey,
            parentRecordType: serverRecord.parent?.recordID.tableName,
            lastKnownServerRecord: serverRecord,
            _lastKnownServerRecordAllFields: serverRecord,
            share: nil,
            userModificationTime: serverRecord.userModificationTime
          )
        } onConflict: {
          ($0.recordPrimaryKey, $0.recordType)
        } doUpdate: {
          if tablesByName[serverRecord.recordType] == nil {
            $0.setLastKnownServerRecord(serverRecord)
          } else {
            $0.zoneName = serverRecord.recordID.zoneID.zoneName
            $0.ownerName = serverRecord.recordID.zoneID.ownerName
          }
        }
        .execute(db)

        guard
          let metadata = try SyncMetadata.find(serverRecord.recordID).fetchOne(db),
          let table = tablesByName[serverRecord.recordType]
        else {
          return
        }

        serverRecord.userModificationTime = metadata.userModificationTime

        func open<T>(_ table: some SynchronizableTable<T>) throws {
          var columnNames: [String] = T.TableColumns.writableColumns.map(\.name)
          if !force,
            let allFields = metadata._lastKnownServerRecordAllFields,
            let row = try T.unscoped.find(#sql("\(bind: metadata.recordPrimaryKey)")).fetchOne(db)
          {
            serverRecord.update(
              with: allFields,
              row: T(queryOutput: row),
              columnNames: &columnNames,
              parentForeignKey: foreignKeysByTableName[T.tableName]?.count == 1
                ? foreignKeysByTableName[T.tableName]?.first
                : nil
            )
          }

          do {
            try $_currentZoneID.withValue(serverRecord.recordID.zoneID) {
              try #sql(upsert(table, record: serverRecord, columnNames: columnNames)).execute(db)
            }
            try UnsyncedRecordID.find(serverRecord.recordID).delete().execute(db)
            try SyncMetadata
              .find(serverRecord.recordID)
              .update { $0.setLastKnownServerRecord(serverRecord) }
              .execute(db)
          } catch {
            guard
              let error = error as? DatabaseError,
              error.resultCode == .SQLITE_CONSTRAINT,
              error.extendedResultCode == .SQLITE_CONSTRAINT_FOREIGNKEY
            else {
              throw error
            }
            try UnsyncedRecordID.insert {
              UnsyncedRecordID(record: serverRecord)
            } onConflict: {
              ($0.recordName, $0.zoneName, $0.ownerName)
            } doUpdate: {
              $0.assets = $1.assets
              $0.record = $1.record
            }
            .execute(db)
          }
        }
        try open(table)
      }
    }

    private func refreshLastKnownServerRecord(_ record: CKRecord) async {
      await withErrorReporting(.sqliteDataCloudKitFailure) {
        try await userDatabase.write { db in
          let metadata = try SyncMetadata.find(record.recordID).fetchOne(db)
          func updateLastKnownServerRecord() throws {
            try SyncMetadata
              .find(record.recordID)
              .update { $0.setLastKnownServerRecord(record) }
              .execute(db)
          }

          if let lastKnownDate = metadata?.lastKnownServerRecord?._modificationDate {
            if let recordDate = record._modificationDate, lastKnownDate <= recordDate {
              try updateLastKnownServerRecord()
            }
          } else {
            try updateLastKnownServerRecord()
          }
        }
      }
    }

    private func updateQuery<T>(
      for _: some SynchronizableTable<T>,
      record: CKRecord,
      columnNames: some Collection<String>,
      changedColumnNames: some Collection<String>
    ) -> QueryFragment {
      let nonPrimaryKeyChangedColumns =
        changedColumnNames
        .filter {
          $0 != T.primaryKey.name && record.hasSet(key: $0)
        }
      guard
        !nonPrimaryKeyChangedColumns.isEmpty
      else {
        return ""
      }
      var query: QueryFragment = "INSERT INTO \(T.self) ("
      query.append(columnNames.map { "\(quote: $0)" }.joined(separator: ", "))
      query.append(") VALUES (")
      query.append(
        columnNames
          .map { columnName in
            if let asset = record[columnName] as? CKAsset {
              let data = try? asset.fileURL.map { try dataManager.wrappedValue.load($0) }
              if data == nil {
                reportIssue("Asset data not found on disk")
              }
              return data?.queryFragment ?? "NULL"
            } else {
              return record.encryptedValues[columnName]?.queryFragment ?? "NULL"
            }
          }
          .joined(separator: ", ")
      )
      query.append(") ON CONFLICT(\(quote: T.primaryKey.name)) DO UPDATE SET ")
      query.append(" ")
      query.append(
        nonPrimaryKeyChangedColumns
          .map { columnName in
            if let asset = record[columnName] as? CKAsset {
              let data = try? asset.fileURL.map { try dataManager.wrappedValue.load($0) }
              if data == nil {
                reportIssue("Asset data not found on disk")
              }
              return
                "\(quote: columnName) = \(data?.queryFragment ?? #""excluded".\#(quote: columnName)"#)"
            } else {
              return """
                \(quote: columnName) = \
                \(record.encryptedValues[columnName]?.queryFragment ?? #""excluded".\#(quote: columnName)"#)
                """
            }
          }
          .joined(separator: ",")
      )
      return query
    }
  }

  @available(macOS 14, iOS 17, tvOS 17, watchOS 10, *)
  extension CKSyncEngine.PendingRecordZoneChange {
    var isSave: Bool {
      if case .saveRecord = self { true } else { false }
    }

    var id: CKRecord.ID? {
      switch self {
      case .saveRecord(let id):
        return id
      case .deleteRecord(let id):
        return id
      @unknown default:
        reportIssue(
          """
          Unrecognized 'PendingRecordZoneChange'. Open an issue at \
          https://github.com/pointfreeco/sqlite-data if you run into this.
          """
        )
        return nil
      }
    }
  }

  @available(macOS 14, iOS 17, tvOS 17, watchOS 10, *)
  extension CKSyncEngine.PendingDatabaseChange {
    var zoneID: CKRecordZone.ID? {
      switch self {
      case .saveZone(let zone):
        return zone.zoneID
      case .deleteZone(let id):
        return id
      @unknown default:
        return nil
      }
    }
  }

  /// How many ancestors a record has, following `parentRecordNames` until a record with no
  /// parent there. A cycle is cut short rather than followed for ever.
  func depth(of recordName: String?, parentRecordNames: [String: String?]) -> Int {
    var depth = 0
    var recordName = recordName
    while let current = recordName,
      let parent = parentRecordNames[current] ?? nil,
      depth < parentRecordNames.count
    {
      depth += 1
      recordName = parent
    }
    return depth
  }

  extension Array {
    /// Puts the elements that belong to one hierarchy in order of their depth, in the places
    /// those elements already held, leaving every other element where it was. Elements of one
    /// depth keep their order.
    mutating func orderHierarchically(
      isMember: (Element) -> Bool,
      depth: (Element) -> Int,
      deepestFirst: Bool
    ) {
      let positions = indices.filter { isMember(self[$0]) }
      guard positions.count > 1
      else { return }
      let ordered = positions
        .map { (element: self[$0], depth: depth(self[$0]), position: $0) }
        .sorted {
          guard $0.depth != $1.depth
          else { return $0.position < $1.position }
          return deepestFirst ? $0.depth > $1.depth : $0.depth < $1.depth
        }
      for (position, member) in zip(positions, ordered) {
        self[position] = member.element
      }
    }
  }

  extension CKRecord.ID {
    var tableName: String? {
      guard
        let i = recordName.utf8.lastIndex(of: UTF8.CodeUnit(ascii: ":")),
        let j = recordName.utf8.index(i, offsetBy: 1, limitedBy: recordName.utf8.endIndex)
      else { return nil }
      let recordTypeBytes = recordName.utf8[j...]
      guard !recordTypeBytes.isEmpty else { return nil }
      return String(Substring(recordTypeBytes))
    }

    var recordPrimaryKey: String? {
      guard
        let i = recordName.utf8.lastIndex(of: UTF8.CodeUnit(ascii: ":"))
      else { return nil }
      let recordPrimaryKeyBytes = recordName.utf8[..<i]
      guard
        !recordPrimaryKeyBytes.isEmpty
      else { return nil }
      return String(Substring(recordPrimaryKeyBytes))
    }
  }

  extension CKRecordZone.ID {
    fileprivate var databaseScope: CKDatabase.Scope {
      ownerName == CKCurrentUserDefaultName ? .private : .shared
    }
  }

  extension String {
    package static let sqliteDataCloudKitSchemaName = "sqlitedata_icloud"
    package static let sqliteDataCloudKitFailure = "SQLiteData CloudKit Failure"
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  extension URL {
    package static func metadatabase(
      databasePath: String,
      containerIdentifier: String?
    ) throws -> URL {
      let databasePath = databasePath.isEmpty ? ":memory:" : databasePath
      guard let databaseURL = URL(string: databasePath)
      else {
        struct InvalidDatabasePath: Error {}
        throw InvalidDatabasePath()
      }
      guard !databaseURL.isInMemory
      else {
        return URL(string: "file:\(String.sqliteDataCloudKitSchemaName)?mode=memory&cache=shared")!
      }
      return
        databaseURL.deletingLastPathComponent().appending(
          component: ".\(databaseURL.deletingPathExtension().lastPathComponent)"
        )
        .appendingPathExtension("metadata\(containerIdentifier.map { "-\($0)" } ?? "").sqlite")
    }

    package var isInMemory: Bool {
      path.isEmpty
        || path.hasPrefix(":memory:")
        || absoluteString.hasPrefix(":memory:")
        || URLComponents(url: self, resolvingAgainstBaseURL: false)?
          .queryItems?
          .contains(where: { $0.name == "mode" && $0.value == "memory" })
          == true
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  package struct SyncEngines {
    private let rawValue: (private: any SyncEngineProtocol, shared: any SyncEngineProtocol)?
    init() {
      rawValue = nil
    }
    init(private: any SyncEngineProtocol, shared: any SyncEngineProtocol) {
      rawValue = (`private`, shared)
    }
    var isRunning: Bool {
      rawValue != nil
    }
    package var `private`: (any SyncEngineProtocol)? {
      guard let `private` = rawValue?.private
      else {
        if isRunning {
          reportIssue("Private sync engine has not been set.")
        }
        return nil
      }
      return `private`
    }
    package var `shared`: (any SyncEngineProtocol)? {
      guard let `shared` = rawValue?.shared
      else {
        if isRunning {
          reportIssue("Shared sync engine has not been set.")
        }
        return nil
      }
      return `shared`
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  private struct WeakSyncEngine: Sendable {
    weak var syncEngine: (any SyncEngineProtocol)?
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  extension Database {
    /// Attaches the metadatabase to an existing database connection.
    ///
    /// Invoke this method when preparing your database connection in order to allow querying the
    /// ``SyncMetadata`` table (see <doc:CloudKitSync#Accessing-CloudKit-metadata> for more info):
    ///
    /// ```swift
    /// func appDatabase() -> any DatabaseWriter {
    ///   var configuration = Configuration()
    ///   configuration.prepareDatabase = { db in
    ///     db.attachMetadatabase()
    ///     …
    ///   }
    /// }
    /// ```
    ///
    /// By default this method will use the container identifier assigned in your app's
    /// entitlements. If you wish to use a different container identifier then you can provide
    /// the `containerIdentifier` argument.
    ///
    /// See <doc:PreparingDatabase> for more information on preparing your database.
    ///
    /// - Parameter containerIdentifier: The identifier of the CloudKit container used to
    /// synchronize data. Defaults to the value set in the app's entitlements.
    public func attachMetadatabase(containerIdentifier: String? = nil) throws {
      @Dependency(\.context) var context
      let containerIdentifier =
        containerIdentifier
        ?? ModelConfiguration(groupContainer: .automatic).cloudKitContainerIdentifier
        ?? (context != .live ? "container" : nil)

      guard let containerIdentifier else {
        throw SyncEngine.SchemaError.noCloudKitContainer
      }

      let databasePath = try PragmaDatabaseList.select(\.file).fetchOne(self)
      guard let databasePath else {
        struct PathError: Error {}
        throw SyncEngine.SchemaError(
          reason: .unknown,
          debugDescription: """
            Expected to load a database path from the connection, but failed to do so.
            """
        )
      }
      let url = try URL.metadatabase(
        databasePath: databasePath,
        containerIdentifier: containerIdentifier
      )
      let path = url.isInMemory ? url.absoluteString : url.path(percentEncoded: false)
      let database: any DatabaseWriter =
        url.isInMemory
        ? try DatabaseQueue(path: path)
        : try DatabasePool(path: path)
      _ = try database.read { db in
        try #sql("SELECT 1").execute(db)
      }
      try #sql(
        """
        ATTACH DATABASE \(bind: path) AS \(quote: .sqliteDataCloudKitSchemaName)
        """
      )
      .execute(self)
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  extension SyncEngine {
    package struct SchemaError: LocalizedError {
      package enum Reason {
        case cycleDetected
        case invalidForeignKey(ForeignKey)
        case invalidForeignKeyAction(ForeignKey)
        case invalidTableName(String)
        case metadatabaseMismatch(attachedPath: String, syncEngineConfiguredPath: String)
        case noCloudKitContainer
        case nonNullColumnsWithoutDefault(tableName: String, columnNames: [String])
        case unknown
        case uniquenessConstraint
      }
      package let reason: Reason
      package let debugDescription: String

      package var errorDescription: String? {
        "Could not synchronize data with iCloud."
      }

      static let noCloudKitContainer = Self(
        reason: .noCloudKitContainer,
        debugDescription: """
          No default CloudKit container found. Make sure to enable iCloud entitlements in your \
          app's "Signing & Capabilities" and add a container identifier.
          """
      )
    }

    fileprivate func validateSchema() throws {
      let tableNames = Set(tables.map { $0.base.tableName })
      for tableName in tableNames {
        if tableName.contains(":") {
          throw SyncEngine.SchemaError(
            reason: .invalidTableName(tableName),
            debugDescription: "Table name contains invalid character ':'"
          )
        }
      }
      try userDatabase.read { db in
        for (tableName, foreignKeys) in foreignKeysByTableName {
          let invalidForeignKey = foreignKeys.first(where: { tablesByName[$0.table] == nil })
          if let invalidForeignKey {
            throw SyncEngine.SchemaError(
              reason: .invalidForeignKey(invalidForeignKey),
              debugDescription: """
                Foreign key \
                \(tableName.debugDescription).\(invalidForeignKey.from.debugDescription) \
                references table \(invalidForeignKey.table.debugDescription) that is not \
                synchronized. Update 'SyncEngine.init' to synchronize \
                \(invalidForeignKey.table.debugDescription). 
                """
            )
          }

          if foreignKeys.count == 1,
            let foreignKey = foreignKeys.first,
            [.restrict, .noAction].contains(foreignKey.onDelete)
          {
            throw SyncEngine.SchemaError(
              reason: .invalidForeignKeyAction(foreignKey),
              debugDescription: """
                Foreign key \(tableName.debugDescription).\(foreignKey.from.debugDescription) \
                action not supported. Must be 'CASCADE', 'SET DEFAULT' or 'SET NULL'.
                """
            )
          }
        }

        for table in tables {
          func open<T>(_: some SynchronizableTable<T>) throws {
            let columnsWithUniqueConstraints = try PragmaIndexList<T>
              .where { $0.isUnique && $0.origin.neq("pk") }
              .select(\.name)
              .fetchAll(db)
            if !columnsWithUniqueConstraints.isEmpty {
              throw SyncEngine.SchemaError(
                reason: .uniquenessConstraint,
                debugDescription: """
                  Uniqueness constraints are not supported for synchronized tables.
                  """
              )
            }
          }
          try open(table)
        }
      }
    }
  }

  package protocol SynchronizableTable<Base>: Hashable, Sendable {
    associatedtype Base: PrimaryKeyedTable & _SendableMetatype
    where
      Base.PrimaryKey.QueryOutput: IdentifierStringConvertible,
      Base.TableColumns.PrimaryColumn: WritableTableColumnExpression
    var base: Base.Type { get }
  }

  package struct SynchronizedTable<
    Base: PrimaryKeyedTable & _SendableMetatype
  >: SynchronizableTable
  where
    Base.PrimaryKey.QueryOutput: IdentifierStringConvertible,
    Base.TableColumns.PrimaryColumn: WritableTableColumnExpression
  {
    package init(for table: Base.Type = Base.self) {}
    package var base: Base.Type { Base.self }
  }

  private struct HashableSynchronizedTable: Hashable {
    let type: any SynchronizableTable
    init(_ type: any SynchronizableTable) {
      self.type = type
    }
    func hash(into hasher: inout Hasher) {
      hasher.combine(ObjectIdentifier(type.base))
    }
    static func == (lhs: Self, rhs: Self) -> Bool {
      lhs.type.base == rhs.type.base
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  private func tablesByOrder(
    userDatabase: UserDatabase,
    tables: [any SynchronizableTable],
    tablesByName: [String: any SynchronizableTable]
  ) throws -> [String: Int] {
    let tableDependencies = try userDatabase.read { db in
      var dependencies: OrderedDictionary<HashableSynchronizedTable, [any SynchronizableTable]> =
        [:]
      for table in tables {
        func open<T>(_: some SynchronizableTable<T>) throws -> [String] {
          try PragmaForeignKeyList<T>
            .order(by: \.table)
            .select(\.table)
            .fetchAll(db)
        }
        let toTables = try open(table)
        for toTable in toTables {
          // NB: A table whose only foreign key references itself is a hierarchy of its own rows,
          //     not a cycle between tables. Its rows are put in order by their parents instead.
          //     A reference to itself beside another foreign key is still a cycle: such a row
          //     would get no 'CKRecord.parent' and no order.
          guard !(toTable == table.base.tableName && toTables.count == 1)
          else { continue }
          guard let toTableType = tablesByName[toTable]
          else { continue }
          dependencies[HashableSynchronizedTable(table), default: []].append(toTableType)
        }
      }
      return dependencies
    }

    var visited = Set<HashableSynchronizedTable>()
    var marked = Set<HashableSynchronizedTable>()
    var result: [String: Int] = [:]
    for table in tableDependencies.keys {
      try visit(table: table)
    }
    return result

    func visit(table: HashableSynchronizedTable) throws {
      guard !visited.contains(table)
      else { return }
      guard !marked.contains(table)
      else {
        throw SyncEngine.SchemaError(
          reason: .cycleDetected,
          debugDescription: """
            Cycles between tables are not currently permitted in schemas. A table may reference \
            itself when that is its only foreign key.
            """
        )
      }

      marked.insert(table)
      for dependency in tableDependencies[table] ?? [] {
        try visit(table: HashableSynchronizedTable(dependency))
      }
      marked.remove(table)
      visited.insert(table)
      result[table.type.base.tableName] = result.count
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  extension Updates<SyncMetadata> {
    mutating func setLastKnownServerRecord(_ lastKnownServerRecord: CKRecord?) {
      self.zoneName = lastKnownServerRecord?.recordID.zoneID.zoneName ?? self.zoneName
      self.ownerName = lastKnownServerRecord?.recordID.zoneID.ownerName ?? self.ownerName
      self.lastKnownServerRecord = #bind(lastKnownServerRecord)
      self._lastKnownServerRecordAllFields = #bind(lastKnownServerRecord)
      if let lastKnownServerRecord {
        self.userModificationTime = #sql(
          """
          max(\(self.userModificationTime), \(lastKnownServerRecord.userModificationTime))
          """
        )
      }
    }
  }

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  private func upsert<T>(
    _: some SynchronizableTable<T>,
    record: CKRecord,
    columnNames: some Collection<String>
  ) -> QueryFragment {
    let setColumnNames = T.TableColumns.writableColumns.map(\.name)
      .filter { record.hasSet(key: $0) }
    guard !setColumnNames.isEmpty
    else {
      return ""
    }
    let columnNames = columnNames.filter { setColumnNames.contains($0) }
    let hasNonPrimaryKeyColumns = columnNames.contains { $0 != T.primaryKey.name }
    var query: QueryFragment = "INSERT INTO \(T.self) ("
    query.append(setColumnNames.map { "\(quote: $0)" }.joined(separator: ", "))
    query.append(") VALUES (")
    query.append(
      setColumnNames
        .map { columnName in
          if let asset = record[columnName] as? CKAsset {
            @Dependency(\.dataManager) var dataManager
            return (try? asset.fileURL.map { try dataManager.load($0) })?
              .queryFragment ?? "NULL"
          } else {
            return record.encryptedValues[columnName]?.queryFragment ?? "NULL"
          }
        }
        .joined(separator: ", ")
    )
    query.append(") ON CONFLICT(\(quote: T.primaryKey.name)) DO")
    if hasNonPrimaryKeyColumns {
      query.append(" UPDATE SET ")
      query.append(
        columnNames
          .filter { $0 != T.primaryKey.name }
          .map {
            """
            \(quote: $0) = "excluded".\(quote: $0)
            """
          }
          .joined(separator: ", ")
      )
    } else {
      query.append(" NOTHING")
    }
    return query
  }

  @TaskLocal package var _isSynchronizingChanges = false
  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  @TaskLocal package var _currentZoneID: CKRecordZone.ID?
  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  @DatabaseFunction("sqlitedata_icloud_currentZoneName")
  func currentZoneName() -> String? {
    _currentZoneID?.zoneName
  }
  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  @DatabaseFunction("sqlitedata_icloud_currentOwnerName")
  func currentOwnerName() -> String? {
    _currentZoneID?.ownerName
  }

  private struct ActivityCounts {
    var sendingChangesCount = 0
    var fetchingChangesCount = 0
  }

  #if DEBUG
    @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
    private struct NextRecordZoneChangeBatchLoggingState {
      var events: [String] = []
      var recordTypes: [String] = []
      var recordNames: [String] = []
      var tabularDescription: String? {
        guard !events.isEmpty
        else { return nil }
        var dataFrame: DataFrame = [
          "event": events,
          "recordType": recordTypes,
          "recordName": recordNames,
        ]
        dataFrame.sort(
          on: ColumnID("event", String.self),
          ColumnID("recordType", String.self),
          ColumnID("recordName", String.self)
        )
        var formattingOptions = FormattingOptions(
          maximumLineWidth: 120,
          maximumCellWidth: 80,
          maximumRowCount: 50,
          includesColumnTypes: false
        )
        formattingOptions.includesRowAndColumnCounts = false
        formattingOptions.includesRowIndices = false
        return
          dataFrame
          .description(options: formattingOptions)
          .replacing("\n", with: "\n  ")
      }
    }
  #endif

  @available(iOS 17, macOS 14, tvOS 17, watchOS 10, *)
  private final class PendingRecordZoneChangesObserver: TransactionObserver, @unchecked Sendable {
    weak var syncEngine: SyncEngine?

    init(syncEngine: SyncEngine) {
      self.syncEngine = syncEngine
    }

    func observes(eventsOfKind eventKind: DatabaseEventKind) -> Bool { false }
    func databaseDidChange(with event: DatabaseEvent) {}

    func databaseDidCommit(_ db: Database) {
      syncEngine?.databaseDidCommit(db: db)
    }

    func databaseDidRollback(_ db: Database) {
      syncEngine?.databaseDidRollback()
    }
  }
#endif
