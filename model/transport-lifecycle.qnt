// Abstract contract for one TCP connection and its accepted writes. The model
// deliberately omits the implementation's reactor, fiber and socket objects.
module TransportLifecycle {
  type Connection = Waiting | Open | Closing | Failed | Closed

  type State = {
    listening: bool,
    stopping: bool,
    stopComplete: bool,
    connection: Connection,
    admitted: int,
    pending: int,
    written: int,
    failed: int,
  }

  var state: State

  action init: bool = {
    state' = {
      listening: true,
      stopping: false,
      stopComplete: false,
      connection: Waiting,
      admitted: 0,
      pending: 0,
      written: 0,
      failed: 0,
    }
  }

  action accept: bool = all {
    state.listening,
    state.connection == Waiting,
    state' = { ...state, connection: Open },
  }

  action queueWrite: bool = all {
    state.connection == Open,
    state.pending < 2,
    state' = {
      ...state,
      admitted: state.admitted + 1,
      pending: state.pending + 1,
    },
  }

  action writeSucceeded: bool = all {
    state.pending > 0,
    Set(Open, Closing).contains(state.connection),
    state' = {
      ...state,
      pending: state.pending - 1,
      written: state.written + 1,
      connection: if (state.connection == Closing and state.pending == 1)
        Closed else state.connection,
    },
  }

  action transportFailed: bool = all {
    Set(Open, Closing).contains(state.connection),
    state' = {
      ...state,
      failed: state.failed + state.pending,
      pending: 0,
      connection: Failed,
    },
  }

  action retireFailed: bool = all {
    state.connection == Failed,
    state' = { ...state, connection: Closed },
  }

  action requestClose: bool = all {
    state.connection == Open,
    state' = {
      ...state,
      connection: if (state.pending == 0) Closed else Closing,
    },
  }

  action beginStop: bool = all {
    not(state.stopping),
    state' = {
      ...state,
      listening: false,
      stopping: true,
      connection: if (state.connection == Open)
        (if (state.pending == 0) Closed else Closing)
        else if (Set(Waiting, Failed).contains(state.connection))
          Closed else state.connection,
    },
  }

  action finishStop: bool = all {
    state.stopping,
    state.connection == Closed,
    not(state.stopComplete),
    state' = { ...state, stopComplete: true },
  }

  action step: bool = any {
    accept,
    queueWrite,
    writeSucceeded,
    transportFailed,
    retireFailed,
    requestClose,
    beginStop,
    finishStop,
  }

  val acceptedWritesSettleOnce: bool =
    state.admitted == state.pending + state.written + state.failed

  val terminalHasNoPendingWrites: bool =
    not(Set(Failed, Closed).contains(state.connection)) or state.pending == 0

  val stopClosesAdmission: bool =
    not(state.stopping) or not(state.listening)

  val completedStopOwnsNoConnection: bool =
    not(state.stopComplete) or and {
      state.stopping,
      not(state.listening),
      state.connection == Closed,
      state.pending == 0,
    }

  val allSafety: bool = and {
    acceptedWritesSettleOnce,
    terminalHasNoPendingWrites,
    stopClosesAdmission,
    completedStopOwnsNoConnection,
  }

  observation queuedWriteReachable = state.pending > 0
  observation failedWriteReachable = state.failed > 0
  observation drainedCloseReachable = and {
    state.connection == Closed,
    state.written > 0,
    state.failed == 0,
  }
  observation completedStopReachable = state.stopComplete
}

module TransportLifecycleTests {
  import TransportLifecycle.*

  run queuedWriteDrainsOnCloseTest =
    init
      .then(accept)
      .then(queueWrite)
      .then(requestClose)
      .then(writeSucceeded)
      .expect(and {
        state.connection == Closed,
        state.written == 1,
        state.pending == 0,
        allSafety,
      })

  run failureSettlesAllAcceptedWritesTest =
    init
      .then(accept)
      .then(queueWrite)
      .then(queueWrite)
      .then(transportFailed)
      .expect(and {
        state.connection == Failed,
        state.failed == 2,
        state.pending == 0,
        allSafety,
      })

  run stopWaitsForDrainTest =
    init
      .then(accept)
      .then(queueWrite)
      .then(beginStop)
      .then(writeSucceeded)
      .then(finishStop)
      .expect(and {
        state.stopComplete,
        state.connection == Closed,
        allSafety,
      })
}
