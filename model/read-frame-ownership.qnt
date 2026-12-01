// Abstract ownership contract for a bounded TCP read frame shared with an
// HTTP parser. The frame has four symbolic byte slots. A queued write uses a
// snapshot in a separate bounded output slot, never the mutable read frame.
module ReadFrameOwnership {
  type ReadPhase = Ready | Borrowed | Closed
  type WritePhase = Free | Queued

  type State = {
    read: ReadPhase,
    write: WritePhase,
    lo: int,
    hi: int,
    cap: int,
    generation: int,
    viewGeneration: int,
    mutations: int,
    borrowMutations: int,
    paused: bool,
    closing: bool,
    outputOwned: bool,
    settled: int,
  }

  var state: State

  action init: bool = {
    state' = {
      read: Ready,
      write: Free,
      lo: 0,
      hi: 0,
      cap: 4,
      generation: 0,
      viewGeneration: 0,
      mutations: 0,
      borrowMutations: 0,
      paused: false,
      closing: false,
      outputOwned: false,
      settled: 0,
    }
  }

  action receiveOne: bool = all {
    state.read == Ready,
    not(state.paused),
    not(state.closing),
    state.hi < state.cap,
    state' = {
      ...state,
      hi: state.hi + 1,
      mutations: state.mutations + 1,
    },
  }

  action dispatch: bool = all {
    state.read == Ready,
    not(state.paused),
    not(state.closing),
    state.lo < state.hi,
    state' = {
      ...state,
      read: Borrowed,
      viewGeneration: state.generation,
      borrowMutations: state.mutations,
    },
  }

  action consumeOne: bool = all {
    state.read == Borrowed,
    state.lo < state.hi,
    state' = { ...state, lo: state.lo + 1 },
  }

  // A callback may ask to pause while it holds the view. No further receive
  // or dispatch occurs until resume; unread bytes stay in the frame.
  action pause: bool = all {
    state.read != Closed,
    not(state.paused),
    state' = { ...state, paused: true },
  }

  action resume: bool = all {
    state.read != Closed,
    state.paused,
    not(state.closing),
    state' = { ...state, paused: false },
  }

  // Snapshotting consumes one output credit. The queued bytes have their own
  // storage, so compaction/refill of the read frame cannot change them.
  action snapshotWrite: bool = all {
    state.read == Borrowed,
    state.write == Free,
    state' = { ...state, write: Queued, outputOwned: true },
  }

  // The parser releases its borrowed view before TCP compacts the unread tail
  // to the front of the frame. Advancing generation invalidates old spans.
  action finishBorrow: bool = all {
    state.read == Borrowed,
    state' = {
      ...state,
      read: if (state.closing and state.write == Free) Closed else Ready,
      lo: 0,
      hi: state.hi - state.lo,
      generation: state.generation + 1,
      mutations: state.mutations + 1,
    },
  }

  action writeSettled: bool = all {
    state.write == Queued,
    state' = {
      ...state,
      write: Free,
      outputOwned: false,
      settled: state.settled + 1,
      read: if (state.closing and state.read == Ready) Closed else state.read,
    },
  }

  action requestClose: bool = all {
    state.read != Closed,
    not(state.closing),
    state' = {
      ...state,
      closing: true,
      read: if (state.read == Ready and state.write == Free) Closed else state.read,
    },
  }

  action step: bool = any {
    receiveOne,
    dispatch,
    consumeOne,
    pause,
    resume,
    snapshotWrite,
    finishBorrow,
    writeSettled,
    requestClose,
  }

  val boundedFrame: bool = and {
    state.cap == 4,
    0 <= state.lo,
    state.lo <= state.hi,
    state.hi <= state.cap,
  }

  val borrowSeesStableFrame: bool =
    state.read != Borrowed or and {
      state.viewGeneration == state.generation,
      state.borrowMutations == state.mutations,
    }

  val queuedBytesOwned: bool =
    (state.write == Queued) == state.outputOwned

  val closedHasNoBorrowOrWrite: bool =
    state.read != Closed or and {
      state.closing,
      state.write == Free,
      not(state.outputOwned),
    }

  val allSafety: bool = and {
    boundedFrame,
    borrowSeesStableFrame,
    queuedBytesOwned,
    closedHasNoBorrowOrWrite,
  }

  observation borrowedViewReachable = state.read == Borrowed
  observation queuedSnapshotReachable = state.write == Queued
  observation pausedUnreadReachable = state.paused and state.hi > state.lo
  observation drainedCloseReachable = state.read == Closed and state.settled > 0
}

module ReadFrameOwnershipTests {
  import ReadFrameOwnership.*

  run snapshotSurvivesCompactionTest =
    init
      .then(receiveOne)
      .then(receiveOne)
      .then(dispatch)
      .then(consumeOne)
      .then(snapshotWrite)
      .then(finishBorrow)
      .then(receiveOne)
      .then(writeSettled)
      .expect(and {
        state.hi == 2,
        state.generation == 1,
        state.settled == 1,
        allSafety,
      })

  run pausePreservesUnreadTest =
    init
      .then(receiveOne)
      .then(dispatch)
      .then(pause)
      .then(finishBorrow)
      .then(resume)
      .then(dispatch)
      .expect(and {
        state.read == Borrowed,
        state.hi == 1,
        allSafety,
      })

  run closeWaitsForBorrowAndWriteTest =
    init
      .then(receiveOne)
      .then(dispatch)
      .then(snapshotWrite)
      .then(requestClose)
      .then(finishBorrow)
      .then(writeSettled)
      .expect(and {
        state.read == Closed,
        state.settled == 1,
        allSafety,
      })
}
