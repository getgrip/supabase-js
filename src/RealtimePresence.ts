import type { RealtimeChannel } from './RealtimeChannel'

export type Presence<T extends { [key: string]: unknown } = {}> = {
  presence_ref: string
} & T

export type PresenceState<T extends { [key: string]: unknown } = {}> = {
  [key: string]: Presence<T>[]
}

type PresenceDiff<T extends { [key: string]: unknown } = {}> = {
  joins: PresenceState<T>
  leaves: PresenceState<T>
}

type PresenceOpts = {
  events?: { state: string; diff: string }
}

export class RealtimePresence {
  state: PresenceState = {}
  pendingDiffs: PresenceDiff[] = []
  joinRef: string | null = null
  caller: {
    onJoin: (
      key: string,
      currentPresences: Presence[] | null,
      newPresences: Presence[]
    ) => void
    onLeave: (
      key: string,
      currentPresences: Presence[],
      leftPresences: Presence[]
    ) => void
    onSync: () => void
  } = {
    onJoin: () => {},
    onLeave: () => {},
    onSync: () => {},
  }

  /**
   * Initialises the Presence.
   *
   * @param channel - The RealtimeChannel
   * @param opts - The options, for example `{events: {state: 'presence_state', diff: 'presence_diff'}}`
   */
  constructor(
    public channel: RealtimeChannel,
    opts: PresenceOpts = {}
  ) {
    const { events = { state: 'presence_state', diff: 'presence_diff' } } = opts

    channel._on(events.state, {}, (newState: PresenceState) => {
      const { joinRef } = channel
      this.joinRef = joinRef
      this.state = RealtimePresence.syncState(
        this.state,
        newState,
        this.caller.onJoin,
        this.caller.onLeave
      )

      this.pendingDiffs.forEach((diff) => {
        this.state = RealtimePresence.syncDiff(
          this.state,
          diff,
          this.caller.onJoin,
          this.caller.onLeave
        )
      })

      this.pendingDiffs = []
      this.caller.onSync()
    })

    channel._on(events.diff, {}, (diff: PresenceDiff) => {
      // Only queue diffs that arrive before the initial presence_state has been
      // received (joinRef is null).  Do NOT re-read channel.joinRef here:
      // in >=2.54 that getter can return a different value by the time the diff
      // arrives, which caused every diff to be queued indefinitely and sync
      // callbacks to never fire after the first state event.
      if (this.joinRef === null) {
        this.pendingDiffs.push(diff)
      } else {
        this.state = RealtimePresence.syncDiff(
          this.state,
          diff,
          this.caller.onJoin,
          this.caller.onLeave
        )
        this.caller.onSync()
      }
    })
  }

  /**
   * Used to sync the list of presences on the server with the
   * client's state.
   *
   * An optional `onJoin` and `onLeave` callback can be provided to
   * react to changes in the client's local presences across
   * disconnects and reconnects with the server.
   *
   * @internal
   */
  static syncState(
    currentState: PresenceState,
    newState: PresenceState,
    onJoin: (
      key: string,
      currentPresences: Presence[] | null,
      newPresences: Presence[]
    ) => void,
    onLeave: (
      key: string,
      currentPresences: Presence[],
      leftPresences: Presence[]
    ) => void
  ): PresenceState {
    const state = this.cloneDeep(currentState)
    const transformedState = this.transformState(newState)
    const joins: PresenceState = {}
    const leaves: PresenceState = {}

    this.map(state, (key: string, presences: Presence[]) => {
      if (!transformedState[key]) {
        leaves[key] = presences
      }
    })

    this.map(transformedState, (key: string, presences: Presence[]) => {
      const currentPresences = state[key]
      if (currentPresences) {
        const newPresenceRefs = presences.map((m) => m.presence_ref)
        const curPresenceRefs = currentPresences.map((m) => m.presence_ref)
        const joinedPresences = presences.filter(
          (p) => !curPresenceRefs.includes(p.presence_ref)
        )
        const leftPresences = currentPresences.filter(
          (p) => !newPresenceRefs.includes(p.presence_ref)
        )

        if (joinedPresences.length > 0) {
          joins[key] = joinedPresences
        }
        if (leftPresences.length > 0) {
          leaves[key] = leftPresences
        }
      } else {
        joins[key] = presences
      }
    })

    return this.syncDiff(state, { joins, leaves }, onJoin, onLeave)
  }

  /**
   * Used to sync a diff of presence join and leave events from the
   * server, as well as locally generated join and leave events.
   *
   * @internal
   */
  static syncDiff(
    state: PresenceState,
    diff: { joins: PresenceState; leaves: PresenceState },
    onJoin: (
      key: string,
      currentPresences: Presence[] | null,
      newPresences: Presence[]
    ) => void,
    onLeave: (
      key: string,
      currentPresences: Presence[],
      leftPresences: Presence[]
    ) => void
  ): PresenceState {
    const { joins, leaves } = {
      joins: this.transformState(diff.joins),
      leaves: this.transformState(diff.leaves),
    }

    this.map(joins, (key: string, newPresences: Presence[]) => {
      const currentPresences = state[key] ?? []
      state[key] = this.cloneDeep(newPresences)

      if (onJoin) {
        const joinedPresences = newPresences.filter(
          (p) => !currentPresences.find((c) => c.presence_ref === p.presence_ref)
        )
        if (joinedPresences.length > 0) {
          onJoin(key, currentPresences, joinedPresences)
        }
      }
    })

    this.map(leaves, (key: string, leftPresences: Presence[]) => {
      let currentPresences = state[key] ?? []
      const refsToRemove = leftPresences.map((m) => m.presence_ref)
      currentPresences = currentPresences.filter(
        (p) => !refsToRemove.includes(p.presence_ref)
      )
      state[key] = currentPresences

      if (onLeave) {
        onLeave(key, currentPresences, leftPresences)
      }

      if (currentPresences.length === 0) {
        delete state[key]
      }
    })

    return state
  }

  static map(
    obj: PresenceState,
    func: (key: string, presences: Presence[]) => void
  ) {
    return Object.getOwnPropertyNames(obj).map((key) => func(key, obj[key]))
  }

  static cloneDeep<T>(obj: T): T {
    return JSON.parse(JSON.stringify(obj))
  }

  /**
   * Transforms the state data to the format used by the library.
   * Handles both the raw Phoenix presence format `{ metas: [...] }` and
   * the already-transformed array format `[...]`.
   *
   * @internal
   */
  static transformState(state: PresenceState): PresenceState {
    state = this.cloneDeep(state)
    return Object.keys(state).reduce((newState: PresenceState, key) => {
      const presences = state[key]
      if ('metas' in presences) {
        newState[key] = (
          presences as unknown as { metas: Presence[] }
        ).metas.map((meta: Presence) => {
          const presence: Presence = meta
          return presence
        })
      } else {
        newState[key] = presences as Presence[]
      }
      return newState
    }, {})
  }
}
