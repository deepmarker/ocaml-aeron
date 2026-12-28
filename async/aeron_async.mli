open Core
open Async
open Aeron

type t

(** [poll_until ~what f] polls [f] on a timer until it yields a value, and
    gives up with an error once [timeout] has passed.

    Aeron's add and close complete asynchronously at the media driver, so
    they have to be polled. A driver that has stopped answering -- it drops
    its clients across a machine suspend -- would otherwise be polled
    forever, which becomes an unbounded wait in every caller and leaves a
    persistent connection with no failed attempt to retry from. Exposed so
    that behaviour can be tested without a live driver. *)
val poll_until
  :  ?timeout:Time_ns.Span.t
  -> what:string
  -> (unit -> 'a option)
  -> 'a Deferred.Or_error.t

(** The single loop that drains every subscription in the process; see
    [add_subscription]. Exposed so its idling can be tested without a live
    driver -- there is no reason to register with it directly. *)
module Poller : sig
  type status =
    | Continue (** keep polling this subscription *)
    | Finished (** this subscription is done with; drop it *)

  val register : period:Time_ns.Span.t -> (unit -> status) -> unit
end

(** [is_driver_active ?timeout_ms dir] checks [dir] for a live media
    driver's cnc.dat heartbeat without opening a client against it -- e.g.
    to back off a reconnect loop before [create], or for a health check
    that shouldn't need a full client. Runs off the scheduler thread since
    the underlying check can block up to [timeout_ms] (default 1s). *)
val is_driver_active : ?timeout_ms:int -> string -> bool Deferred.t

(** What the client's conductor thread reports, from Aeron's two client
    callbacks. *)
module Event : sig
  type t =
    | Error of
        { err : Err.t
        ; msg : string
        }
    (** [aeron_error_handler_t]. [err] is decoded because the two
        client-facing entry points disagree on whether these codes are
        signed (see the comment on [Err.of_int]): [do_work_exn] and this are
        the only two places a caller can tell a client-fatal condition
        (driver/client/conductor timeout) from a transient one (a full
        command buffer) without parsing [msg]. *)
    | Closed
    (** [aeron_on_close_client_t]: the client is closing, because {!close}
        was called or because its conductor gave up. A notification, not an
        error: {!is_closed} says which. *)
  [@@deriving sexp_of]

  (** The event as an [Error.t], or [None] for [Closed]. *)
  val to_error : t -> Error.t option
end

(** [create aeron_dir] returns an aeron handle and the pipe of its
    conductor's {!Event}s, which must be consumed. *)
val create
  :  ?driver_timeout:Time_ns.Span.t
  -> string
  -> (t * Event.t Pipe.Reader.t) Deferred.Or_error.t

include Persistent_connection_kernel.Closable with type t := t

(** [t]'s counters reader -- the same shared-memory buffer the media
    driver publishes positions/backpressure/loss/etc into. See
    [Aeron.Counters]. *)
val counters_reader : t -> Counters.reader

exception
  WorkError of
    { err : Err.t
    ; msg : string
    }

(** [do_work_exn t] runs the client's conductor until it has no work left (or
    for a bounded number of duty cycles). Can raise [WorkError]. Call it
    periodically: the period bounds how long the driver's answers wait, not how
    many are taken. *)
val do_work_exn : t -> unit

(** {!do_work_exn}, saying whether the conductor found anything to do. *)
val do_work : t -> bool

(** The pacing of a client's conductor calls. Exposed for its tests. *)
module Pump : sig
  (** An operation that waits for the driver's answer ({!poll_until} is one) is
      in progress between these: while any is, the conductor is called at the
      busy pace, and the first one wakes a sleeping pump. *)
  val begin_wait : unit -> unit

  val end_wait : unit -> unit

  (** [run ~busy ~idle ~stop work] calls [work], which says whether it did
      anything, then sleeps [busy] if it did or an operation is waiting and
      [idle] (or until one starts) if not, until [stop] is determined. *)
  val run
    :  busy:Time_ns.Span.t
    -> idle:Time_ns.Span.t
    -> stop:unit Deferred.t
    -> (unit -> bool Deferred.t)
    -> unit Deferred.t
end

(** When the functions below get used with a closed [t], they will
    raise an exception. *)

(** Subscription *)

type subscription

(** Every subscription in the process is drained by one shared poll loop,
    not by a timer of its own, and each pass polls all of them in a single
    call into C. [period] (default 1ms) is how long that loop idles between
    passes; the loop as a whole runs at the shortest period any live
    subscription asked for.

    Fragments are copied straight into a [buffer_size] (default 64K)
    Bigstring owned by this subscription and handed to [f] from the poll
    loop itself, with no pipe and no syscall in between. [max_fragments]
    (default 10) caps how many one pass takes. Neither bound is a
    correctness constraint: a fragment that will not fit the buffer is
    declined rather than dropped or blocked on, and comes back on the next
    pass, so both only decide how much work a pass does.

    [buffer_size] must be at least one [aeron.mtu.length] plus a fragment
    header, since otherwise no fragment can ever fit; that is reported as
    an error rather than looping forever. *)
val add_subscription
  :  ?stop:_ Deferred.t
  -> ?period:Time_ns.Span.t
  -> ?buffer_size:int
  -> ?max_fragments:int
  -> ?on_fatal:(exn -> unit)
       (** called if the poll loop dies mid-life, before it closes. *)
  -> t
  -> Uri.t
  -> streamID:int32
  -> (([< read_write ], 'b) Iobuf.t -> unit)
  -> (subscription * Subscription.consts) Deferred.Or_error.t

val close_subscription : t -> subscription -> unit Deferred.t
val is_connected : subscription -> bool

(** Polls that came back with a full fragment budget, process-wide and
    monotonic. A pass that drains exactly [max_fragments] is one that had
    more waiting, so a rising count means a stream is consistently asking
    for more than its budget -- either raise [max_fragments] for it, or
    accept that it is bounded by how fast the handler can take delivery.

    Export it. A silently saturated poll is indistinguishable from a quiet
    one in every other metric: the consumer reports everything it did
    deliver and nothing about what it could not reach. *)
val saturated_polls : unit -> int

(** Publication *)

module Encoder : sig
  type ('a, 'b) t

  val alloc : ('a -> Bigstring.t) -> ('a, [ `Alloc ]) t
  val direct : ('a -> int) -> (Bigstring.t -> 'a -> unit) -> ('a, [ `Direct ]) t
end

type ('a, 'b) publication

val add_concurrent_publication
  :  t
  -> Uri.t
  -> streamID:int32
  -> ('a, 'b) Encoder.t
  -> (('a, 'b) publication * pub_consts) Deferred.Or_error.t

val add_exclusive_publication
  :  t
  -> Uri.t
  -> streamID:int32
  -> ('a, 'b) Encoder.t
  -> (('a, 'b) publication * pub_consts) Deferred.Or_error.t

val offer
  :  t
  -> ('a, _) publication
  -> 'a
  -> (int, OfferError.t) result Deferred.Or_error.t

(** Non-blocking synchronous offer on the publication's current live handle,
    without touching Async's scheduler or timing wheel. Returns [None] while
    there is no live handle (reconnecting), and [Some res] otherwise. *)
val offer_now
  :  ('a, [ `Alloc ]) publication
  -> ?pos:int
  -> ?len:int
  -> 'a
  -> (int, OfferError.t) result option

(** Non-blocking: [None] while the publication's persistent connection has
    no live handle yet (still retrying); [Some b] once it does. Meant for
    diagnosing a stall reported by [offer_bounded], not as a substitute for
    [offer] itself. *)
val is_connected_now : (_, _) publication -> bool option

(** The current handle's constants, without waiting on a reconnect the
    way [add_*_publication]'s [pub_consts] result would. [None] while
    there is no live handle.

    [session_id] identifies the publication *session*: a persistent
    publication re-added against a new client starts a new one, which
    subscribers see as a new image, so a producer whose stream carries
    per-session state (announcements a late image never saw, say) can
    watch this to know its state was invalidated. [max_message_length]
    is the largest single offer the current term buffer accepts. *)
val consts_now : (_, _) publication -> pub_consts option

type stalled =
  { pub_connected : bool option
  ; driver_active : bool option
    (** [Some _] only when [offer_bounded] was given [~dir]; [None] means
        "not checked", not "unknown/false". *)
  }
[@@deriving sexp_of]

type offer_outcome =
  | Sent of (int, OfferError.t) result
  | Stalled of stalled
      (** The message was not, and will not be, sent through this attempt
          -- [offer_bounded] cancels it, rather than merely giving up on
          waiting for it (which would let it silently deliver late, out of
          order, once the publication next reconnects; see the comment in
          the .ml for how that was caught). *)
[@@deriving sexp_of]

(** [offer_bounded t ?timeout ?dir pub msg] is [offer] with the wait
    bounded to [timeout] (default 5s): a persistent publication's [offer]
    waits on its connection attempt resolving, which never happens while
    it's still retrying against a dead client/driver, so an unbounded
    wait here becomes an unbounded wait in every caller. A stall is a
    genuine cancellation, not just a caller giving up (see [Stalled]).
    Pass [~dir] (the publication's media driver directory) to also check
    [is_driver_active] on a stall. *)
val offer_bounded
  :  t
  -> ?timeout:Time_ns.Span.t
  -> ?dir:string
  -> ('a, _) publication
  -> 'a
  -> offer_outcome Deferred.Or_error.t

val close_publication : (_, _) publication -> unit Deferred.t

(** Auto-reconnecting layer. Use this instead of [create] /
    [add_*_publication] / [add_subscription] above for anything long-running
    that must survive the media driver going away and coming back -- e.g.
    across a host suspend. A plain [t] never recovers from that: once
    [do_work_exn] raises [WorkError], the client's conductor is dead for
    good and every publication/subscription added through it is stuck.
    [Persistent.Client.t] rebuilds the whole client when that happens, and
    publications/subscriptions added through it re-add themselves against
    the new one. *)
module Persistent : sig
  module Client : sig
    type t

    (** [create dir] starts connecting immediately and keeps reconnecting,
        with backoff, for as long as [t] is not [close]d -- including every
        time the current client dies. Does not itself fail: callers that
        need a connected client (e.g. before adding a publication) go
        through [add_*_publication] / [add_subscription], which wait. *)
    val create
      :  ?driver_timeout:Time_ns.Span.t
      -> ?do_work_period:Time_ns.Span.t (** default 1ms, as [do_work_exn] asks for. *)
      -> ?idle_period:Time_ns.Span.t
      (** Without it the conductor is called every [do_work_period], always. With
          it, every [do_work_period] only while the last call found work or an
          add or a close is waiting for the driver, and every [idle_period]
          (at most 1 s) otherwise. A client that publishes and is otherwise
          idle has nothing to find at 1 ms: 50 ms costs it a twentieth of the
          wakeups, and an operation that starts meanwhile wakes the pump at
          once. A client that subscribes learns of an image by the same call,
          so it sees one up to [idle_period] late. *)
      -> string
      -> t

    include Persistent_connection_kernel.Closable with type t := t

    (** [t]'s counters reader, once connected. See [Aeron.Counters]. *)
    val counters_reader : t -> Counters.reader Deferred.Or_error.t
  end

  (* Publications added here are the same [publication] type as above --
     close them with the plain [close_publication]. *)

  val add_concurrent_publication
    :  Client.t
    -> Uri.t
    -> streamID:int32
    -> ('a, 'b) Encoder.t
    -> (('a, 'b) publication * pub_consts) Deferred.Or_error.t

  val add_exclusive_publication
    :  Client.t
    -> Uri.t
    -> streamID:int32
    -> ('a, 'b) Encoder.t
    -> (('a, 'b) publication * pub_consts) Deferred.Or_error.t

  val offer : ('a, _) publication -> 'a -> (int, OfferError.t) result Deferred.Or_error.t

  (** Non-blocking synchronous offer on the publication's current live handle.
      Returns [None] while reconnecting, [Some res] otherwise. *)
  val offer_now
    :  ('a, [ `Alloc ]) publication
    -> ?pos:int
    -> ?len:int
    -> 'a
    -> (int, OfferError.t) result option

  (** See [offer_bounded] above -- no owning [t] to check here, since
      these publications aren't tied to a single client. *)
  val offer_bounded
    :  ?timeout:Time_ns.Span.t
    -> ?dir:string
    -> ('a, _) publication
    -> 'a
    -> offer_outcome Deferred.Or_error.t

  type subscription

  val add_subscription
    :  ?period:Time_ns.Span.t
    -> ?max_fragments:int
    -> Client.t
    -> Uri.t
    -> streamID:int32
    -> (([< read_write ], 'b) Iobuf.t -> unit)
    -> (subscription * Subscription.consts) Deferred.Or_error.t

  val close_subscription : subscription -> unit Deferred.t
  (** Nonblocking image identity snapshot. [None] means the owning client or
      subscription is unavailable; useful for invalidating accepted state on
      image loss even when other publishers keep the subscription connected. *)
  val image_ids_now : subscription -> int64 array option

  val is_connected : subscription -> bool Deferred.Or_error.t
end
