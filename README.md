# ocaml-aeron

OCaml bindings to the [Aeron] C client, with an [Async] layer on top. Aeron
moves messages between processes over shared memory, UDP unicast or UDP
multicast, through a separate media driver (`aeronmd`).

Two libraries:

- **`aeron`**: the C client as it is — contexts, publications (concurrent and
  exclusive, offer and try-claim), subscriptions, counters, errors.
- **`aeron_async`**: the same under Async, plus auto-reconnecting
  publications and subscriptions that survive the media driver going away.

## Requirements

The Aeron C client and media driver, installed with their headers
(`libaeron`, `libaeron_driver`, `aeronmd`). On Arch Linux that is the
[`aeron`][aur] AUR package. The bindings are tested against Aeron 1.54.3;
older releases may lack functions they use (1.47 lacks
`aeron_image_release`).

A media driver must be running before a client is created:

```sh
aeronmd -Daeron.dir=/dev/shm/aeron-$USER
```

## Example

A publisher and a subscriber over IPC, using the reconnecting layer:

```ocaml
open Core
open Async

let main dir =
  let client = Aeron_async.Persistent.Client.create dir in
  let chan = Uri.of_string "aeron:ipc" in
  let streamID = 10l in
  let got = Ivar.create () in
  let on_message buf = Ivar.fill_if_empty got (Iobuf.to_string buf) in
  let%bind subscription =
    Aeron_async.Persistent.add_subscription client chan ~streamID on_message
  in
  let _subscription, _constants = Or_error.ok_exn subscription in
  let%bind publication =
    Aeron_async.Persistent.add_exclusive_publication
      client
      chan
      ~streamID
      (Aeron_async.Encoder.alloc Bigstring.of_string)
  in
  let publication, _constants = Or_error.ok_exn publication in
  (* An offer is refused until the subscriber has been seen: retry. *)
  let rec offer () =
    match%bind Aeron_async.Persistent.offer publication "hello" with
    | Ok (Ok (_ : int)) -> Deferred.unit
    | Ok (Error _) | Error _ ->
      let%bind () = Clock_ns.after (Time_ns.Span.of_int_ms 10) in
      offer ()
  in
  let%bind () = offer () in
  let%bind message = Ivar.read got in
  print_endline message;
  Aeron_async.Persistent.Client.close client
;;
```

## Using it

### Subscriptions

The handler is given each message as an `Iobuf` window on the subscription's
own buffer: no copy, no pipe, no system call in between. The window is only
valid until the handler returns.

An Aeron subscription is shared memory with no file descriptor behind it, so
it has to be polled. One loop does that for every subscription in the
process:

- Each pass polls, in a single call into C, the subscriptions that have a
  publisher (an *image*), or are closing.
- The others are only asked every 100 ms whether that has changed, so a
  process may subscribe to hundreds of streams of which few are ever
  published, and pays for the live ones. A stream's first publisher is
  therefore noticed within 100 ms; what it publishes meanwhile waits in the
  image.
- A pass takes at most `max_fragments` (default 10) from each subscription.
  When one fills that budget the loop yields and runs again at once;
  otherwise it sleeps for `period` (default 1 ms; the shortest any live
  subscription asked for).

`Aeron_async.saturated_polls ()` counts the polls that filled their budget.
Export it: a stream that is falling behind looks like a quiet one in every
other figure.

### Publications

`Encoder.alloc` builds a `Bigstring` per message; `Encoder.direct` writes into
a buffer claimed straight from the term buffer, given a size and a writer.
`offer` reports Aeron's own refusals (`NotConnected`, back pressure, ...) as
values. `offer_bounded` also bounds the wait, and cancels the message rather
than let it be delivered late once the publication reconnects.

### Surviving the driver

A plain client (`Aeron_async.create`) makes progress only while its owner
calls `do_work_exn`, and once that raises, the client is dead for good, with
everything added through it. `Aeron_async.Persistent` drives the client
itself, rebuilds it when it dies (a restarted driver, a suspended host), and
adds its publications and subscriptions again.

## The `aeroncli` tool

```sh
aeroncli subscribe -p /dev/shm/aeron-$USER -s 10
aeroncli publish   -p /dev/shm/aeron-$USER -s 10 -sz 64 [-direct]
aeroncli version
```

## Building and testing

```sh
dune build
dune runtest
```

`dune runtest` needs no media driver. The tests that do are run by hand; they
start and kill their own `aeronmd`, in a directory you name:

```sh
dune exec test/manual_persistent_driver_test.exe -- /dev/shm/aeron-test
```

[Aeron]: https://github.com/aeron-io/aeron
[Async]: https://github.com/janestreet/async
[aur]: https://aur.archlinux.org/packages/aeron

## License

ISC; see [LICENSE](LICENSE).
