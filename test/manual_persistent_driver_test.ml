(* Manual, not-run-in-CI check against a real [aeronmd]: spins up the actual
   media driver, wires a [Persistent.Client] publication and subscription
   over it, kills the driver mid-stream (the same failure a host suspend
   produces -- the client's conductor hits a driver timeout), restarts it,
   and confirms the publication/subscription come back on their own instead
   of staying silently dead. Not wired into the dune test runner: it forks
   real [aeronmd] processes and needs generous wall-clock waits for driver
   timeouts, which doesn't belong in `dune runtest`. Run with:

     dune exec lib/aeron/test/manual_persistent_driver_test.exe -- <aeron-dir>
*)
open Core
open Async

let src = Logs.Src.create "manual_persistent_driver_test"

module Lo = (val Logs.src_log src : Logs.LOG)

let driver_timeout = Time_ns.Span.of_int_sec 2

let spawn_driver ?(force_recreate = false) dir =
  let args =
    [ "-Daeron.dir=" ^ dir ]
    @
    if force_recreate
    then
      (* Without this, a driver killed (rather than shut down cleanly)
         leaves a heartbeat in cnc.dat that a driver started on the same
         dir considers "active" for ~10s and refuses to touch --
         "Device or resource busy". Force past that so the test doesn't
         have to sleep out the driver's own liveness window. *)
      [ "-Daeron.dir.delete.on.start=true" ]
    else []
  in
  Process.create_exn ~prog:"aeronmd" ~args ()
;;

let wait_for_file ?(timeout = Time_ns.Span.of_int_sec 10) path =
  let deadline = Time_ns.add (Time_ns.now ()) timeout in
  let rec loop () =
    if Sys_unix.file_exists_exn path
    then Deferred.unit
    else if Time_ns.( > ) (Time_ns.now ()) deadline
    then failwithf "timed out waiting for %s" path ()
    else Clock_ns.after (Time_ns.Span.of_int_ms 100) >>= loop
  in
  loop ()
;;

(* Retry [f] until it returns [Some _] or [timeout] elapses -- used both to
   wait for a message to arrive at the subscriber and to wait for a
   publication offer to succeed again after a reconnect, since neither
   happens on a fixed schedule. Bounds the whole loop with
   [Clock_ns.with_timeout] rather than checking a deadline between
   iterations: a single [f ()] call that never resolves (which is exactly
   the kind of regression this harness exists to catch) must not defeat the
   timeout by never letting the loop check it. *)
let retry ?(timeout = Time_ns.Span.of_int_sec 15) ~what f =
  let rec loop () =
    f ()
    >>= function
    | Some x -> return x
    | None -> Clock_ns.after (Time_ns.Span.of_int_ms 200) >>= loop
  in
  Clock_ns.with_timeout timeout (loop ())
  >>| function
  | `Result x -> x
  | `Timeout -> failwithf "timed out waiting for: %s" what ()
;;

(* Keeps offering and waiting for delivery cleanly separate: re-offering on
   every poll tick until a message is *seen* (rather than stopping once the
   offer itself succeeds) sends duplicates whenever delivery lags one tick
   behind the offer, and a stray duplicate left in [received] then corrupts
   whichever check runs next. *)
let offer_until_ok ~timeout pub msg =
  retry ~timeout ~what:(sprintf "offer %s succeeds" msg) (fun () ->
    Aeron_async.Persistent.offer pub msg
    >>| function
    | Error err ->
      Lo.app (fun m -> m "offer not ready yet: %a" Error.pp err);
      None
    | Ok (Error offer_err) ->
      Lo.app (fun m ->
        m "offer error: %s" (Sexp.to_string_hum (Aeron.OfferError.sexp_of_t offer_err)));
      None
    | Ok (Ok (n : int)) ->
      Lo.app (fun m -> m "offer succeeded (pos %d)" n);
      Some ())
;;

let wait_for_message ~timeout received =
  retry ~timeout ~what:"message delivered" (fun () -> return (Queue.dequeue received))
;;

(* A subscription with no publisher is not polled, only looked at now and then:
   a publisher that comes late, leaves, and is replaced must each time be picked
   up, and closing a subscription nobody ever published to must still end. *)
let check_publishers_come_and_go dir =
  let chan = Uri.of_string "aeron:ipc" in
  let streamID = 4300l in
  let received = Queue.create () in
  (* A raw client only makes progress while its owner drives it. *)
  let connect () =
    Aeron_async.create ~driver_timeout dir
    >>| Or_error.ok_exn
    >>| fun (client, (_ : Aeron_async.Event.t Pipe.Reader.t)) ->
    let closing = Ivar.create () in
    Clock_ns.every ~stop:(Ivar.read closing) (Time_ns.Span.of_int_ms 1) (fun () ->
      Aeron_async.do_work_exn client);
    let close () =
      Ivar.fill_exn closing ();
      Aeron_async.close client
    in
    client, close
  in
  let on_msg buf = Queue.enqueue received (Iobuf.to_string buf) in
  let publish_once msg =
    connect ()
    >>= fun (client, close) ->
    Aeron_async.add_exclusive_publication
      client
      chan
      ~streamID
      (Aeron_async.Encoder.alloc Bigstring.of_string)
    >>| Or_error.ok_exn
    >>= fun (pub, _) ->
    retry ~what:(sprintf "offer %s" msg) (fun () ->
      Aeron_async.offer client pub msg
      >>| function
      | Ok (Ok (_ : int)) -> Some ()
      | Ok (Error _) | Error _ -> None)
    >>= fun () ->
    wait_for_message ~timeout:(Time_ns.Span.of_int_sec 15) received
    >>= fun got ->
    if not (String.equal got msg) then failwithf "expected %s, got %s" msg got ();
    Lo.app (fun m -> m "PASS: %s delivered" msg);
    close ()
  in
  connect ()
  >>= fun (subscriber, close_subscriber) ->
  Aeron_async.add_subscription subscriber chan ~streamID on_msg
  >>| Or_error.ok_exn
  >>= fun (sub, _) ->
  Aeron_async.add_subscription subscriber chan ~streamID:4301l ignore
  >>| Or_error.ok_exn
  >>= fun (silent, _) ->
  Clock_ns.after (Time_ns.Span.of_int_ms 500)
  >>= fun () ->
  publish_once "late publisher"
  >>= fun () ->
  (* Past the driver's publication linger, so the first image is gone. *)
  Clock_ns.after (Time_ns.Span.of_int_sec 8)
  >>= fun () ->
  if Aeron_async.is_connected sub then failwith "the first publisher never went away";
  publish_once "replacement publisher"
  >>= fun () ->
  Clock_ns.with_timeout
    (Time_ns.Span.of_int_sec 10)
    (Aeron_async.close_subscription subscriber silent
     >>= fun () -> Aeron_async.close_subscription subscriber sub)
  >>= function
  | `Timeout -> failwith "closing subscriptions did not end"
  | `Result () ->
    Lo.app (fun m -> m "PASS: subscriptions closed");
    close_subscriber ()
;;

let main dir () =
  Core_unix.mkdir_p dir;
  let received = Queue.create () in
  let version = Aeron.Version.current () in
  Lo.app (fun m -> m "linked against %a" Aeron.Version.pp version);
  Lo.app (fun m -> m "=== starting aeronmd #1 in %s ===" dir);
  spawn_driver dir
  >>= fun driver1 ->
  wait_for_file (dir ^/ "cnc.dat")
  >>= fun () ->
  Lo.app (fun m -> m "driver up (pid %s)" (Pid.to_string (Process.pid driver1)));
  Lo.app (fun m -> m "=== phase 0: our own close is reported as Closed, not an error ===");
  Aeron_async.create ~driver_timeout dir
  >>= fun created ->
  let raw, events = Or_error.ok_exn created in
  Aeron_async.close raw
  >>= fun () ->
  Clock_ns.with_timeout (Time_ns.Span.of_int_sec 5) (Pipe.read events)
  >>= fun first ->
  (match first with
   | `Result (`Ok Aeron_async.Event.Closed) ->
     Lo.app (fun m -> m "PASS: close reported as Event.Closed")
   | `Result (`Ok e) ->
     failwithf
       "close: expected Event.Closed, got %s"
       (Sexp.to_string_hum (Aeron_async.Event.sexp_of_t e))
       ()
   | `Result `Eof -> failwith "close: event pipe ended without Closed"
   | `Timeout -> failwith "close: no event within 5s");
  Lo.app (fun m -> m "=== phase 0b: publishers coming and going ===");
  check_publishers_come_and_go dir
  >>= fun () ->
  let chan = Uri.of_string "aeron:ipc" in
  let streamID = 4200l in
  let client = Aeron_async.Persistent.Client.create ~driver_timeout dir in
  let encoder = Aeron_async.Encoder.alloc Bigstring.of_string in
  let on_msg buf =
    let s = Iobuf.to_string buf in
    Lo.app (fun m -> m "subscriber got: %s" s);
    Queue.enqueue received s
  in
  Aeron_async.Persistent.add_exclusive_publication client chan ~streamID encoder
  >>= fun pub_res ->
  let pub, (pub_consts : Aeron.pub_consts) = Or_error.ok_exn pub_res in
  Aeron_async.Persistent.add_subscription client chan ~streamID on_msg
  >>= fun sub_res ->
  let sub, _consts = Or_error.ok_exn sub_res in
  (* Give the pub/sub images time to find each other over IPC before the
     first offer. *)
  Clock_ns.after (Time_ns.Span.of_int_ms 500)
  >>= fun () ->
  Lo.app (fun m -> m "=== phase 1: publish/subscribe against a live driver ===");
  offer_until_ok ~timeout:(Time_ns.Span.of_int_sec 15) pub "hello-1"
  >>= fun () ->
  wait_for_message ~timeout:(Time_ns.Span.of_int_sec 15) received
  >>= fun msg ->
  if String.equal msg "hello-1"
  then Lo.app (fun m -> m "PASS: phase 1 (%s)" msg)
  else failwithf "phase 1: unexpected message %s" msg ();
  Aeron_async.is_driver_active dir
  >>= fun active ->
  if active
  then Lo.app (fun m -> m "PASS: is_driver_active true against a live driver")
  else failwith "is_driver_active: false against a live driver";
  Aeron_async.Persistent.is_connected sub
  >>= fun connected_res ->
  (match Or_error.ok_exn connected_res with
   | true -> Lo.app (fun m -> m "PASS: subscription is_connected true")
   | false -> failwith "subscription is_connected: false with a live publisher");
  Aeron_async.Persistent.Client.counters_reader client
  >>= fun reader_res ->
  let reader = Or_error.ok_exn reader_res in
  let counter_id = pub_consts.publication_limit_counter_id in
  let label = Aeron.Counters.label reader counter_id in
  let type_id = Aeron.Counters.type_id reader counter_id in
  let value = Aeron.Counters.value reader counter_id in
  Lo.app (fun m ->
    m
      "publication limit counter #%ld: type_id=%ld value=%Ld label=%S"
      counter_id
      type_id
      value
      label);
  if String.is_substring label ~substring:"pub-lmt"
  then Lo.app (fun m -> m "PASS: counter label looks like a publication limit")
  else failwithf "counter #%ld: unexpected label %S" counter_id label ();
  let snapshot = Aeron.Counters.snapshot reader in
  Lo.app (fun m -> m "counters snapshot: %d allocated counters" (List.length snapshot));
  if List.exists snapshot ~f:(fun (c : Aeron.Counters.counter) ->
       Int32.equal c.id counter_id)
  then Lo.app (fun m -> m "PASS: snapshot includes the publication limit counter")
  else failwithf "snapshot: counter #%ld missing from the allocated set" counter_id ();
  Lo.app (fun m ->
    m "=== killing aeronmd #1 (pid %s) ===" (Pid.to_string (Process.pid driver1)));
  Process.send_signal driver1 Signal.kill;
  Process.wait driver1
  >>= fun (_ : Unix.Exit_or_signal.t) ->
  (* Past [driver_timeout] the client's conductor must see the driver is
     gone and rebuild itself; give it a comfortable margin. This also gives
     [is_driver_active]'s own heartbeat-staleness check (default
     [timeout_ms] = 1s) room to catch up: right after the kill signal the
     cnc.dat heartbeat is still fresh, since nothing wrote to it since --
     [is_driver_active] would (correctly) still report the driver active
     until that heartbeat ages past its own timeout. *)
  Clock_ns.after (Time_ns.Span.scale driver_timeout 2.)
  >>= fun () ->
  Aeron_async.is_driver_active dir
  >>= fun active ->
  if active
  then failwith "is_driver_active: true well after killing the driver"
  else Lo.app (fun m -> m "PASS: is_driver_active false well after killing the driver");
  (* The client has by now detected the dead driver and invalidated this
     publication (see [MkPublication.create]'s [invalidate]), so its
     persistent connection is genuinely retrying, not merely appearing
     connected on a stale handle -- offering into it should actually
     stall rather than just running slow. A short timeout is enough:
     nothing can make this resolve while driver #2 hasn't started yet. *)
  Aeron_async.Persistent.offer_bounded ~timeout:(Time_ns.Span.of_int_ms 500) ~dir pub "hello-stall"
  >>= fun stall_res ->
  (match Or_error.ok_exn stall_res with
   | Aeron_async.Stalled { driver_active = Some false; pub_connected } ->
     Lo.app (fun m ->
       m
         !"PASS: offer_bounded reports Stalled (driver_active=false, pub_connected=%{sexp:bool \
           option})"
         pub_connected)
   | outcome ->
     failwithf
       "offer_bounded: expected Stalled with driver_active=Some false, got %s"
       (Sexp.to_string_hum (Aeron_async.sexp_of_offer_outcome outcome))
       ());
  Lo.app (fun m -> m "=== starting aeronmd #2 (same dir) ===");
  spawn_driver ~force_recreate:true dir
  >>= fun driver2 ->
  wait_for_file (dir ^/ "cnc.dat")
  >>= fun () ->
  Lo.app (fun m -> m "driver up (pid %s)" (Pid.to_string (Process.pid driver2)));
  Lo.app (fun m ->
    m "=== phase 2: publication/subscription must reconnect on their own ===");
  offer_until_ok ~timeout:(Time_ns.Span.of_int_sec 30) pub "hello-2"
  >>= fun () ->
  wait_for_message ~timeout:(Time_ns.Span.of_int_sec 15) received
  >>= fun msg ->
  if String.equal msg "hello-2"
  then Lo.app (fun m -> m "PASS: phase 2 (%s) -- survived the driver dying" msg)
  else failwithf "phase 2: unexpected message %s" msg ();
  (* The "hello-stall" attempt from before the reconnect was cancelled, not
     merely given up on -- a naive [Clock_ns.with_timeout] wrapper (an
     earlier version of [offer_bounded], caught only by actually running
     this test) let that same attempt fire for real once the publication
     reconnected, delivering it late and ahead of "hello-2" even though
     "hello-2" was offered, and actually sent, after the reconnect had
     already happened. Give any such stray delivery a moment to show up,
     then confirm the queue is otherwise empty. *)
  Clock_ns.after (Time_ns.Span.of_int_sec 1)
  >>= fun () ->
  (match Queue.to_list received with
   | [] -> Lo.app (fun m -> m "PASS: the stalled offer from before the reconnect never landed")
   | strays ->
     failwithf
       "the stalled \"hello-stall\" offer was sent anyway, after the reconnect: %s"
       (String.concat ~sep:", " strays)
       ());
  Aeron_async.is_driver_active dir
  >>= fun active ->
  if active
  then Lo.app (fun m -> m "PASS: is_driver_active true again against driver #2")
  else failwith "is_driver_active: false against a live driver #2";
  Aeron_async.Persistent.is_connected sub
  >>= fun connected_res ->
  (match Or_error.ok_exn connected_res with
   | true -> Lo.app (fun m -> m "PASS: subscription is_connected true again after reconnect")
   | false -> failwith "subscription is_connected: false after reconnect");
  Aeron_async.Persistent.offer_bounded ~dir pub "hello-3"
  >>= fun sent_res ->
  (match Or_error.ok_exn sent_res with
   | Aeron_async.Sent (Ok _) -> Lo.app (fun m -> m "PASS: offer_bounded reports Sent once reconnected")
   | outcome ->
     failwithf
       "offer_bounded: expected Sent (Ok _) once reconnected, got %s"
       (Sexp.to_string_hum (Aeron_async.sexp_of_offer_outcome outcome))
       ());
  Aeron_async.Persistent.Client.close client
  >>= fun () ->
  Process.send_signal driver2 Signal.kill;
  Process.wait driver2
  >>| fun (_ : Unix.Exit_or_signal.t) -> Lo.app (fun m -> m "=== all phases passed ===")
;;

let () =
  Logs.set_reporter (Logs.format_reporter ());
  (* [Debug], the most verbose: [App] alone (Logs's ordering runs
     App < Error < Warning < Info < Debug) would filter out every [Lo.err]
     [Aeron_async] itself logs on reconnect, which is the whole point of
     watching this run. *)
  Logs.set_level (Some Logs.Debug);
  let dir =
    match Sys.get_argv () with
    | [| _; dir |] -> dir
    | _ -> "/tmp/aeron-persistent-test"
  in
  Async.Thread_safe.block_on_async_exn (main dir)
;;
