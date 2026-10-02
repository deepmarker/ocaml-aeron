open Core
open Async
open Aeron
open Aeron_async

let src = Logs.Src.create "aeron.main"

module Lo = (val Logs.src_log src : Logs.LOG)

let cb iobuf =
  (* Iter of iobuf and assert that each byte contains wrapped
     position. *)
  let len = Iobuf.length iobuf in
  for i = 0 to len - 1 do
    let x = Iobuf.Consume.uint8 iobuf in
    (* Lo.debug (fun m -> m "%d %d %d" i x (i mod 256)); *)
    assert (x = i mod 256)
  done;
  Lo.app (fun m -> m "(%d bytes payload)" len)
;;

let subscribe_direct ?driver_timeout prefix chan streamID =
  create ?driver_timeout prefix
  >>=? fun (conn, events) ->
  don't_wait_for
    (Pipe.iter_without_pushback events ~f:(fun e ->
       Option.iter (Aeron_async.Event.to_error e) ~f:(fun err ->
         Lo.err (fun m -> m "%a" Error.pp err))));
  let terminate = Ivar.create () in
  Signal.(handle terminating ~f:(fun _ -> Ivar.fill_if_empty terminate ()));
  Clock_ns.every
    ~stop:(Ivar.read terminate)
    Time_ns.Span.(of_int_ms 10)
    (fun () ->
       try Aeron_async.do_work_exn conn with
       | exn -> Lo.err (fun m -> m "%a" Exn.pp exn));
  let streamID = Int32.of_int_exn streamID in
  let handle client =
    Lo.debug (fun m -> m "start handle");
    Aeron_async.add_subscription client chan ~streamID cb
    >>= function
    | Error err ->
      Lo.err (fun m -> m "%a" Error.pp err);
      Deferred.unit
    | Ok (_sub, consts) ->
      Lo.info (fun m ->
        m "Subscription created %a" Sexp.pp (Subscription.sexp_of_consts consts));
      (* Important: wait till client is closed before looping. *)
      Deferred.any [ Ivar.read terminate; close_finished client ]
  in
  let rec loop () =
    if Ivar.is_full terminate
    then Deferred.Or_error.ok_unit
    else handle conn >>= fun () -> close conn >>= loop
  in
  loop ()
;;

let subscribe =
  Command.async_or_error
    ~summary:"Basic subscriber"
    (let open Command.Let_syntax in
     [%map_open
       let prefix =
         flag_optional_with_default_doc
           "p"
           string
           String.sexp_of_t
           ~default:("/dev/shm/aeron-" ^ Sys.getenv_exn "LOGNAME")
           ~doc:"STRING aeron.dir location specified as prefix"
       and chan =
         flag_optional_with_default_doc
           "chan"
           string
           sexp_of_string
           ~default:"aeron:ipc"
           ~doc:"URI default channel to subscribe to"
       and streamID =
         flag_optional_with_default_doc
           "s"
           int
           Int.sexp_of_t
           ~default:10
           ~doc:"INT stream-id to use"
       and driver_timeout =
         flag
           "driver-timeout"
           (optional Time_ns_unix.Span.arg_type)
           ~doc:"SPAN set driver liveliness timeout"
       and () = Logs_async_reporter.set_level_via_param []
       and () = Logs_async_reporter.set_color_via_param () in
       fun () ->
         Logs.set_reporter (Logs_async_reporter.reporter ());
         let chan = Uri.of_string chan in
         subscribe_direct ?driver_timeout prefix chan streamID])
;;

let publish driver_timeout dir channel streamID sz direct =
  let channel = Uri.of_string channel in
  create ?driver_timeout dir
  >>=? fun (conn, events) ->
  don't_wait_for
    (Pipe.iter_without_pushback events ~f:(fun e ->
       Option.iter (Aeron_async.Event.to_error e) ~f:(fun err ->
         Lo.err (fun m -> m "%a" Error.pp err))));
  let terminate = Ivar.create () in
  Clock_ns.every
    ~stop:(Ivar.read terminate)
    Time_ns.Span.(of_int_ms 10)
    (fun () ->
       try Aeron_async.do_work_exn conn with
       | exn -> Lo.err (fun m -> m "%a" Exn.pp exn));
  let buf = Bigstring.create sz in
  let msg = Iobuf.of_bigstring buf in
  for i = 0 to sz - 1 do
    Iobuf.Fill.int8_trunc msg i
  done;
  let connect client =
    Lo.info (fun m -> m "Client created");
    let streamID = Int32.of_int_exn streamID in
    match direct with
    | true ->
      Aeron_async.add_exclusive_publication
        client
        channel
        ~streamID
        (Aeron_async.Encoder.direct
           (fun _ -> sz)
           (fun aeronbuf mybuf -> Bigstring.blito ~src:mybuf ~dst:aeronbuf ()))
      >>=? fun (pub, consts) ->
      Lo.info (fun m -> m "Exclusive publication created");
      Lo.info (fun m -> m "%a" Sexp.pp (Aeron.sexp_of_pub_consts consts));
      let rec loop pub i =
        (* Make it ready to consume. *)
        match is_closed client || Ivar.is_full terminate with
        | true -> Deferred.Or_error.ok_unit
        | false ->
          offer client pub buf
          >>|? (function
           | Ok ofs -> Lo.app (fun m -> m "New offset %d" ofs)
           | Error x -> Lo.err (fun m -> m "%a" Sexp.pp (Aeron.OfferError.sexp_of_t x)))
          >>=? fun () ->
          Clock_ns.after (Time_ns.Span.of_int_sec 1) >>= fun () -> loop pub (succ i)
      in
      loop pub 0
    | false ->
      Aeron_async.add_exclusive_publication
        client
        channel
        ~streamID
        (Aeron_async.Encoder.alloc Fn.id)
      >>=? fun (pub, consts) ->
      Lo.info (fun m -> m "Exclusive publication created");
      Lo.info (fun m -> m "%a" Sexp.pp (Aeron.sexp_of_pub_consts consts));
      let rec loop pub i =
        (* Make it ready to consume. *)
        match is_closed client || Ivar.is_full terminate with
        | true -> Deferred.Or_error.ok_unit
        | false ->
          offer client pub buf
          >>|? (function
           | Ok ofs -> Lo.app (fun m -> m "New offset %d" ofs)
           | Error x -> Lo.err (fun m -> m "%a" Sexp.pp (Aeron.OfferError.sexp_of_t x)))
          >>=? fun () ->
          Clock_ns.after (Time_ns.Span.of_int_sec 1) >>= fun () -> loop pub (succ i)
      in
      loop pub 0
  in
  let rec loop () =
    if Ivar.is_full terminate then Deferred.Or_error.ok_unit else connect conn >>=? loop
  in
  Signal.(handle terminating ~f:(fun _ -> Ivar.fill_if_empty terminate ()));
  loop ()
;;

let publish =
  Command.async_or_error
    ~summary:"Basic subscriber"
    (let open Command.Let_syntax in
     [%map_open
       let prefix =
         flag_optional_with_default_doc
           "p"
           string
           String.sexp_of_t
           ~default:("/dev/shm/aeron-" ^ Sys.getenv_exn "LOGNAME")
           ~doc:"STRING aeron.dir location specified as prefix"
       and chan =
         flag_optional_with_default_doc
           "chan"
           string
           String.sexp_of_t
           ~default:"aeron:ipc"
           ~doc:"URI default channel to publish to"
       and streamID =
         flag_optional_with_default_doc
           "s"
           int
           Int.sexp_of_t
           ~default:10
           ~doc:"INT stream-id to use"
       and timeout =
         flag
           "driver-timeout"
           (optional Time_ns_unix.Span.arg_type)
           ~doc:"SPAN set driver liveliness timeout"
       and sz =
         flag_optional_with_default_doc
           "sz"
           int
           sexp_of_int
           ~default:10
           ~doc:"INT Size of messages sent"
       and direct = flag "direct" no_arg ~doc:" Use claim instead of offer"
       and () = Logs_async_reporter.set_level_via_param []
       and () = Logs_async_reporter.set_color_via_param () in
       fun () ->
         Logs.set_reporter (Logs_async_reporter.reporter ());
         publish timeout prefix chan streamID sz direct])
;;

let cmds =
  Command.group ~summary:"Aeron Armyknife" [ "subscribe", subscribe; "publish", publish ]
;;

let () = Command_unix.run cmds
