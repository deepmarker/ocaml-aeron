(* A channel reaches Aeron as it was written. *)
let () =
  List.iter
    (fun channel ->
       let sent = Aeron.channel_of_uri (Uri.of_string channel) in
       if not (String.equal sent channel)
       then failwith (Printf.sprintf "%s became %s" channel sent))
    [ "aeron:ipc"
    ; "aeron:ipc?term-length=8m"
    ; "aeron:udp?endpoint=127.0.0.1:40130|term-length=8m"
    ; "aeron:udp?endpoint=224.0.1.1:40456|interface=10.0.0.0/24|mtu=8k"
    ]
;;
