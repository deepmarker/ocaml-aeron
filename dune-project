(lang dune 3.5)

(name aeron)

(generate_opam_files true)

(source
 (github deepmarker/ocaml-aeron))

(authors "Vincent Bernardoff")

(maintainers "Vincent Bernardoff")

(license ISC)

(package
 (name aeron)
 (synopsis "Bindings to the Aeron C client")
 (description
  "Bindings to the Aeron C client: publications, subscriptions and counters, over a separately running media driver.")
 (depends
  ocaml
  dune
  bigstringaf
  uri
  sexplib
  ppx_sexp_conv
  ppx_cstruct)
 (tags
  (aeron messaging ipc)))

(package
 (name aeron_async)
 (synopsis "Async interface to the Aeron C client")
 (description
  "Async layer over the aeron bindings, with publications and subscriptions that reconnect when the media driver goes away.")
 (depends
  ocaml
  dune
  (aeron (= :version))
  core
  core_unix
  async
  uri-sexp
  logs
  logs-async-reporter
  ppx_jane
  (alcotest :with-test)
  (alcotest-async :with-test))
 (tags
  (aeron messaging ipc async)))
