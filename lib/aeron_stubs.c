#include "caml/mlvalues.h"
#include <endian.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <caml/alloc.h>
#include <caml/memory.h>
#include <caml/custom.h>
#include <caml/fail.h>
#include <caml/bigarray.h>
#include <aeron/aeronc.h>

// Helper function to ensure all bytes are written
static ssize_t write_all(int fd, const void *buffer, size_t length) {
    const char *ptr = (const char *)buffer;
    size_t remaining = length;
    ssize_t written;

    while (remaining > 0) {
        written = write(fd, ptr, remaining);
        if (written <= 0) {
            if (errno == EINTR)
                continue;  // Interrupted by signal, try again
            return -1;     // Real error
        }

        ptr += written;
        remaining -= written;
    }

    return length;
}

// The two client callbacks that run on Aeron's conductor thread share one
// pipe, each frame saying which it is (see [Aeron_async.Event]):
//   be32 kind, be32 errcode, be32 message length, message bytes.
// [FRAME_ERROR] carries an [aeron_error_handler_t] code and message;
// [FRAME_CLOSED] is the [aeron_on_close_client_t] notification, which has
// neither (errcode 0, empty message).
enum { FRAME_ERROR = 0, FRAME_CLOSED = 1 };

static void write_frame(int fd, int kind, int errcode, const char *message) {
    size_t message_len = strlen(message);
    if (message_len > UINT16_MAX) {
        message_len = UINT16_MAX;  // Limit message length
    }

    uint32_t be_kind = htobe32(kind);
    uint32_t be_errcode = htobe32(errcode);
    uint32_t be_message_len = htobe32(message_len);

    // Write all parts with error checking
    write_all(fd, &be_kind, sizeof(be_kind));
    write_all(fd, &be_errcode, sizeof(be_errcode));
    write_all(fd, &be_message_len, sizeof(be_message_len));
    write_all(fd, message, message_len);
}

static void forward_errors(void *clientd, int errcode, const char *message) {
    // How do I read a be 16 bits integer from clientd?
    int fd = be16toh(*(uint16_t *)clientd);
    write_frame(fd, FRAME_ERROR, errcode, message);
}

// Called by [aeron_client_t] from its own conductor thread when the client
// is closing, whether that is us calling [aeron_close] or the conductor
// giving up on its own (e.g. a driver timeout). Aeron reports this as a
// notification, not an error. Neither this nor [forward_errors] above may
// touch the OCaml runtime -- the conductor thread does not hold it -- hence
// the same raw fd + [write(2)] channel, the frame's kind telling them apart.
static void forward_close(void *clientd) {
    int fd = be16toh(*(uint16_t *)clientd);
    write_frame(fd, FRAME_CLOSED, 0, "");
}

CAMLprim value ml_aeron_context_init(value ba) {
    CAMLparam1(ba);
    aeron_context_t *ctx;
    int ret = aeron_context_init(&ctx);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    ret = aeron_context_set_error_handler(ctx, forward_errors, Caml_ba_data_val(ba));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    ret = aeron_context_set_on_close_client(ctx, forward_close, Caml_ba_data_val(ba));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_ptr(ctx));
}

CAMLprim value ml_aeron_context_close (value ctx) {
    CAMLparam1(ctx);
    int ret = aeron_context_close(Ptr_val(ctx));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_context_set_dir(value ctx, value dir) {
    CAMLparam2(ctx, dir);
    int ret = aeron_context_set_dir(Ptr_val(ctx), String_val(dir));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_context_set_driver_timeout_ms(value ctx, value ms) {
    CAMLparam2(ctx, ms);
    int ret = aeron_context_set_driver_timeout_ms(Ptr_val(ctx), Long_val(ms));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_context_get_driver_timeout_ms(value ctx) {
    uint64_t ret = aeron_context_get_driver_timeout_ms(Ptr_val(ctx));
    return Val_long(ret);
}

CAMLprim value ml_aeron_context_set_use_conductor_agent_invoker(value ctx, value x) {
    CAMLparam2(ctx, x);
    int ret = aeron_context_set_use_conductor_agent_invoker(Ptr_val(ctx), Bool_val(x));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_context_get_use_conductor_agent_invoker(value ctx) {
    bool ret = aeron_context_get_use_conductor_agent_invoker(Ptr_val(ctx));
    return Val_bool(ret);
}

CAMLprim value ml_aeron_init (value ctx) {
    CAMLparam1(ctx);
    aeron_t *cli;
    int ret = aeron_init(&cli, Ptr_val(ctx));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_ptr(cli));
}

CAMLprim value ml_aeron_start (value client) {
    CAMLparam1(client);
    int ret = aeron_start(Ptr_val(client));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_main_do_work(value client) {
    return Val_int(aeron_main_do_work(Ptr_val(client)));
}

CAMLprim value ml_aeron_errmsg(value unit) {
  CAMLparam1(unit);
  CAMLlocal1(msg);
  msg = caml_copy_string(aeron_errmsg());
  CAMLreturn(msg);
}

CAMLprim value ml_aeron_errcode(value unit) {
    return Val_long(aeron_errcode());
}

CAMLprim value ml_aeron_close (value client) {
    CAMLparam1(client);
    int ret = aeron_close(Ptr_val(client));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

// aeron_is_driver_active_with_cnc (aeron_driver_context.c) calls log_func
// unconditionally, with no NULL check, on every branch that's actually
// exercised when [dirname] already exists as a directory -- which is the
// common case here, since [dirname] is the client's own aeron.dir. Passing
// NULL segfaults on essentially every real call; this discards the
// diagnostic strings instead.
static void noop_log(const char *message) {
    (void)message;
}

// Checks whether a media driver is live in [dirname] without opening a
// client against it: reads its cnc.dat heartbeat directly and blocks up to
// [timeout_ms] only if it looks stale, rather than going through the
// connect-and-time-out path [ml_aeron_init] would. No client, no context,
// nothing to close either way.
//
// Despite being declared in aeronc.h, aeron_is_driver_active is only
// exported by libaeron_driver.so, not libaeron.so: it's implemented in
// aeron-driver/src/main/c/aeron_driver_context.c and is what aeronmd
// itself runs on its own startup to refuse to start a second driver
// against a directory another one is already live in -- not a
// client-conductor operation, hence the extra -laeron_driver link flag
// (see lib/dune) this stub alone requires.
CAMLprim value ml_aeron_is_driver_active(value dirname, value timeout_ms) {
    CAMLparam2(dirname, timeout_ms);
    bool active = aeron_is_driver_active(String_val(dirname), Long_val(timeout_ms), noop_log);
    CAMLreturn(Val_bool(active));
}

// Version of the linked client library, baked in at its own build time --
// not the version of whatever driver this process happens to be talking
// to. No aeron_t/aeron_context_t needed for any of these.
CAMLprim value ml_aeron_version_major(value unit) {
    return Val_int(aeron_version_major());
}

CAMLprim value ml_aeron_version_minor(value unit) {
    return Val_int(aeron_version_minor());
}

CAMLprim value ml_aeron_version_patch(value unit) {
    return Val_int(aeron_version_patch());
}

CAMLprim value ml_aeron_version_text(value unit) {
    CAMLparam1(unit);
    CAMLreturn(caml_copy_string(aeron_version_text()));
}

CAMLprim value ml_aeron_version_full(value unit) {
    CAMLparam1(unit);
    CAMLreturn(caml_copy_string(aeron_version_full()));
}

CAMLprim value ml_aeron_version_gitsha(value unit) {
    CAMLparam1(unit);
    CAMLreturn(caml_copy_string(aeron_version_gitsha()));
}

// Counters: aeron_counters_reader(client) hands back a reader over the
// same counters buffer the media driver itself publishes into (positions,
// backpressure, loss, etc) -- maintained by the client, not ours to free.
// One accessor per field rather than a single struct-returning stub,
// mirroring aeron_subscription_constants/aeron_publication_constants
// elsewhere in this file would have meant building an OCaml record from
// inside a C callback for [snapshot]'s all-counters case below; simple
// per-id accessors let that walk live entirely in aeron.ml instead.
CAMLprim value ml_aeron_counters_reader(value client) {
    aeron_counters_reader_t *reader = aeron_counters_reader(Ptr_val(client));
    if (reader == NULL) {
        caml_failwith("aeron_counters_reader: no counters reader for this client");
    }
    return Val_ptr(reader);
}

CAMLprim value ml_aeron_counters_reader_max_counter_id(value reader) {
    return caml_copy_int32(aeron_counters_reader_max_counter_id(Ptr_val(reader)));
}

// Dereferences straight into the shared-memory counter value, the same
// live value the driver itself is concurrently updating -- there is
// nothing to poll or refresh, every call just re-reads it.
CAMLprim value ml_aeron_counters_reader_value(value reader, value counter_id) {
    int64_t *addr = aeron_counters_reader_addr(Ptr_val(reader), Int32_val(counter_id));
    if (addr == NULL) {
        caml_failwith("aeron_counters_reader_addr: invalid counter id");
    }
    return caml_copy_int64(*addr);
}

CAMLprim value ml_aeron_counters_reader_label(value reader, value counter_id) {
    CAMLparam2(reader, counter_id);
    CAMLlocal1(res);
    char buffer[AERON_COUNTER_MAX_LABEL_LENGTH];
    int ret = aeron_counters_reader_counter_label(
        Ptr_val(reader), Int32_val(counter_id), buffer, sizeof(buffer));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    res = caml_alloc_string((size_t)ret);
    memcpy(Bytes_val(res), buffer, (size_t)ret);
    CAMLreturn(res);
}

CAMLprim value ml_aeron_counters_reader_type_id(value reader, value counter_id) {
    int32_t type_id;
    int ret = aeron_counters_reader_counter_type_id(Ptr_val(reader), Int32_val(counter_id), &type_id);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    return caml_copy_int32(type_id);
}

// AERON_COUNTER_RECORD_{UNUSED,ALLOCATED,RECLAIMED} (0/1/-1): [type_id] and
// [label] above only range-check [counter_id], they don't check the slot
// is actually allocated, so a slot that's UNUSED or RECLAIMED reads back
// whatever garbage or stale metadata is still sitting there instead of
// failing. [snapshot] in aeron.ml filters on this before trusting either.
CAMLprim value ml_aeron_counters_reader_state(value reader, value counter_id) {
    int32_t state;
    int ret = aeron_counters_reader_counter_state(Ptr_val(reader), Int32_val(counter_id), &state);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    return caml_copy_int32(state);
}

CAMLprim value ml_aeron_async_add_publication (value client, value uri, value stream_id) {
  CAMLparam3(client, uri, stream_id);
  aeron_async_add_publication_t *pub;
  int ret = aeron_async_add_publication(&pub,
                                        Ptr_val(client),
                                        String_val(uri),
                                        Int32_val(stream_id));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_ptr(pub));
}

CAMLprim value ml_aeron_async_add_excl_publication (value client, value uri, value stream_id) {
  CAMLparam3(client, uri, stream_id);
  aeron_async_add_exclusive_publication_t *pub;
  int ret = aeron_async_add_exclusive_publication(&pub,
                                                  Ptr_val(client),
                                                  String_val(uri),
                                                  Int32_val(stream_id));
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_ptr(pub));
}

CAMLprim value ml_aeron_async_add_publication_poll (value async) {
    CAMLparam1(async);
    CAMLlocal1(res);
    aeron_publication_t *pub;
    int ret = aeron_async_add_publication_poll(&pub, Ptr_val(async));
    switch(ret) {
    case 0:
        CAMLreturn(Val_none);
    case 1:
        res = caml_alloc_some(Val_ptr(pub));
        CAMLreturn(res);
    default:
        caml_failwith(aeron_errmsg());
    }
}

CAMLprim value ml_aeron_async_add_excl_publication_poll (value async) {
    CAMLparam1(async);
    CAMLlocal1(res);
    aeron_exclusive_publication_t *pub;
    int ret = aeron_async_add_exclusive_publication_poll(&pub, Ptr_val(async));
    switch (ret) {
    case 0:
        CAMLreturn(Val_none);
    case 1:
        res = caml_alloc_some(Val_ptr(pub));
        CAMLreturn(res);
    default:
      caml_failwith(aeron_errmsg());
    }
}

CAMLprim value ml_aeron_publication_close(value pub, value a) {
    CAMLparam1(pub);
    int ret = aeron_publication_close(Ptr_val(pub), NULL, NULL);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_excl_publication_close(value pub, value a) {
    CAMLparam1(pub);
    int ret = aeron_exclusive_publication_close(Ptr_val(pub), NULL, NULL);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_publication_is_closed(value pub) {
    return(Val_bool(aeron_publication_is_closed(Ptr_val(pub))));
}

CAMLprim value ml_aeron_excl_publication_is_closed(value pub) {
    return(Val_bool(aeron_exclusive_publication_is_closed(Ptr_val(pub))));
}

CAMLprim value ml_aeron_publication_is_connected(value pub) {
    return(Val_bool(aeron_publication_is_connected(Ptr_val(pub))));
}

CAMLprim value ml_aeron_excl_publication_is_connected(value pub) {
    return(Val_bool(aeron_exclusive_publication_is_connected(Ptr_val(pub))));
}

CAMLprim value ml_aeron_publication_offer(value pub, value buf, value pos, value len) {
    int ret = aeron_publication_offer(Ptr_val(pub),
                                      Caml_ba_data_val(buf)+Long_val(pos),
                                      Long_val(len), NULL, NULL);
    return(Val_long(ret));
}

// Is buf still needed after publication_offer completes or not?


/* Based on the code you've shown, let me clarify about memory
   management in the `ml_aeron_publication_offer` function: */

/* When `aeron_publication_offer` is called, it takes the buffer data,
   position, and length to publish a message. The function is just
   passing a pointer to the buffer data (offset by the position) to
   the C function, which will copy the data to send it over the
   network. */

/* After `aeron_publication_offer` completes, the original buffer is
   no longer needed by Aeron itself - the data would have been either
   copied to internal buffers or transmitted directly. The C function
   doesn't keep a reference to the original buffer. */

/* So, once the function returns, OCaml's garbage collector can safely
   collect the buffer if there are no other references to it in your
   OCaml code. */

CAMLprim value ml_aeron_excl_publication_offer(value pub, value buf, value pos, value len) {
    int ret = aeron_exclusive_publication_offer(Ptr_val(pub),
                                                Caml_ba_data_val(buf)+Long_val(pos),
                                                Long_val(len), NULL, NULL);
    return(Val_long(ret));
}

CAMLprim value ml_aeron_async_add_subscription (value client, value uri, value stream_id) {
    CAMLparam3(client, uri, stream_id);
    aeron_async_add_subscription_t *sub;
    int ret = aeron_async_add_subscription(&sub,
                                           Ptr_val(client),
                                           String_val(uri),
                                           Int32_val(stream_id),
                                           NULL, NULL, NULL, NULL);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_ptr(sub));
}

// Fragments do not go through a pipe, unlike the error/close channel
// above. [forward_errors] and [forward_close] are called by Aeron's own
// conductor thread, which does not hold the OCaml runtime lock, so a raw
// fd is the only thing they may touch. A fragment handler is not that
// kind of callback: it is a visitor, run synchronously inside the
// [aeron_subscription_controlled_poll] call that OCaml itself made, on
// OCaml's own thread, with the lock still held. So it can copy straight
// into a Bigstring OCaml owns -- off-heap, never moved by the GC, and
// held live by the [subscription] record for as long as the subscription.
//
// Doing that through a pipe deadlocked: the writes blocked once the pipe
// filled, and the only reader was the very thread stuck inside the poll.
struct ml_aeron_sub {
    aeron_subscription_t *sub;
    uint8_t *buf;      // borrowed from OCaml, alive as long as the subscription
    size_t buf_len;
    size_t written;    // bytes filled by the poll in progress
    size_t overflow;   // a fragment too big for [buf] at all, else 0
    size_t limit;      // fragments one poll may take
    size_t closed;     // closing or its client gone: never poll [sub] again
};

CAMLprim value ml_aeron_async_add_subscription_poll(value async, value ba, value data,
                                                    value limit) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    int ret = aeron_async_add_subscription_poll(&sub->sub, Ptr_val(async));
    if (ret == 1) {
        sub->buf = Caml_ba_data_val(data);
        sub->buf_len = Caml_ba_array_val(data)->dim[0];
        sub->written = 0;
        sub->overflow = 0;
        sub->limit = Long_val(limit);
        sub->closed = 0;
    }
    return Val_int(ret);
}

// Only the flag: for a subscription whose client is already gone, which
// took the C object with it and leaves nothing to close.
CAMLprim value ml_aeron_subscription_mark_closed(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    sub->closed = 1;
    return Val_unit;
}

CAMLprim value ml_aeron_subscription_closing(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return Val_bool(sub->closed);
}

CAMLprim value ml_aeron_subscription_close(value ba) {
    CAMLparam1(ba);
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    // Flagged first: no poll may reach [sub->sub] once it is being torn down.
    sub->closed = 1;
    int ret = aeron_subscription_close(sub->sub, NULL, NULL);
    if (ret < 0) {
        caml_failwith(aeron_errmsg());
    }
    CAMLreturn(Val_unit);
}

CAMLprim value ml_aeron_subscription_is_closed(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return(Val_bool(aeron_subscription_is_closed(sub->sub)));
}

CAMLprim value ml_aeron_subscription_is_connected(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return(Val_bool(aeron_subscription_is_connected(sub->sub)));
}

// Whether a poll has anything to do here: an image to read, or a closing (or
// an error) to report. Asking for the image count also acknowledges the image
// list, as a poll would, so a subscription that is skipped while it has none
// still lets the conductor reclaim the lists it replaced.
CAMLprim value ml_aeron_subscription_wants_poll(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return Val_bool(sub->closed || aeron_subscription_image_count(sub->sub) != 0);
}

// Correlation IDs distinguish images even when a session ID is reused.
// Take/release each image reference before allocating its boxed OCaml ID.
CAMLprim value ml_aeron_subscription_image_ids(value ba) {
    CAMLparam1(ba);
    CAMLlocal2(ids, id);
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    int n = sub->closed ? 0 : aeron_subscription_image_count(sub->sub);
    if (n < 0) caml_failwith(aeron_errmsg());
    ids = caml_alloc(n, 0);
    for (int i = 0; i < n; i++) Store_field(ids, i, Val_unit);
    for (int i = 0; i < n; i++) {
        aeron_image_t *image = aeron_subscription_image_at_index(sub->sub, i);
        int64_t correlation = 0;
        if (image != NULL) {
            aeron_image_constants_t constants;
            int ret = aeron_image_constants(image, &constants);
            aeron_image_release(image);
            if (ret < 0) caml_failwith(aeron_errmsg());
            correlation = constants.correlation_id;
        }
        id = caml_copy_int64(correlation);
        Store_field(ids, i, id);
    }
    CAMLreturn(ids);
}

CAMLprim value ml_aeron_subscription_channel_status(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return(Val_long(aeron_subscription_channel_status(sub->sub)));
}

CAMLprim value ml_aeron_subscription_constants(value ba) {
    CAMLparam1(ba);
    CAMLlocal2(x, v);
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    aeron_subscription_constants_t consts;
    int ret = aeron_subscription_constants(sub->sub, &consts);
    if (ret < 0)
        caml_failwith(aeron_errmsg());

    x = caml_alloc_tuple(3);
    /* Every boxed field is built into a registered local first: see
     * ml_alloc_publication_consts below for why Store_field(x, i,
     * caml_copy_*(...)) is not safe. */
    v = caml_copy_int64(consts.registration_id);
    Store_field(x, 0, v);
    v = caml_copy_int32(consts.stream_id);
    Store_field(x, 1, v);
    v = caml_copy_int32(consts.channel_status_indicator_id);
    Store_field(x, 2, v);
    CAMLreturn(x);
}

/* Every field here is a *boxed* value, so filling the tuple means allocating
 * twelve times while holding a pointer to it.
 *
 * `Store_field(x, i, caml_copy_int32(v))` is the wrong way to do that, even
 * though it reads like the obvious one. Store_field expands to
 * caml_modify(&Field(x, i), ...), and C does not order the evaluation of the
 * two arguments: the address &Field(x, i) is typically computed first, then
 * caml_copy_int32 runs, allocates, and can trigger a minor collection that
 * promotes x -- after which caml_modify writes the new value through the
 * address x used to live at. The tuple keeps whatever the minor heap left in
 * that slot, and the OCaml side reads a field that was never initialised.
 *
 * That is not theoretical: it landed as an immediate 0 in `session_id`, and a
 * publisher comparing it with Int32.equal dereferenced it and took SIGSEGV.
 * It is intermittent by nature -- it needs that particular allocation to be
 * the one that trips a minor GC -- so it stayed hidden until a caller started
 * reading the constants on every published batch.
 *
 * Hoisting each allocation into a registered local fixes it: the value exists
 * before Store_field is called, and x is re-read after any collection the
 * allocation caused. */
void ml_alloc_publication_consts(value x, aeron_publication_constants_t *consts) {
    CAMLparam1(x);
    CAMLlocal1(v);
    v = caml_copy_int64(consts->original_registration_id);
    Store_field(x, 0, v);
    v = caml_copy_int64(consts->registration_id);
    Store_field(x, 1, v);
    v = caml_copy_int64(consts->max_possible_position);
    Store_field(x, 2, v);
    v = caml_copy_int64(consts->position_bits_to_shift);
    Store_field(x, 3, v);
    v = caml_copy_int64(consts->term_buffer_length);
    Store_field(x, 4, v);
    v = caml_copy_int64(consts->max_message_length);
    Store_field(x, 5, v);
    v = caml_copy_int64(consts->max_payload_length);
    Store_field(x, 6, v);
    v = caml_copy_int32(consts->stream_id);
    Store_field(x, 7, v);
    v = caml_copy_int32(consts->session_id);
    Store_field(x, 8, v);
    v = caml_copy_int32(consts->initial_term_id);
    Store_field(x, 9, v);
    v = caml_copy_int32(consts->publication_limit_counter_id);
    Store_field(x, 10, v);
    v = caml_copy_int32(consts->channel_status_indicator_id);
    Store_field(x, 11, v);
    CAMLreturn0;
}

CAMLprim value ml_aeron_publication_constants(value pub) {
    CAMLparam1(pub);
    CAMLlocal1(x);
    aeron_publication_constants_t consts;
    int ret = aeron_publication_constants(Ptr_val(pub), &consts);
    if (ret < 0)
        caml_failwith(aeron_errmsg());

    x = caml_alloc_tuple(12);
    ml_alloc_publication_consts(x, &consts);
    CAMLreturn(x);
}

CAMLprim value ml_aeron_excl_publication_constants(value pub) {
    CAMLparam1(pub);
    CAMLlocal1(x);
    aeron_publication_constants_t consts;
    int ret = aeron_exclusive_publication_constants(Ptr_val(pub), &consts);
    if (ret < 0)
      caml_failwith(aeron_errmsg());

    x = caml_alloc_tuple(12);
    ml_alloc_publication_consts(x, &consts);
    CAMLreturn(x);
}

// Appends [header][payload] to the subscription's buffer, and declines the
// fragment when there is no room.
//
// AERON_ACTION_ABORT is what makes that safe: it ends the poll *without*
// advancing the read position past this fragment, so the same fragment is
// redelivered by the next poll once OCaml has drained the buffer. Nothing
// is lost and nothing half-written has to be remembered. That is the whole
// reason for [aeron_subscription_controlled_poll] over the plain
// [aeron_subscription_poll]: the plain handler returns void and so has no
// way to say "not this one, not yet".
static aeron_controlled_fragment_handler_action_t poll_handler(
    void *clientd, const uint8_t *buffer, size_t length, aeron_header_t *header) {
    if (clientd == NULL) {
        return AERON_ACTION_ABORT;
    }
    struct ml_aeron_sub *sub = clientd;
    size_t need = sizeof(aeron_header_values_t) + length;

    // Too big for an *empty* buffer: redelivering it forever would be a
    // silent livelock, so record it for [ml_aeron_subscription_poll] to
    // raise on once it sees the buffer could not be drained any further.
    if (need > sub->buf_len) {
        sub->overflow = need;
        return AERON_ACTION_ABORT;
    }
    if (sub->written + need > sub->buf_len) {
        return AERON_ACTION_ABORT;
    }

    aeron_header_values_t values;
    if (aeron_header_values(header, &values) < 0) {
        return AERON_ACTION_ABORT;
    }

    memcpy(sub->buf + sub->written, &values, sizeof(values));
    sub->written += sizeof(values);
    memcpy(sub->buf + sub->written, buffer, length);
    sub->written += length;
    return AERON_ACTION_CONTINUE;
}

// What a poll answers instead of a fragment count. Codes rather than
// exceptions so that the polls below never enter the OCaml runtime: they
// back [@@noalloc] externals, which skip [caml_c_call]'s stack switch and
// the root registration, and an idle poll is almost nothing but that.
// Mirrored in aeron.ml.
#define POLL_ERROR (-1)    // Aeron failed; [aeron_errmsg] says why
#define POLL_OVERFLOW (-2) // one fragment does not fit even an empty buffer
#define POLL_CLOSED (-3)   // closing, or its client is gone: not polled

static intnat poll_one(struct ml_aeron_sub *sub) {
    if (sub->closed)
        return POLL_CLOSED;
    sub->written = 0;
    sub->overflow = 0;
    int nb_read = aeron_subscription_controlled_poll(sub->sub, poll_handler, sub, sub->limit);
    if (nb_read < 0)
        return POLL_ERROR;
    // Only fatal if the buffer was empty and the fragment still would not
    // fit; otherwise there is simply draining to do first.
    if (sub->overflow != 0 && sub->written == 0)
        return POLL_OVERFLOW;
    return nb_read;
}

intnat ml_aeron_subscription_poll_unboxed(value ba) {
    return poll_one(Caml_ba_data_val(ba));
}

CAMLprim value ml_aeron_subscription_poll(value ba) {
    return Val_long(ml_aeron_subscription_poll_unboxed(ba));
}

// Polls the first [n] subscriptions of [subs], an OCaml array, in one call:
// a process with a subscription per stream and few streams live pays one
// transition per pass instead of one per subscription. Only the ones with
// something to say are reported, as (index, result) pairs in [ready], which
// has room for [n] of them. Stops at the first failure, so that
// [aeron_errmsg] is still that subscription's when OCaml asks for it; the
// rest are polled next pass.
intnat ml_aeron_subscription_poll_many_unboxed(value subs, intnat n, value ready) {
    intnat *out = Caml_ba_data_val(ready);
    intnat k = 0;
    for (intnat i = 0; i < n; i++) {
        intnat res = poll_one(Caml_ba_data_val(Field(subs, i)));
        if (res == 0)
            continue;
        out[2 * k] = i;
        out[2 * k + 1] = res;
        k++;
        if (res == POLL_ERROR || res == POLL_OVERFLOW)
            break;
    }
    return k;
}

CAMLprim value ml_aeron_subscription_poll_many(value subs, value n, value ready) {
    return Val_long(ml_aeron_subscription_poll_many_unboxed(subs, Long_val(n), ready));
}

// Bytes [poll] just appended, i.e. how much of the buffer OCaml should
// now walk.
CAMLprim value ml_aeron_subscription_polled_bytes(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return Val_long(sub->written);
}

// For the POLL_OVERFLOW message, built in OCaml.
CAMLprim value ml_aeron_subscription_overflow(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return Val_long(sub->overflow);
}

CAMLprim value ml_aeron_subscription_buffer_length(value ba) {
    struct ml_aeron_sub *sub = Caml_ba_data_val(ba);
    return Val_long(sub->buf_len);
}

CAMLprim value alloc_claim(value unit) {
  CAMLparam1(unit);
  CAMLlocal1(claim);
  claim = caml_alloc(sizeof(aeron_buffer_claim_t), Abstract_tag);
  CAMLreturn(claim);
}

CAMLprim value bigstring_of_claim(value claim) {
  CAMLparam1(claim);
  CAMLlocal1(ba);
  aeron_buffer_claim_t *c = Data_abstract_val(claim);
  ba = caml_ba_alloc_dims(CAML_BA_UINT8 | CAML_BA_C_LAYOUT, 1, c->data, c->length);
  CAMLreturn(ba);
}

CAMLprim value ml_aeron_publication_try_claim(value pub, value len, value claim) {
  int64_t ret = aeron_publication_try_claim(Ptr_val(pub), Long_val(len), Data_abstract_val(claim));
  return Val_long(ret);
}

CAMLprim value ml_aeron_excl_publication_try_claim(value pub, value len, value claim) {
  int64_t ret = aeron_exclusive_publication_try_claim(Ptr_val(pub), Long_val(len), Data_abstract_val(claim));
  return Val_long(ret);
}

CAMLprim value ml_aeron_buffer_claim_commit(value claim) {
    return Val_int(aeron_buffer_claim_commit(Data_abstract_val(claim)));
}

