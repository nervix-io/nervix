/* Application-level cases of the shared C ABI, compiled independently as C11 and C++17.
 * The host program owns allocations and runs the named table; these cases own their assertions.
 * No probe or Rust fixture is included, and no test compiles or installs anything. */
#ifndef NERVIX_SUITE_CONTRACT_H
#define NERVIX_SUITE_CONTRACT_H

#include "nervix_client.h"
#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define REQUIRE(condition) suite_require((condition), #condition)

struct suite_test { const char *tier; const char *name; void (*run)(void); };

#define SUITE_RELEASE(type, operation) \
    static void suite_release_##type(void *pointer) { operation((type *)pointer); }
SUITE_RELEASE(nx_error, nx_error_free)
SUITE_RELEASE(nx_cancel, nx_cancel_free)
SUITE_RELEASE(nx_connect_options, nx_connect_options_free)
SUITE_RELEASE(nx_session, nx_session_free)
SUITE_RELEASE(nx_execution, nx_execution_free)
SUITE_RELEASE(nx_outcome, nx_outcome_free)
SUITE_RELEASE(nx_schema, nx_schema_free)
SUITE_RELEASE(nx_suggestions, nx_suggestions_free)
SUITE_RELEASE(nx_inspection, nx_inspection_free)
SUITE_RELEASE(nx_entity_labels, nx_entity_labels_free)
SUITE_RELEASE(nx_node_inspection, nx_node_inspection_free)
SUITE_RELEASE(nx_user_inspection, nx_user_inspection_free)
SUITE_RELEASE(nx_cluster_status, nx_cluster_status_free)
SUITE_RELEASE(nx_drop_report, nx_drop_report_free)
SUITE_RELEASE(nx_stop_report, nx_stop_report_free)
SUITE_RELEASE(nx_state_change_report, nx_state_change_report_free)
SUITE_RELEASE(nx_sync_report, nx_sync_report_free)
SUITE_RELEASE(nx_memory_warnings, nx_memory_warnings_free)
SUITE_RELEASE(nx_domain_memory, nx_domain_memory_free)
SUITE_RELEASE(nx_event, nx_event_release)
SUITE_RELEASE(nx_clock_event, nx_clock_event_release)
SUITE_RELEASE(nx_domain_clock, nx_domain_clock_release)
SUITE_RELEASE(nx_notice, nx_notice_release)
SUITE_RELEASE(nx_fields, nx_fields_free)
SUITE_RELEASE(nx_producer, nx_producer_free)
SUITE_RELEASE(nx_consumer, nx_consumer_free)
SUITE_RELEASE(nx_delivery, nx_delivery_release)
SUITE_RELEASE(nx_batch, nx_batch_release)
SUITE_RELEASE(nx_batch_builder, nx_batch_builder_free)
SUITE_RELEASE(nx_submission_outcome, nx_submission_outcome_free)
#undef SUITE_RELEASE

#define HOLD(type, pointer) suite_hold((pointer), suite_release_##type)

static const uint8_t *suite_bytes(const char *text) { return (const uint8_t *)text; }

static void *suite_allocate(size_t count) {
    void *pointer = calloc(count ? count : 1, 1);
    suite_hold(pointer, free);
    return pointer;
}

static bool suite_equal(const uint8_t *actual, size_t length, const char *expected) {
    return length == strlen(expected) && memcmp(actual, expected, length) == 0;
}

static void suite_check(nx_error *error) {
    if (error == NULL) return;
    HOLD(nx_error, error);
    const uint8_t *message = NULL;
    size_t length = 0;
    nx_error_message(error, &message, &length);
    fprintf(stderr, "binding error %d: %.*s\n", (int)nx_error_kind_of(error),
            (int)length, (const char *)message);
    REQUIRE(error == NULL);
}

static nx_error *suite_kind(nx_error *error, nx_error_kind kind) {
    REQUIRE(error != NULL);
    HOLD(nx_error, error);
    REQUIRE(nx_error_kind_of(error) == kind);
    const uint8_t *message = NULL;
    size_t length = 0;
    nx_error_message(error, &message, &length);
    REQUIRE(message != NULL && length > 0);
    return error;
}

static nx_cancel *suite_deadline(uint64_t millis) {
    nx_cancel *cancel = NULL;
    suite_check(nx_cancel_with_deadline(millis, &cancel));
    HOLD(nx_cancel, cancel);
    return cancel;
}

static const char *suite_env(const char *key) {
    const char *value = getenv(key);
    REQUIRE(value != NULL && value[0] != '\0');
    return value;
}

// ANCHOR: connect_options
static nx_connect_options *suite_options(void) {
    nx_connect_options *options = nx_connect_options_new();
    HOLD(nx_connect_options, options);
    const char *username = suite_env("NERVIX_PROBE_USERNAME");
    const char *password = suite_env("NERVIX_PROBE_PASSWORD");
    suite_check(nx_connect_options_basic_auth(options, suite_bytes(username), strlen(username),
                                              suite_bytes(password), strlen(password)));
    FILE *file = fopen(suite_env("NERVIX_SUITE_CA_CERTIFICATE"), "rb");
    REQUIRE(file != NULL);
    uint8_t certificate[16384];
    size_t length = fread(certificate, 1, sizeof certificate, file);
    int ended = feof(file);
    int closed = fclose(file);
    REQUIRE(length > 0 && ended && closed == 0);
    suite_check(nx_connect_options_ca_certificate(options, certificate, length));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_CONNECT, 30000));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_REQUEST, 120000));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_RETRY, 120000));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_BACKUP_WAIT, 300000));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_KEEPALIVE_INTERVAL, 30000));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_KEEPALIVE_TIMEOUT, 20000));
    suite_check(nx_connect_options_window(options, NX_WINDOW_STREAM, 2097152));
    suite_check(nx_connect_options_window(options, NX_WINDOW_CONNECTION, 5242880));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_RESET_STREAM_DURATION, 1000));
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_CONNECTION_ATTEMPT_DELAY, 300));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_CALL_QUEUE_CAPACITY, 1024));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_HEADER_LIST_BYTES, 16384));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_SEND_BUFFER_BYTES, 1048576));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_MAX_ERROR_RESET_STREAMS, 1024));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_REMEMBERED_RESET_STREAMS, 50));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_DATA_FRAME_BUDGET_PERMILLE, 500));
    suite_check(nx_connect_options_limit(options, NX_LIMIT_MAX_EMPTY_DATA_FRAMES, 100));
    memset(certificate, 0, length); /* B-4: the setter copied the caller's bytes. */
    return options;
}
// ANCHOR_END: connect_options

// ANCHOR: connect
static nx_session *suite_connect(const char *server, const char *domain) {
    if (server == NULL) server = suite_env("NERVIX_PROBE_GRPC_URI");
    if (domain == NULL) domain = suite_env("NERVIX_PROBE_DOMAIN");
    nx_connect_options *options = suite_options();
    nx_session *session = NULL;
    suite_check(nx_session_connect(suite_bytes(server), strlen(server), suite_bytes(domain),
                                    strlen(domain), options, suite_deadline(120000), &session));
    HOLD(nx_session, session);
    suite_drop(options);
    return session;
}
// ANCHOR_END: connect

static nx_execution *suite_prepare(nx_session *session, const char *query) {
    nx_execution *execution = NULL;
    suite_check(nx_session_prepare(session, suite_bytes(query), strlen(query),
                                    suite_deadline(120000), &execution));
    HOLD(nx_execution, execution);
    return execution;
}

static nx_outcome *suite_execute(nx_session *session, const char *query) {
    nx_execution *execution = suite_prepare(session, query);
    nx_outcome *outcome = NULL;
    suite_check(nx_session_execute(session, execution, suite_deadline(120000), &outcome));
    HOLD(nx_outcome, outcome);
    suite_drop(execution);
    return outcome;
}

static nx_outcome *suite_completed(nx_session *session, const char *query) {
    nx_outcome *outcome = suite_execute(session, query);
    if (nx_outcome_disposition(outcome) != NX_DISPOSITION_COMPLETED) {
        const uint8_t *message = NULL;
        size_t length = 0;
        nx_outcome_message(outcome, &message, &length);
        fprintf(stderr, "%s: %.*s\n", query, (int)length, (const char *)message);
    }
    REQUIRE(nx_outcome_disposition(outcome) == NX_DISPOSITION_COMPLETED);
    return outcome;
}

static nx_fields *suite_fields(bool output) {
    const char *names[] = {"id", "tenant", "amount", "ratio", "flag", "note", "raw", "at",
                           "tags", "grid", "secret", "echo"};
    nx_type types[] = {NX_TYPE_U32, NX_TYPE_STRING, NX_TYPE_I64, NX_TYPE_F64, NX_TYPE_BOOL,
                       NX_TYPE_STRING, NX_TYPE_BYTES, NX_TYPE_DATETIME, NX_TYPE_LIST,
                       NX_TYPE_FIXED_LIST, NX_TYPE_STRING, NX_TYPE_U32};
    nx_fields *fields = nx_fields_new();
    HOLD(nx_fields, fields);
    for (size_t i = 0; i < (output ? 12u : 11u); ++i) {
        suite_check(nx_fields_add(fields, suite_bytes(names[i]), strlen(names[i]), types[i],
                                   i == 9 ? 2 : 0, i == 5 || i == 6, i == 10));
        if (i == 8) suite_check(nx_fields_element(fields, NX_TYPE_STRING, 0));
        if (i == 9) suite_check(nx_fields_element(fields, NX_TYPE_I16, 0));
    }
    return fields;
}

static nx_producer *suite_producer(nx_session *session, const char *name) {
    const char *domain = suite_env("NERVIX_PROBE_DOMAIN");
    nx_fields *fields = suite_fields(false);
    nx_producer *producer = NULL;
    suite_check(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
                  suite_bytes(name), strlen(name), fields, 4, 1u << 20,
                  suite_deadline(120000), &producer));
    HOLD(nx_producer, producer);
    suite_drop(fields);
    return producer;
}

static nx_consumer *suite_consumer(nx_session *session) {
    const char *domain = suite_env("NERVIX_PROBE_DOMAIN");
    nx_fields *fields = suite_fields(true);
    nx_consumer *consumer = NULL;
    suite_check(nx_session_subscribe_emitter(session, suite_bytes(domain), strlen(domain),
                  suite_bytes("typed_out"), 9, fields, 4, 1u << 20,
                  suite_deadline(120000), &consumer));
    HOLD(nx_consumer, consumer);
    suite_drop(fields);
    return consumer;
}

static void suite_text_column(nx_batch_builder *builder, size_t column, size_t level,
                              const uint8_t *bytes, size_t length) {
    uint64_t offsets[] = {0, (uint64_t)length, (uint64_t)length};
    suite_check(nx_batch_builder_varlen(builder, column, level, offsets, 3, bytes, length));
}

static nx_batch *suite_build_schema(nx_schema *schema, uint32_t first, bool output) {
    nx_batch_builder *builder = NULL;
    suite_check(nx_batch_builder_new(schema, 2, &builder));
    HOLD(nx_batch_builder, builder);
    uint32_t ids[] = {first, first + 1};
    int64_t amounts[] = {INT64_MIN, INT64_MAX};
    uint64_t ratio_bits[] = {UINT64_C(0x8000000000000000), UINT64_C(1)};
    uint8_t flags[] = {1, 0};
    int64_t at[] = {INT64_MIN, INT64_MAX};
    int16_t grid[] = {INT16_MIN, INT16_MAX, -1, 0};
    uint8_t nulls[] = {NX_CELL_VALUE, NX_CELL_NULL};
    uint8_t note[] = {'A', 0, 'B', 0xe2, 0x98, 0x83};
    uint8_t raw[] = {0, 0xff};
    uint64_t tenant_offsets[] = {0, 4, 8};
    suite_check(nx_batch_builder_fixed(builder, 0, 0, ids, sizeof ids));
    suite_check(nx_batch_builder_varlen(builder, 1, 0, tenant_offsets, 3,
                                        suite_bytes("acmeacme"), 8));
    suite_check(nx_batch_builder_fixed(builder, 2, 0, amounts, sizeof amounts));
    suite_check(nx_batch_builder_fixed(builder, 3, 0, ratio_bits, sizeof ratio_bits));
    suite_check(nx_batch_builder_fixed(builder, 4, 0, flags, sizeof flags));
    suite_check(nx_batch_builder_states(builder, 5, nulls, 2));
    suite_text_column(builder, 5, 0, note, sizeof note);
    suite_check(nx_batch_builder_states(builder, 6, nulls, 2));
    suite_text_column(builder, 6, 0, raw, sizeof raw);
    suite_check(nx_batch_builder_fixed(builder, 7, 0, at, sizeof at));
    uint64_t lists[] = {0, 1, 2};
    uint64_t tag_offsets[] = {0, 3, 3};
    suite_check(nx_batch_builder_offsets(builder, 8, 0, lists, 3));
    suite_check(nx_batch_builder_varlen(builder, 8, 1, tag_offsets, 3,
                                        suite_bytes("tag"), 3));
    suite_check(nx_batch_builder_fixed(builder, 9, 1, grid, sizeof grid));
    suite_text_column(builder, 10, 0, suite_bytes("secret"), 6);
    if (output) suite_check(nx_batch_builder_fixed(builder, 11, 0, ids, sizeof ids));
    memset(ids, 0, sizeof ids); /* B-13: changing a caller buffer cannot change the builder. */
    nx_batch *batch = NULL;
    suite_check(nx_batch_builder_finish(builder, &batch));
    HOLD(nx_batch, batch);
    suite_drop(builder);
    return batch;
}

static nx_batch *suite_build(nx_producer *producer, uint32_t first) {
    nx_schema *schema = NULL;
    suite_check(nx_producer_schema(producer, &schema));
    HOLD(nx_schema, schema);
    nx_batch *batch = suite_build_schema(schema, first, false);
    suite_drop(schema);
    return batch;
}

static uint64_t suite_submit(nx_producer *producer, nx_batch *batch) {
    uint64_t submission = 0;
    suite_check(nx_producer_submit(producer, batch, suite_deadline(120000), &submission));
    return submission;
}

static nx_submission_outcome *suite_rejoin(nx_producer *producer, uint64_t submission) {
    nx_submission_outcome *outcome = NULL;
    suite_check(nx_producer_rejoin(producer, submission, suite_deadline(120000), &outcome));
    HOLD(nx_submission_outcome, outcome);
    return outcome;
}

static nx_delivery *suite_next(nx_consumer *consumer) {
    nx_delivery *delivery = NULL;
    suite_check(nx_consumer_next(consumer, suite_deadline(120000), &delivery));
    HOLD(nx_delivery, delivery);
    return delivery;
}

static void suite_ack(nx_delivery *delivery) {
    nx_settlement settlement = NX_SETTLEMENT_CONSUMER_ENDED;
    suite_check(nx_delivery_ack(delivery, suite_deadline(120000), &settlement));
    REQUIRE(settlement == NX_SETTLEMENT_CONFIRMED);
}

static nx_event *suite_rows(nx_session *session) {
    nx_event *event = NULL;
    suite_check(nx_session_next_event(session, suite_deadline(120000), &event));
    HOLD(nx_event, event);
    REQUIRE(nx_event_kind_of(event) == NX_EVENT_ROWS);
    return event;
}

static nx_outcome *suite_subscribe(nx_session *session, const char *name) {
    char query[256];
    int length = snprintf(query, sizeof query, "CREATE SUBSCRIPTION %s TO watched_rows;", name);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    return suite_completed(session, query);
}

static void suite_publish(nx_session *session, uint32_t first) {
    nx_producer *producer = suite_producer(session, "watched_in");
    uint64_t submission = suite_submit(producer, suite_build(producer, first));
    nx_submission_outcome *outcome = suite_rejoin(producer, submission);
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_drop(producer);
}

static void suite_assert_batch(nx_batch *batch, uint32_t first, bool output) {
    REQUIRE(nx_batch_row_count(batch) == 2);
    nx_schema *schema = NULL;
    suite_check(nx_batch_schema(batch, &schema));
    HOLD(nx_schema, schema);
    size_t field_count = 0;
    suite_check(nx_schema_field_count(schema, NX_PART_ROWS, &field_count));
    REQUIRE(field_count == (output ? 12u : 11u));
    suite_drop(schema);
    size_t cells = 0;
    suite_check(nx_batch_cells(batch, 9, 1, &cells));
    REQUIRE(cells == 4);
    uint32_t ids[2];
    suite_check(nx_batch_fixed(batch, 0, 0, ids, sizeof ids));
    REQUIRE(ids[0] == first && ids[1] == first + 1);
    int64_t amounts[2];
    suite_check(nx_batch_fixed(batch, 2, 0, amounts, sizeof amounts));
    REQUIRE(amounts[0] == INT64_MIN && amounts[1] == INT64_MAX);
    uint64_t bits[2];
    suite_check(nx_batch_fixed(batch, 3, 0, bits, sizeof bits));
    REQUIRE(bits[0] == UINT64_C(0x8000000000000000) && bits[1] == 1);
    int64_t at[2];
    suite_check(nx_batch_fixed(batch, 7, 0, at, sizeof at));
    REQUIRE(at[0] == INT64_MIN && at[1] == INT64_MAX);
    uint8_t states[2];
    suite_check(nx_batch_states(batch, 5, states, sizeof states));
    REQUIRE(states[0] == NX_CELL_VALUE && states[1] == NX_CELL_NULL);
    uint64_t offsets[3];
    suite_check(nx_batch_offsets(batch, 8, 0, offsets, 3));
    REQUIRE(offsets[0] == 0 && offsets[1] == 1 && offsets[2] == 2);
    int16_t grid[4];
    suite_check(nx_batch_fixed(batch, 9, 1, grid, sizeof grid));
    REQUIRE(grid[0] == INT16_MIN && grid[1] == INT16_MAX && grid[2] == -1 && grid[3] == 0);
    size_t bytes = 0;
    suite_check(nx_batch_varlen(batch, 5, 0, NULL, 0, NULL, 0, &bytes));
    REQUIRE(bytes == 6);
    uint8_t text[6];
    suite_check(nx_batch_varlen(batch, 5, 0, offsets, 3, text, sizeof text, &bytes));
    const uint8_t expected[] = {'A', 0, 'B', 0xe2, 0x98, 0x83};
    REQUIRE(memcmp(text, expected, sizeof expected) == 0);
    REQUIRE(offsets[0] == 0 && offsets[1] == 6 && offsets[2] == 6);
    suite_kind(nx_batch_fixed(batch, 5, 0, ids, sizeof ids), NX_ERROR_TYPE);
    suite_kind(nx_batch_fixed(batch, 0, 0, ids, 1), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_batch_cells(batch, 0, 1, &cells), NX_ERROR_INVALID_ARGUMENT);
    if (output) {
        uint32_t echoes[2];
        suite_check(nx_batch_fixed(batch, 11, 0, echoes, sizeof echoes));
        REQUIRE(memcmp(ids, echoes, sizeof ids) == 0);
    }
}

/* Opaque loopback TCP fixtures. They inspect no HTTP, TLS or session bytes. The worker owns
 * both connected descriptors, and the controller only shuts them down while holding its lock;
 * descriptors are closed before they can be reused. One 64 KiB buffer bounds each relay. */
struct suite_peer {
    int listener;
    int client;
    int upstream;
    unsigned short target;
    bool stop;
    bool cut;
    bool started;
    bool accepted;
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    pthread_t worker;
    unsigned short port;
};

static void *suite_peer_worker(void *argument) {
    struct suite_peer *peer = (struct suite_peer *)argument;
    for (;;) {
        pthread_mutex_lock(&peer->mutex);
        bool stop = peer->stop;
        pthread_mutex_unlock(&peer->mutex);
        if (stop) break;
        struct pollfd listening = {peer->listener, POLLIN, 0};
        if (poll(&listening, 1, 100) <= 0) continue;
        int client = accept(peer->listener, NULL, NULL);
        if (client < 0) continue;
#ifdef SO_NOSIGPIPE
        int no_sigpipe = 1;
        if (setsockopt(client, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof no_sigpipe) != 0) {
            close(client);
            continue;
        }
#endif
        pthread_mutex_lock(&peer->mutex);
        peer->client = client;
        peer->accepted = true;
        pthread_cond_broadcast(&peer->changed);
        if (peer->cut || peer->stop) {
            close(client);
            peer->client = -1;
            pthread_mutex_unlock(&peer->mutex);
            continue;
        }
        if (peer->target == 0) {
            while (!peer->stop && !peer->cut) pthread_cond_wait(&peer->changed, &peer->mutex);
            close(client);
            peer->client = -1;
            pthread_mutex_unlock(&peer->mutex);
            continue;
        }
        int upstream = socket(AF_INET, SOCK_STREAM, 0);
#ifdef SO_NOSIGPIPE
        if (upstream >= 0 &&
            setsockopt(upstream, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof no_sigpipe) != 0) {
            close(upstream);
            upstream = -1;
        }
#endif
        peer->upstream = upstream;
        pthread_mutex_unlock(&peer->mutex);
        struct sockaddr_in address;
        memset(&address, 0, sizeof address);
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(peer->target);
        if (upstream >= 0 && connect(upstream, (struct sockaddr *)&address, sizeof address) == 0) {
            uint8_t buffer[65536];
            bool ended = false;
            while (!ended) {
                struct pollfd pair[] = {{client, POLLIN, 0}, {upstream, POLLIN, 0}};
                if (poll(pair, 2, 100) < 0) break;
                pthread_mutex_lock(&peer->mutex);
                stop = peer->stop || peer->cut;
                pthread_mutex_unlock(&peer->mutex);
                if (stop) break;
                for (size_t i = 0; i < 2; ++i) {
                    if (!pair[i].revents) continue;
                    ssize_t length = recv(pair[i].fd, buffer, sizeof buffer, 0);
                    if (length <= 0) { ended = true; break; }
                    size_t sent = 0;
                    while (sent < (size_t)length) {
                        int flags = 0;
#ifdef MSG_NOSIGNAL
                        flags = MSG_NOSIGNAL;
#endif
                        ssize_t count = send(pair[1 - i].fd, buffer + sent,
                                             (size_t)length - sent, flags);
                        if (count <= 0) { ended = true; break; }
                        sent += (size_t)count;
                    }
                }
            }
        }
        pthread_mutex_lock(&peer->mutex);
        close(client);
        if (upstream >= 0) close(upstream);
        peer->client = -1;
        peer->upstream = -1;
        pthread_mutex_unlock(&peer->mutex);
    }
    return NULL;
}

static void suite_peer_free(void *argument) {
    struct suite_peer *peer = (struct suite_peer *)argument;
    pthread_mutex_lock(&peer->mutex);
    peer->stop = true;
    pthread_cond_broadcast(&peer->changed);
    if (peer->client >= 0) shutdown(peer->client, SHUT_RDWR);
    if (peer->upstream >= 0) shutdown(peer->upstream, SHUT_RDWR);
    pthread_mutex_unlock(&peer->mutex);
    if (peer->started) pthread_join(peer->worker, NULL);
    if (peer->listener >= 0) close(peer->listener);
    pthread_cond_destroy(&peer->changed);
    pthread_mutex_destroy(&peer->mutex);
    free(peer);
}

static struct suite_peer *suite_peer_new(unsigned short target) {
    struct suite_peer *peer = (struct suite_peer *)calloc(1, sizeof *peer);
    REQUIRE(peer != NULL);
    peer->listener = -1;
    peer->client = -1;
    peer->upstream = -1;
    peer->target = target;
    REQUIRE(pthread_mutex_init(&peer->mutex, NULL) == 0);
    REQUIRE(pthread_cond_init(&peer->changed, NULL) == 0);
    suite_hold(peer, suite_peer_free);
    peer->listener = socket(AF_INET, SOCK_STREAM, 0);
    REQUIRE(peer->listener >= 0);
    struct sockaddr_in address;
    memset(&address, 0, sizeof address);
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    REQUIRE(bind(peer->listener, (struct sockaddr *)&address, sizeof address) == 0);
    socklen_t length = sizeof address;
    REQUIRE(getsockname(peer->listener, (struct sockaddr *)&address, &length) == 0);
    peer->port = ntohs(address.sin_port);
    REQUIRE(listen(peer->listener, 16) == 0);
    REQUIRE(pthread_create(&peer->worker, NULL, suite_peer_worker, peer) == 0);
    peer->started = true;
    return peer;
}

static void suite_peer_cut(struct suite_peer *peer, bool cut) {
    pthread_mutex_lock(&peer->mutex);
    peer->cut = cut;
    if (cut && peer->client >= 0) shutdown(peer->client, SHUT_RDWR);
    if (cut && peer->upstream >= 0) shutdown(peer->upstream, SHUT_RDWR);
    pthread_cond_broadcast(&peer->changed);
    pthread_mutex_unlock(&peer->mutex);
}

static nx_session *suite_through(struct suite_peer **peer_out, const char *domain) {
    char *end = NULL;
    unsigned long port = strtoul(suite_env("NERVIX_SUITE_LEADER_PORT"), &end, 10);
    REQUIRE(end != NULL && *end == '\0' && port > 0 && port <= UINT16_MAX);
    struct suite_peer *peer = suite_peer_new((unsigned short)port);
    const char *scheme = suite_env("NERVIX_SUITE_SCHEME");
    char uri[80];
    int length = snprintf(uri, sizeof uri, "%s://127.0.0.1:%u", scheme, (unsigned)peer->port);
    REQUIRE(length > 0 && (size_t)length < sizeof uri);
    *peer_out = peer;
    return suite_connect(uri, domain);
}

/* One outstanding action on the scenario's ordered pipe, bounded independently of the suite.
 * Cleanup uses the boolean result instead of throwing from a C++ deleter. */
static uint64_t suite_action_sequence;
static bool suite_refusal_armed;
static bool suite_clock_refusal_armed;

static bool suite_action_confirmed(const char *action) {
    if (suite_action_sequence == UINT64_MAX) return false;
    ++suite_action_sequence;
    char expected[192], received[256];
    int length = snprintf(expected, sizeof expected, "NERVIX-SUITE-CONFIRMED %" PRIu64 " %s\n",
                          suite_action_sequence, action);
    if (length <= 0 || (size_t)length >= sizeof expected) return false;
    if (printf("NERVIX-SUITE-ACTION %" PRIu64 " %s\n", suite_action_sequence, action) < 0 ||
        fflush(stdout) != 0) return false;
    struct timespec began, now;
    if (clock_gettime(CLOCK_MONOTONIC, &began) != 0) return false;
    size_t count = 0;
    while (count < sizeof received) {
        if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) return false;
        int64_t remaining = 120000 - (int64_t)(now.tv_sec - began.tv_sec) * 1000 -
                            (now.tv_nsec - began.tv_nsec) / 1000000;
        if (remaining <= 0) return false;
        struct pollfd input = {STDIN_FILENO, POLLIN, 0};
        int ready = poll(&input, 1, (int)remaining);
        if (ready < 0 && errno == EINTR) continue;
        if (ready <= 0) return false;
        ssize_t taken = read(STDIN_FILENO, received + count, 1);
        if (taken < 0 && errno == EINTR) continue;
        if (taken != 1) return false;
        if (received[count++] == '\n') {
            return count == (size_t)length && memcmp(received, expected, count) == 0;
        }
    }
    return false;
}

static bool suite_clear_refusals(void) {
    bool cleared = true;
    if (suite_refusal_armed) {
        suite_refusal_armed = false;
        cleared = suite_action_confirmed("clear-subscription-opening-refusals");
    }
    if (suite_clock_refusal_armed) {
        suite_clock_refusal_armed = false;
        bool clock_cleared = suite_action_confirmed("clear-clock-attachment-refusals");
        cleared = cleared && clock_cleared;
    }
    return cleared;
}

struct suite_wait {
    nx_session *session;
    nx_session *connected;
    nx_connect_options *options;
    nx_cancel *cancel;
    nx_error *error;
    nx_event *event;
    char uri[80];
    pthread_t worker;
    bool started;
    bool joined;
};

static void *suite_connect_wait(void *argument) {
    struct suite_wait *wait = (struct suite_wait *)argument;
    wait->error = nx_session_connect(suite_bytes(wait->uri), strlen(wait->uri), NULL, 0,
                                      wait->options, wait->cancel, &wait->connected);
    return NULL;
}

static void *suite_event_wait(void *argument) {
    struct suite_wait *wait = (struct suite_wait *)argument;
    wait->error = nx_session_next_event(wait->session, wait->cancel, &wait->event);
    return NULL;
}

static void suite_wait_free(void *argument) {
    struct suite_wait *wait = (struct suite_wait *)argument;
    if (wait->started && !wait->joined) {
        nx_cancel_trigger(wait->cancel);
        pthread_join(wait->worker, NULL);
    }
    if (wait->error != NULL) nx_error_free(wait->error);
    if (wait->event != NULL) nx_event_release(wait->event);
    if (wait->connected != NULL) nx_session_free(wait->connected);
    free(wait);
}

static struct suite_wait *suite_wait_new(nx_cancel *cancel) {
    struct suite_wait *wait = (struct suite_wait *)calloc(1, sizeof *wait);
    REQUIRE(wait != NULL);
    wait->cancel = cancel;
    suite_hold(wait, suite_wait_free);
    return wait;
}

struct suite_release_job { void *pointer; void (*release)(void *); };

static void *suite_release_on_thread(void *argument) {
    struct suite_release_job *job = (struct suite_release_job *)argument;
    job->release(job->pointer);
    return NULL;
}

static void suite_cross_thread(void *pointer, void (*release)(void *)) {
    struct suite_release_job job = {suite_forget(pointer), release};
    pthread_t worker;
    int started = pthread_create(&worker, NULL, suite_release_on_thread, &job);
    if (started != 0) release(job.pointer);
    REQUIRE(started == 0);
    REQUIRE(pthread_join(worker, NULL) == 0);
}

static void test_boundary_fields_and_arguments(void) {
    nx_fields *fields = nx_fields_new();
    HOLD(nx_fields, fields);
    const nx_type scalars[] = {NX_TYPE_U8, NX_TYPE_I8, NX_TYPE_U16, NX_TYPE_I16,
        NX_TYPE_U32, NX_TYPE_I32, NX_TYPE_U64, NX_TYPE_I64, NX_TYPE_F32, NX_TYPE_F64,
        NX_TYPE_BOOL, NX_TYPE_STRING, NX_TYPE_BYTES, NX_TYPE_DATETIME, NX_TYPE_DURATION};
    for (size_t i = 0; i < sizeof scalars / sizeof scalars[0]; ++i) {
        char name[32];
        snprintf(name, sizeof name, "field_%zu", i);
        suite_check(nx_fields_add(fields, suite_bytes(name), strlen(name), scalars[i], 0,
                                    false, false));
    }
    suite_check(nx_fields_add(fields, suite_bytes("nested"), 6, NX_TYPE_LIST, 0, true, true));
    suite_kind(nx_fields_add(fields, suite_bytes("too_early"), 9, NX_TYPE_I8, 0, false, false),
                NX_ERROR_INVALID_ARGUMENT);
    suite_check(nx_fields_element(fields, NX_TYPE_FIXED_LIST, 2));
    suite_check(nx_fields_element(fields, NX_TYPE_U64, 0));
    suite_kind(nx_fields_element(fields, NX_TYPE_U8, 0), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_fields_add(fields, suite_bytes("bad"), 3, 999, 0, false, false),
                NX_ERROR_INVALID_ARGUMENT);
    const uint8_t invalid_utf8[] = {0xff};
    suite_kind(nx_fields_add(fields, invalid_utf8, 1, NX_TYPE_U8, 0, false, false),
                NX_ERROR_INVALID_ARGUMENT);
    nx_connect_options *options = nx_connect_options_new();
    HOLD(nx_connect_options, options);
    suite_kind(nx_connect_options_basic_auth(options, invalid_utf8, 1, NULL, 0),
                NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_tls_requirement(options, 999), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_window(options, 999, 70000), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_window(options, NX_WINDOW_STREAM, 0), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_limit(options, 999, 1), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_limit(options, NX_LIMIT_CALL_QUEUE_CAPACITY, 0),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_limit(options, NX_LIMIT_HEADER_LIST_BYTES, (uint64_t)UINT32_MAX + 1),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_limit(options, NX_LIMIT_REMEMBERED_RESET_STREAMS, 0),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_limit(options, NX_LIMIT_DATA_FRAME_BUDGET_PERMILLE, 0),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_connect_options_limit(options, NX_LIMIT_MAX_EMPTY_DATA_FRAMES,
                                        (uint64_t)UINT32_MAX + 1),
               NX_ERROR_INVALID_ARGUMENT);
    suite_check(nx_connect_options_timeout(options, NX_TIMEOUT_CONNECT, 0));
    nx_session *session = NULL;
    suite_kind(nx_session_connect(suite_bytes("http://127.0.0.1:1"), 18, NULL, 0, options,
                                  NULL, &session), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(session == NULL);
    /* A window HTTP/2 does not allow is kept by the setter and refused at connect. */
    nx_connect_options *narrow = nx_connect_options_new();
    HOLD(nx_connect_options, narrow);
    suite_check(nx_connect_options_window(narrow, NX_WINDOW_CONNECTION, 65534));
    suite_kind(nx_session_connect(suite_bytes("http://127.0.0.1:1"), 18, NULL, 0, narrow,
                                  NULL, &session), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(session == NULL);
    /* A connection attempt delay below RFC 8305's 10 ms is kept by the setter and refused at
       connect. */
    nx_connect_options *hasty = nx_connect_options_new();
    HOLD(nx_connect_options, hasty);
    suite_check(nx_connect_options_timeout(hasty, NX_TIMEOUT_CONNECTION_ATTEMPT_DELAY, 5));
    suite_kind(nx_session_connect(suite_bytes("http://127.0.0.1:1"), 18, NULL, 0, hasty,
                                  NULL, &session), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(session == NULL);
    suite_kind(nx_cancel_with_deadline(UINT64_MAX, NULL), NX_ERROR_INVALID_ARGUMENT);
    /* A token accepts the deadlines the Rust client accepts: one millisecond through one day. */
    nx_cancel *outside = NULL;
    suite_kind(nx_cancel_with_deadline(0, &outside), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_cancel_with_deadline(86400001, &outside), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(outside == NULL);
    suite_check(nx_cancel_with_deadline(1, &outside));
    HOLD(nx_cancel, outside);
    nx_cancel *longest = NULL;
    suite_check(nx_cancel_with_deadline(86400000, &longest));
    HOLD(nx_cancel, longest);
}

static void test_boundary_decimal_fields_text_and_words(void) {
    nx_fields *fields = nx_fields_new();
    HOLD(nx_fields, fields);
    // ANCHOR: decimal_fields
    /* DECIMAL<10, 2> holds ten digits, two of them after the point. */
    suite_check(nx_fields_add_decimal(fields, suite_bytes("price"), 5, 10, 2, false, false));
    /* VEC<DECIMAL<40, 4>> is a list, then its decimal element. */
    suite_check(nx_fields_add(fields, suite_bytes("fees"), 4, NX_TYPE_LIST, 0, false, false));
    suite_check(nx_fields_element_decimal(fields, 40, 4));
    // ANCHOR_END: decimal_fields
    /* A decimal names its digits, so a bare NX_TYPE_DECIMAL level names none and is refused. */
    suite_kind(nx_fields_add(fields, suite_bytes("bare"), 4, NX_TYPE_DECIMAL, 0, false, false),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_fields_add_decimal(fields, suite_bytes("wide"), 4, 77, 2, false, false),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_fields_add_decimal(fields, suite_bytes("odd"), 3, 10, 11, false, false),
               NX_ERROR_INVALID_ARGUMENT);
    suite_check(nx_fields_add(fields, suite_bytes("more"), 4, NX_TYPE_LIST, 0, false, false));
    suite_kind(nx_fields_element(fields, NX_TYPE_DECIMAL, 0), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_fields_element_decimal(fields, 0, 0), NX_ERROR_INVALID_ARGUMENT);

    // ANCHOR: decimal_text_and_words
    /* 19.90 under DECIMAL<10, 2> is the unscaled integer 1990 in 16 native-order bytes. */
    uint8_t words[16];
    suite_check(nx_decimal_words(suite_bytes("19.9"), 4, 10, 2, words, sizeof words));
    size_t text_len = 0;
    suite_check(nx_decimal_text(words, sizeof words, 10, 2, NULL, 0, &text_len));
    uint8_t text[16];
    REQUIRE(text_len <= sizeof text);
    suite_check(nx_decimal_text(words, sizeof words, 10, 2, text, sizeof text, &text_len));
    REQUIRE(suite_equal(text, text_len, "19.90"));
    // ANCHOR_END: decimal_text_and_words
    __int128 unscaled = 0;
    memcpy(&unscaled, words, sizeof unscaled);
    REQUIRE(unscaled == 1990);
    uint8_t wide[32];
    suite_check(nx_decimal_words(suite_bytes("-0.0001"), 7, 40, 4, wide, sizeof wide));
    for (size_t i = 0; i < sizeof wide; ++i) REQUIRE(wide[i] == 0xff);
    suite_check(nx_decimal_text(wide, sizeof wide, 40, 4, text, sizeof text, &text_len));
    REQUIRE(suite_equal(text, text_len, "-0.0001"));
    /* Text is read exactly: a digit the scale would lose, or one too many before the point, is
     * refused rather than rounded, and words of the other width or with too many digits too. */
    suite_kind(nx_decimal_words(suite_bytes("19.999"), 6, 10, 2, words, sizeof words),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_decimal_words(suite_bytes("100000000"), 9, 10, 2, words, sizeof words),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_decimal_words(suite_bytes("19.9"), 4, 10, 2, wide, sizeof wide),
               NX_ERROR_INVALID_ARGUMENT);
    unscaled = (__int128)10000000000;
    memcpy(words, &unscaled, sizeof unscaled);
    suite_kind(nx_decimal_text(words, sizeof words, 10, 2, text, sizeof text, &text_len),
               NX_ERROR_INVALID_ARGUMENT);
    /* A buffer below the text's length is refused after the length it needs is written. */
    suite_check(nx_decimal_words(suite_bytes("19.9"), 4, 10, 2, words, sizeof words));
    suite_kind(nx_decimal_text(words, sizeof words, 10, 2, text, 2, &text_len),
               NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(text_len == 5);
}

/* ABI enums are signed discriminants: every named state is positive and distinguishable from
 * the others in its domain. The live cases below hold returned states to their actual meaning;
 * this boundary case also holds the full header vocabulary to those representation guarantees. */
#define DOMAIN(type, ...) do { \
    const type states[] = {__VA_ARGS__}; \
    for (size_t i = 0; i < sizeof states / sizeof states[0]; ++i) { \
        REQUIRE((int32_t)states[i] > 0); \
        for (size_t j = 0; j < i; ++j) REQUIRE(states[i] != states[j]); \
    } \
} while (0)

static void test_boundary_public_enumeration_domains(void) {
    DOMAIN(nx_tls_requirement, NX_TLS_PREFERRED, NX_TLS_REQUIRED);
    DOMAIN(nx_timeout_kind, NX_TIMEOUT_CONNECT, NX_TIMEOUT_REQUEST, NX_TIMEOUT_RETRY, NX_TIMEOUT_BACKUP_WAIT,
        NX_TIMEOUT_KEEPALIVE_INTERVAL, NX_TIMEOUT_KEEPALIVE_TIMEOUT, NX_TIMEOUT_RESET_STREAM_DURATION,
        NX_TIMEOUT_CONNECTION_ATTEMPT_DELAY);
    DOMAIN(nx_window_kind, NX_WINDOW_STREAM, NX_WINDOW_CONNECTION);
    DOMAIN(nx_limit_kind, NX_LIMIT_CALL_QUEUE_CAPACITY, NX_LIMIT_HEADER_LIST_BYTES,
        NX_LIMIT_SEND_BUFFER_BYTES, NX_LIMIT_MAX_ERROR_RESET_STREAMS, NX_LIMIT_REMEMBERED_RESET_STREAMS,
        NX_LIMIT_DATA_FRAME_BUDGET_PERMILLE, NX_LIMIT_MAX_EMPTY_DATA_FRAMES);
    DOMAIN(nx_error_kind, NX_ERROR_INVALID_ARGUMENT, NX_ERROR_CONNECT, NX_ERROR_TRANSPORT,
        NX_ERROR_UNCERTAIN, NX_ERROR_REJECTED, NX_ERROR_DEADLINE, NX_ERROR_CANCELLED,
        NX_ERROR_OVERFLOW, NX_ERROR_PROTOCOL, NX_ERROR_TYPE, NX_ERROR_CLOSED,
        NX_ERROR_INTERRUPTED, NX_ERROR_REOPEN_REQUIRED, NX_ERROR_FATAL,
        NX_ERROR_AUTHENTICATION_REVOKED);
    DOMAIN(nx_disposition, NX_DISPOSITION_COMPLETED, NX_DISPOSITION_FAILED, NX_DISPOSITION_NOT_LEADER,
        NX_DISPOSITION_TRANSACTION_DETACHED, NX_DISPOSITION_TRANSACTION_TAKEN_OVER,
        NX_DISPOSITION_OUTCOME_UNKNOWN, NX_DISPOSITION_EXECUTION_REFERENCE_CONFLICT,
        NX_DISPOSITION_EXECUTION_REFERENCE_EXPIRED, NX_DISPOSITION_PREVIEW_STALE,
        NX_DISPOSITION_USER_NOT_FOUND, NX_DISPOSITION_PASSWORD_TOO_SHORT,
        NX_DISPOSITION_PASSWORD_TOO_LONG, NX_DISPOSITION_UNCHANGED,
        NX_DISPOSITION_USER_ACCESS_SELF_TARGET, NX_DISPOSITION_LAST_ENABLED_USER);
    DOMAIN(nx_user_access_status, NX_USER_ACCESS_ENABLED, NX_USER_ACCESS_DISABLED);
    DOMAIN(nx_upload_failure, NX_UPLOAD_INVALID_STREAM, NX_UPLOAD_RESOURCE_NOT_DECLARED,
        NX_UPLOAD_SIZE_MISMATCH, NX_UPLOAD_QUOTA_EXCEEDED, NX_UPLOAD_INSTALLATION_FAILED,
        NX_UPLOAD_IDENTITY_CONFLICT);
    DOMAIN(nx_completion_status, NX_COMPLETION_READY, NX_COMPLETION_MISSING_CONTEXT,
        NX_COMPLETION_STALE_CONTEXT, NX_COMPLETION_LOOKUP_FAILED);
    DOMAIN(nx_completion_kind, NX_COMPLETION_TEXT, NX_COMPLETION_LOCAL_DIRECTORY_LOOKUP);
    DOMAIN(nx_part, NX_PART_ROWS, NX_PART_BRANCH_KEY);
    DOMAIN(nx_cell_state, NX_CELL_VALUE, NX_CELL_NULL, NX_CELL_REDACTED);
    DOMAIN(nx_event_kind, NX_EVENT_ROWS, NX_EVENT_DELIVERY_LOST, NX_EVENT_ROWS_SKIPPED,
        NX_EVENT_ENDED, NX_EVENT_INTERRUPTED, NX_EVENT_CONSUMER_OVERFLOW, NX_EVENT_RESTORATION_FAILED);
    DOMAIN(nx_end_reason, NX_END_RELAY_REMOVED, NX_END_RELAY_CHANGED);
    DOMAIN(nx_restoration_cause, NX_RESTORATION_IN_TRANSACTION, NX_RESTORATION_INVALID_STATEMENT,
        NX_RESTORATION_NAME_IN_USE, NX_RESTORATION_INVALID_FILTER, NX_RESTORATION_UNAVAILABLE,
        NX_RESTORATION_REJECTED, NX_RESTORATION_FAILED);
    DOMAIN(nx_restoration_wait, NX_RESTORATION_WAIT_ANNOUNCEMENT, NX_RESTORATION_WAIT_TRANSACTION_END,
        NX_RESTORATION_WAIT_REQUEST_ANSWERED, NX_RESTORATION_WAIT_RETRY);
    DOMAIN(nx_clock_event_kind, NX_CLOCK_EVENT_STATE, NX_CLOCK_EVENT_TICK, NX_CLOCK_EVENT_ENDED,
        NX_CLOCK_EVENT_INTERRUPTED, NX_CLOCK_EVENT_RESTORATION_FAILED);
    DOMAIN(nx_clock_state, NX_CLOCK_STOPPED, NX_CLOCK_UNINSTALLED, NX_CLOCK_UNPACED, NX_CLOCK_PACED);
    DOMAIN(nx_clock_end_reason, NX_CLOCK_END_DOMAIN_REMOVED);
    DOMAIN(nx_notice_level, NX_NOTICE_LEVEL_INFO, NX_NOTICE_LEVEL_WARNING, NX_NOTICE_LEVEL_ERROR);
    DOMAIN(nx_notice_kind, NX_NOTICE_KIND_MEMBERSHIP, NX_NOTICE_KIND_LEADERSHIP,
        NX_NOTICE_KIND_CLUSTER_PARAMETERS, NX_NOTICE_KIND_RUNTIME, NX_NOTICE_KIND_CONTROL_PLANE,
        NX_NOTICE_KIND_LICENSING);
    DOMAIN(nx_open_refusal, NX_OPEN_DOMAIN_NOT_FOUND, NX_OPEN_DOMAIN_STOPPED, NX_OPEN_ENDPOINT_NOT_FOUND,
        NX_OPEN_NOT_CLIENT_ENDPOINT, NX_OPEN_ENDPOINT_UNAVAILABLE, NX_OPEN_SCHEMA_MISMATCH,
        NX_OPEN_TOO_MANY_ENDPOINTS, NX_OPEN_SESSION_CAPACITY_EXHAUSTED, NX_OPEN_INVALID_LIMITS,
        NX_OPEN_IN_TRANSACTION);
    DOMAIN(nx_endpoint_state, NX_ENDPOINT_ACTIVE, NX_ENDPOINT_INTERRUPTED, NX_ENDPOINT_RESTORING,
        NX_ENDPOINT_REOPEN_REQUIRED, NX_ENDPOINT_CLOSED);
    DOMAIN(nx_reopen_reason, NX_REOPEN_DOMAIN_STOPPED, NX_REOPEN_ENDPOINT_REMOVED,
        NX_REOPEN_SCHEMA_CHANGED, NX_REOPEN_CONTRACT_CHANGED, NX_REOPEN_GENERATION_CHANGED,
        NX_REOPEN_PROTOCOL_VIOLATED, NX_REOPEN_REFUSED);
    DOMAIN(nx_ack_window, NX_ACK_SEQUENTIAL, NX_ACK_PARALLEL);
    DOMAIN(nx_admission, NX_ADMISSION_OPEN, NX_ADMISSION_SUSPENDED);
    DOMAIN(nx_submission_result, NX_SUBMISSION_NOT_ADMITTED, NX_SUBMISSION_COMPLETED,
        NX_SUBMISSION_ROW_OUTCOMES, NX_SUBMISSION_OUTCOME_UNKNOWN);
    DOMAIN(nx_submission_refusal, NX_REFUSAL_INVALID_BATCH, NX_REFUSAL_SUSPENDED, NX_REFUSAL_BUSY,
        NX_REFUSAL_DRAINING, NX_REFUSAL_PRODUCER_ENDED, NX_REFUSAL_CREDIT_EXCEEDED);
    DOMAIN(nx_batch_defect, NX_DEFECT_MALFORMED, NX_DEFECT_UNEXPECTED_MESSAGE,
        NX_DEFECT_COMPRESSED, NX_DEFECT_SCHEMA_MISMATCH, NX_DEFECT_NOT_ONE_BATCH,
        NX_DEFECT_TOO_MANY_ROWS, NX_DEFECT_TOO_LARGE, NX_DEFECT_INVALID_DATA);
    DOMAIN(nx_submission_row_result, NX_SUBMISSION_ROW_ACK_TIMED_OUT, NX_SUBMISSION_ROW_REJECTED,
        NX_SUBMISSION_ROW_INTERRUPTED, NX_SUBMISSION_ROW_THROTTLED, NX_SUBMISSION_ROW_NOT_TAKEN);
    DOMAIN(nx_submission_uncertainty, NX_UNCERTAINTY_OWNER_LOST, NX_UNCERTAINTY_SESSION_LOST);
    DOMAIN(nx_inspection_column_scope, NX_INSPECTION_COLUMN_PARTITION, NX_INSPECTION_COLUMN_BRANCH,
        NX_INSPECTION_COLUMN_STATE, NX_INSPECTION_COLUMN_ORDERING_KEY,
        NX_INSPECTION_COLUMN_CORRELATION_KEY);
    DOMAIN(nx_inspection_branch_failure_reason,
        NX_INSPECTION_BRANCH_FAILURE_MODULE_COMPILATION,
        NX_INSPECTION_BRANCH_FAILURE_INSTANTIATION,
        NX_INSPECTION_BRANCH_FAILURE_INITIALIZATION,
        NX_INSPECTION_BRANCH_FAILURE_STATE_RESTORE,
        NX_INSPECTION_BRANCH_FAILURE_TRAP,
        NX_INSPECTION_BRANCH_FAILURE_LIMIT_EXCEEDED,
        NX_INSPECTION_BRANCH_FAILURE_INVALID_REPLY,
        NX_INSPECTION_BRANCH_FAILURE_GUEST_REFUSED,
        NX_INSPECTION_BRANCH_FAILURE_DEADLINE);
    DOMAIN(nx_settlement, NX_SETTLEMENT_CONFIRMED, NX_SETTLEMENT_STALE_REFERENCE,
        NX_SETTLEMENT_WRONG_CONSUMER, NX_SETTLEMENT_INVALID_REASON, NX_SETTLEMENT_CONSUMER_ENDED);
    DOMAIN(nx_discarded_work_kind, NX_DISCARDED_UNDELIVERED_RECORDS, NX_DISCARDED_HELD_ROWS,
        NX_DISCARDED_WAITING_RECORDS, NX_DISCARDED_WAITING_MESSAGES, NX_DISCARDED_RETAINED_PAYLOADS,
        NX_DISCARDED_RELAY_MESSAGES, NX_DISCARDED_UNPROCESSED_MESSAGES);
    DOMAIN(nx_stop_ending, NX_STOP_COMPLETED, NX_STOP_ENFORCED_BY_OPERATOR,
        NX_STOP_ENFORCED_BY_LICENSING);
    DOMAIN(nx_stop_cut_kind, NX_STOP_CUT_NODE_WORK_IN_MOTION, NX_STOP_CUT_RELAY_BATCHES_IN_MOTION,
        NX_STOP_CUT_RELAY_ADMITTING, NX_STOP_CUT_EMITTER_RECORDS_IN_MOTION,
        NX_STOP_CUT_PUBLISH_ON_THE_WIRE, NX_STOP_CUT_REORDERER_ROWS, NX_STOP_CUT_CORRELATOR_RECORDS,
        NX_STOP_CUT_REQUIRED_WAIT_MESSAGES, NX_STOP_CUT_EMITTER_UNDELIVERED,
        NX_STOP_CUT_BRANCH_LIMIT_ENTRY, NX_STOP_CUT_RELAY_BATCHES, NX_STOP_CUT_NODE_BATCHES,
        NX_STOP_CUT_INGESTOR_PAUSE_BUFFER);
    DOMAIN(nx_stop_cut_reason, NX_STOP_CUT_REASON_ENFORCEMENT, NX_STOP_CUT_REASON_NOT_SAVED_YET,
        NX_STOP_CUT_REASON_SESSION_ENDED);
    DOMAIN(nx_state_change_operation, NX_STATE_CHANGE_DELETE, NX_STATE_CHANGE_UPDATE);
    DOMAIN(nx_partition_change_outcome, NX_PARTITION_CHANGE_APPLIED, NX_PARTITION_CHANGE_CANCELLED,
        NX_PARTITION_CHANGE_FAILED);
    DOMAIN(nx_state_change_cancellation, NX_STATE_CHANGE_CANCELLATION_REQUESTED,
        NX_STATE_CHANGE_CANCELLATION_LIMIT_PASSED, NX_STATE_CHANGE_CANCELLATION_TARGET_CHANGED);
    DOMAIN(nx_state_change_failure, NX_STATE_CHANGE_FAILURE_CONDITION_FAILED,
        NX_STATE_CHANGE_FAILURE_ROWS_TOO_LARGE, NX_STATE_CHANGE_FAILURE_INTERRUPTED,
        NX_STATE_CHANGE_FAILURE_REFUSED, NX_STATE_CHANGE_FAILURE_ASSIGNMENT_FAILED,
        NX_STATE_CHANGE_FAILURE_GUEST_REFUSED, NX_STATE_CHANGE_FAILURE_GUEST_TRAPPED,
        NX_STATE_CHANGE_FAILURE_GUEST_LIMIT_EXCEEDED, NX_STATE_CHANGE_FAILURE_GUEST_INVALID_REPLY,
        NX_STATE_CHANGE_FAILURE_GUEST_FAILED);
    DOMAIN(nx_sync_level, NX_SYNC_LEVEL_DURABLE_TO_OWNER, NX_SYNC_LEVEL_DURABLE_TO_REPLICAS,
        NX_SYNC_LEVEL_DURABLE_TO_ALL_REPLICAS, NX_SYNC_LEVEL_IN_MEMORY_TO_REPLICAS,
        NX_SYNC_LEVEL_IN_MEMORY_TO_ALL_REPLICAS);
    DOMAIN(nx_sync_ending, NX_SYNC_REACHED, NX_SYNC_CANCELLED_BY_REQUEST,
        NX_SYNC_CANCELLED_BY_LIMIT, NX_SYNC_CANCELLED_BY_STOP, NX_SYNC_CANCELLED_BY_LEADERSHIP_LOSS,
        NX_SYNC_FAILED);
    DOMAIN(nx_partition_sync_outcome, NX_PARTITION_SYNC_REACHED, NX_PARTITION_SYNC_CANCELLED,
        NX_PARTITION_SYNC_FAILED);
    DOMAIN(nx_sync_wait_kind, NX_SYNC_WAIT_NO_OWNER, NX_SYNC_WAIT_OWNER, NX_SYNC_WAIT_SAVE,
        NX_SYNC_WAIT_CAPACITY, NX_SYNC_WAIT_SERVERS, NX_SYNC_WAIT_REPLICAS);
    DOMAIN(nx_sync_failure, NX_SYNC_FAILURE_OWNER_LOST, NX_SYNC_FAILURE_SAVE_FAILED);
    DOMAIN(nx_ownership_state_component, NX_OWNERSHIP_STATE_BRANCH_AGGREGATED,
        NX_OWNERSHIP_STATE_BRANCH_LIFECYCLE, NX_OWNERSHIP_STATE_DEDUPLICATOR,
        NX_OWNERSHIP_STATE_KAFKA_OFFSETS, NX_OWNERSHIP_STATE_MATERIALIZED_RELAY,
        NX_OWNERSHIP_STATE_WASM_PROCESSOR, NX_OWNERSHIP_STATE_WINDOW_PROCESSOR,
        NX_OWNERSHIP_STATE_INFERENCER, NX_OWNERSHIP_STATE_REORDERER_ROWS,
        NX_OWNERSHIP_STATE_CORRELATOR_RECORDS, NX_OWNERSHIP_STATE_REQUIRED_WAIT_MESSAGES,
        NX_OWNERSHIP_STATE_EMITTER_UNCOMMITTED_RECORDS, NX_OWNERSHIP_STATE_ICEBERG_STAGED_ROWS,
        NX_OWNERSHIP_STATE_RATE_LIMIT_ALLOWANCES);
    DOMAIN(nx_plan_basis, NX_PLAN_BASIS_REQUEST, NX_PLAN_BASIS_MAXIMUM);
    DOMAIN(nx_memory_room_bound, NX_MEMORY_ROOM_BOUND_DATA, NX_MEMORY_ROOM_BOUND_AVAILABLE_RAM,
        NX_MEMORY_ROOM_BOUND_CONTROL_GROUP);
    DOMAIN(nx_physical_memory_class, NX_PHYSICAL_MEMORY_CLASS_HOST, NX_PHYSICAL_MEMORY_CLASS_GPU);
    DOMAIN(nx_limited_resource, NX_LIMITED_RESOURCE_WINDOW_STATE,
        NX_LIMITED_RESOURCE_CARRIED_STATE, NX_LIMITED_RESOURCE_GUEST_MEMORY,
        NX_LIMITED_RESOURCE_GUEST_TABLES);
    DOMAIN(nx_uncounted_reason, NX_UNCOUNTED_REASON_WITHOUT_SERVER,
        NX_UNCOUNTED_REASON_UNANSWERED, NX_UNCOUNTED_REASON_NOT_INSTALLED);
    DOMAIN(nx_unit_kind, NX_UNIT_SINGLE, NX_UNIT_PARTITION, NX_UNIT_INSTANCE);
}
#undef DOMAIN

/* A notice read with no session, or with nowhere to write its notice, is refused before it waits
 * and hands out nothing; releasing NULL does nothing. */
static void test_boundary_notice_reads_refuse_a_missing_session_or_result(void) {
    nx_notice *notice = NULL;
    suite_kind(nx_session_next_notice(NULL, suite_deadline(120000), &notice),
               NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(notice == NULL);
    suite_kind(nx_session_next_notice(NULL, NULL, NULL), NX_ERROR_INVALID_ARGUMENT);
    nx_notice_release(NULL);
}

static void test_boundary_silent_peer_deadline(void) {
    struct suite_peer *peer = suite_peer_new(0);
    nx_connect_options *options = nx_connect_options_new();
    HOLD(nx_connect_options, options);
    char uri[80];
    snprintf(uri, sizeof uri, "http://127.0.0.1:%u", (unsigned)peer->port);
    nx_session *session = NULL;
    // ANCHOR: deadline
    nx_cancel *deadline = suite_deadline(200);
    suite_kind(nx_session_connect(suite_bytes(uri), strlen(uri), NULL, 0, options, deadline,
                                    &session), NX_ERROR_DEADLINE);
    // ANCHOR_END: deadline
    REQUIRE(session == NULL);
    pthread_mutex_lock(&peer->mutex);
    bool accepted = peer->accepted;
    pthread_mutex_unlock(&peer->mutex);
    REQUIRE(accepted);
}

static void test_boundary_connect_cancelled_from_another_thread(void) {
    struct suite_peer *peer = suite_peer_new(0);
    nx_connect_options *options = nx_connect_options_new();
    HOLD(nx_connect_options, options);
    struct suite_wait *wait = suite_wait_new(suite_deadline(120000));
    wait->options = options;
    snprintf(wait->uri, sizeof wait->uri, "http://127.0.0.1:%u", (unsigned)peer->port);
    REQUIRE(pthread_create(&wait->worker, NULL, suite_connect_wait, wait) == 0);
    wait->started = true;
    struct timespec until;
    REQUIRE(timespec_get(&until, TIME_UTC) == TIME_UTC);
    until.tv_sec += 120;
    pthread_mutex_lock(&peer->mutex);
    int observed = 0;
    while (!peer->accepted && observed == 0)
        observed = pthread_cond_timedwait(&peer->changed, &peer->mutex, &until);
    bool accepted = peer->accepted;
    pthread_mutex_unlock(&peer->mutex);
    // ANCHOR: cancel_connect
    nx_cancel_trigger(wait->cancel);
    REQUIRE(pthread_join(wait->worker, NULL) == 0);
    wait->joined = true;
    nx_error *error = wait->error;
    wait->error = NULL;
    suite_kind(error, NX_ERROR_CANCELLED);
    // ANCHOR_END: cancel_connect
    REQUIRE(accepted && wait->connected == NULL);
}

static void test_b1_prepare_once_and_recover_cancelled_execution(void) {
    nx_session *session = suite_connect(NULL, NULL);
    // ANCHOR: execute
    nx_execution *execution = suite_prepare(session, "CREATE SCHEMA c_recovered ( value I64 );");
    const uint8_t *reference = NULL;
    size_t reference_len = 0;
    nx_execution_reference(execution, &reference, &reference_len);
    REQUIRE(reference_len > 0);
    nx_cancel *cancel = nx_cancel_new();
    HOLD(nx_cancel, cancel);
    nx_cancel_trigger(cancel);
    nx_outcome *outcome = NULL;
    nx_error *ended = suite_kind(nx_session_execute(session, execution, cancel, &outcome),
                                  NX_ERROR_CANCELLED);
    const uint8_t *failed_reference = NULL;
    size_t failed_len = 0;
    REQUIRE(nx_error_execution_reference(ended, &failed_reference, &failed_len));
    REQUIRE(failed_len == reference_len && memcmp(reference, failed_reference, failed_len) == 0);
    suite_check(nx_session_execute(session, execution, suite_deadline(120000), &outcome));
    HOLD(nx_outcome, outcome);
    REQUIRE(nx_outcome_disposition(outcome) == NX_DISPOSITION_COMPLETED);
    // ANCHOR_END: execute
    const uint8_t *completed_reference = NULL;
    size_t completed_len = 0;
    REQUIRE(nx_outcome_execution_reference(outcome, &completed_reference, &completed_len));
    REQUIRE(completed_len == reference_len && memcmp(reference, completed_reference, completed_len) == 0);
    nx_outcome *again = NULL;
    suite_check(nx_session_execute(session, execution, suite_deadline(120000), &again));
    HOLD(nx_outcome, again);
    REQUIRE(nx_outcome_disposition(again) == NX_DISPOSITION_COMPLETED);
    nx_outcome *diagnostic = suite_execute(session, "CREATE RELAY;");
    REQUIRE(nx_outcome_disposition(diagnostic) == NX_DISPOSITION_FAILED);
    REQUIRE(nx_outcome_diagnostic_count(diagnostic) == 1);
    const uint8_t *message = NULL;
    size_t message_len = 0;
    bool has_span = false;
    uint32_t start = 0, end = 0;
    suite_check(nx_outcome_diagnostic(diagnostic, 0, &message, &message_len, &has_span, &start, &end));
    REQUIRE(message_len > 0 && has_span && start == 12 && end == 12);
    nx_upload_failure upload = NX_UPLOAD_INVALID_STREAM;
    REQUIRE(!nx_outcome_upload_failure(outcome, &upload));
}

static void test_b2_objects_outlive_their_session_and_release_once(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_outcome *opened = suite_subscribe(session, "c_owned");
    nx_schema *schema = NULL;
    suite_check(nx_outcome_schema(opened, &schema));
    HOLD(nx_schema, schema);
    suite_drop(session);
    // ANCHOR: lifetimes
    const uint8_t *name = NULL;
    size_t length = 0;
    uint64_t generation = 0;
    REQUIRE(nx_outcome_subscription(opened, &name, &length, &generation));
    REQUIRE(suite_equal(name, length, "c_owned") && generation > 0);
    suite_drop(opened);
    size_t fields = 0;
    suite_check(nx_schema_field_count(schema, NX_PART_ROWS, &fields));
    REQUIRE(fields == 11);
    suite_drop(schema);
    // ANCHOR_END: lifetimes
}

static void test_b3_event_references_keep_borrowed_frames_alive(void) {
    nx_session *session = suite_connect(NULL, NULL);
    suite_subscribe(session, "c_retained");
    suite_publish(session, 301);
    nx_event *event = suite_rows(session);
    // ANCHOR: retain_event
    nx_event *held = nx_event_retain(event);
    HOLD(nx_event, held);
    const uint8_t *frame = NULL;
    size_t length = 0;
    suite_check(nx_event_frame(held, &frame, &length));
    REQUIRE(length > 8 && memcmp(frame + 4, "NXEL", 4) == 0);
    suite_drop(event);
    REQUIRE(memcmp(frame + 4, "NXEL", 4) == 0);
    suite_cross_thread(held, suite_release_nx_event);
    // ANCHOR_END: retain_event
    suite_completed(session, "DELETE SUBSCRIPTION c_retained;");
}

static void test_b4_strings_options_tls_authentication_and_seeds(void) {
    const char *server = suite_env("NERVIX_PROBE_GRPC_URI");
    const char *domain = suite_env("NERVIX_PROBE_DOMAIN");
    const nx_tls_requirement requirements[] = {NX_TLS_PREFERRED, NX_TLS_REQUIRED};
    bool tls = strcmp(suite_env("NERVIX_SUITE_SCHEME"), "https") == 0;
    for (size_t i = 0; i < 2; ++i) {
        nx_connect_options *options = suite_options();
        suite_check(nx_connect_options_tls_requirement(options, requirements[i]));
        nx_session *session = NULL;
        nx_error *error = nx_session_connect(suite_bytes(server), strlen(server), suite_bytes(domain),
                            strlen(domain), options, suite_deadline(120000), &session);
        if (!tls && requirements[i] == NX_TLS_REQUIRED) {
            suite_kind(error, NX_ERROR_CONNECT);
            REQUIRE(session == NULL);
        } else {
            suite_check(error);
            HOLD(nx_session, session);
            suite_completed(session, "LIST DOMAINS;");
            suite_drop(session);
        }
        suite_drop(options);
    }
    nx_connect_options *options = suite_options();
    suite_check(nx_connect_options_basic_auth(options, suite_bytes("default"), 7,
                                              suite_bytes("wrong-password"), 14));
    nx_session *session = NULL;
    nx_error *refused = suite_kind(nx_session_connect(suite_bytes(server), strlen(server),
        suite_bytes(domain), strlen(domain), options, suite_deadline(120000), &session), NX_ERROR_CONNECT);
    nx_open_refusal reason = NX_OPEN_DOMAIN_NOT_FOUND;
    REQUIRE(!nx_error_open_refusal(refused, &reason));
    suite_drop(options);
    options = suite_options();
    suite_check(nx_connect_options_add_seed(options, suite_bytes(server), strlen(server)));
    const char *unreachable = tls ? "https://127.0.0.1:1" : "http://127.0.0.1:1";
    suite_check(nx_session_connect(suite_bytes(unreachable), strlen(unreachable), suite_bytes(domain),
                  strlen(domain), options, suite_deadline(120000), &session));
    HOLD(nx_session, session);
    suite_completed(session, "LIST DOMAINS;");
    if (tls) {
        nx_connect_options *untrusted = nx_connect_options_new();
        HOLD(nx_connect_options, untrusted);
        nx_session *none = NULL;
        suite_kind(nx_session_connect(suite_bytes(server), strlen(server), NULL, 0, untrusted,
                                      suite_deadline(120000), &none), NX_ERROR_CONNECT);
        REQUIRE(none == NULL);
    }
}

struct suite_command_job {
    nx_session *session;
    nx_cancel *cancel;
    nx_error *error;
    bool completed;
    bool started;
    bool joined;
    pthread_t worker;
};
static void *suite_command_thread(void *argument) {
    struct suite_command_job *job = (struct suite_command_job *)argument;
    nx_execution *execution = NULL;
    nx_outcome *outcome = NULL;
    const char *query = "LIST DOMAINS;";
    job->error = nx_session_prepare(job->session, suite_bytes(query), strlen(query), job->cancel,
                                    &execution);
    if (job->error == NULL) job->error = nx_session_execute(job->session, execution, job->cancel, &outcome);
    if (job->error == NULL) job->completed = nx_outcome_disposition(outcome) == NX_DISPOSITION_COMPLETED;
    if (outcome != NULL) nx_outcome_free(outcome);
    if (execution != NULL) nx_execution_free(execution);
    return NULL;
}

struct suite_command_group { struct suite_command_job jobs[4]; };
static void suite_commands_free(void *argument) {
    struct suite_command_group *group = (struct suite_command_group *)argument;
    for (size_t i = 0; i < 4; ++i) {
        struct suite_command_job *job = &group->jobs[i];
        if (job->cancel != NULL) nx_cancel_trigger(job->cancel);
    }
    for (size_t i = 0; i < 4; ++i) {
        struct suite_command_job *job = &group->jobs[i];
        if (job->started && !job->joined) pthread_join(job->worker, NULL);
        if (job->error != NULL) nx_error_free(job->error);
        if (job->cancel != NULL) nx_cancel_free(job->cancel);
    }
    free(group);
}

static void test_b5_calls_run_on_native_host_threads(void) {
    nx_session *session = suite_connect(NULL, NULL);
    struct suite_command_group *group = (struct suite_command_group *)calloc(1, sizeof *group);
    REQUIRE(group != NULL);
    suite_hold(group, suite_commands_free);
    for (size_t i = 0; i < 4; ++i) {
        struct suite_command_job *job = &group->jobs[i];
        job->session = session;
        suite_check(nx_cancel_with_deadline(120000, &job->cancel));
        REQUIRE(pthread_create(&job->worker, NULL, suite_command_thread, job) == 0);
        job->started = true;
    }
    for (size_t i = 0; i < 4; ++i) {
        struct suite_command_job *job = &group->jobs[i];
        REQUIRE(pthread_join(job->worker, NULL) == 0);
        job->joined = true;
        nx_error *error = job->error;
        job->error = NULL;
        suite_check(error);
        REQUIRE(job->completed);
    }
    struct suite_wait *wait = suite_wait_new(suite_deadline(120000));
    wait->session = session;
    // ANCHOR: threads
    REQUIRE(pthread_create(&wait->worker, NULL, suite_event_wait, wait) == 0);
    wait->started = true;
    suite_completed(session, "LIST DOMAINS;");
    nx_cancel_trigger(wait->cancel);
    REQUIRE(pthread_join(wait->worker, NULL) == 0);
    wait->joined = true;
    nx_error *error = wait->error;
    wait->error = NULL;
    suite_kind(error, NX_ERROR_CANCELLED);
    // ANCHOR_END: threads
    REQUIRE(wait->event == NULL);
}

static void test_b6_columns_use_size_queries_and_pointer_lengths(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_outcome *opened = suite_subscribe(session, "c_columns");
    nx_schema *schema = NULL;
    suite_check(nx_outcome_schema(opened, &schema));
    HOLD(nx_schema, schema);
    suite_publish(session, 601);
    nx_event *event = suite_rows(session);
    REQUIRE(nx_event_row_count(event) == 2);
    nx_schema *from_event = NULL;
    suite_check(nx_event_schema(event, &from_event));
    HOLD(nx_schema, from_event);
    size_t levels = 0;
    suite_check(nx_schema_field_levels(schema, NX_PART_ROWS, 8, &levels));
    REQUIRE(levels == 2);
    nx_type type = NX_TYPE_U8;
    uint32_t width = 1;
    suite_check(nx_schema_field_level(schema, NX_PART_ROWS, 8, 1, &type, &width));
    REQUIRE(type == NX_TYPE_STRING && width == 0);
    const uint8_t *parametrizer = NULL;
    size_t parametrizer_len = 0;
    REQUIRE(nx_schema_parametrizer(schema, &parametrizer, &parametrizer_len));
    REQUIRE(suite_equal(parametrizer, parametrizer_len, "by_tenant"));
    bool nullable = false, sensitive = false;
    const uint8_t *name = NULL;
    size_t name_len = 0;
    suite_check(nx_schema_field(schema, NX_PART_ROWS, 10, &name, &name_len, &type, &nullable, &sensitive));
    REQUIRE(type == NX_TYPE_STRING && !nullable && sensitive && suite_equal(name, name_len, "secret"));
    // ANCHOR: columns
    uint32_t ids[2];
    suite_check(nx_event_column_fixed(event, NX_PART_ROWS, 0, ids, sizeof ids));
    REQUIRE(ids[0] == 601 && ids[1] == 602);
    uint8_t states[2];
    suite_check(nx_event_column_states(event, NX_PART_ROWS, 5, states, 2));
    REQUIRE(states[0] == NX_CELL_VALUE && states[1] == NX_CELL_NULL);
    size_t bytes = 0;
    suite_check(nx_event_column_varlen(event, NX_PART_ROWS, 5, NULL, 0, NULL, 0, &bytes));
    uint8_t *text = (uint8_t *)suite_allocate(bytes);
    uint64_t offsets[3];
    suite_check(nx_event_column_varlen(event, NX_PART_ROWS, 5, offsets, 3, text, bytes, &bytes));
    REQUIRE(bytes == 6 && text[0] == 'A' && text[1] == 0 && text[2] == 'B');
    // ANCHOR_END: columns
    const uint8_t *cell = NULL;
    size_t cell_len = 0;
    suite_check(nx_event_cell_varlen(event, NX_PART_ROWS, 0, 5, &cell, &cell_len));
    REQUIRE(cell_len == bytes && memcmp(cell, text, bytes) == 0);
    suite_kind(nx_event_cell_varlen(event, NX_PART_ROWS, 1, 5, &cell, &cell_len), NX_ERROR_TYPE);
    suite_check(nx_event_column_states(event, NX_PART_ROWS, 10, states, 2));
    REQUIRE(states[0] == NX_CELL_REDACTED && states[1] == NX_CELL_REDACTED);
    suite_kind(nx_event_cell_varlen(event, NX_PART_ROWS, 0, 10, &cell, &cell_len), NX_ERROR_TYPE);
    suite_check(nx_event_cell_varlen(event, NX_PART_BRANCH_KEY, 0, 0, &cell, &cell_len));
    REQUIRE(suite_equal(cell, cell_len, "acme"));
    suite_completed(session, "DELETE SUBSCRIPTION c_columns;");
}

static void test_completion_pages_have_utf8_byte_ranges(void) {
    nx_session *session = suite_connect(NULL, NULL);
    // ANCHOR: completion
    nx_suggestions *suggestions = NULL;
    suite_check(nx_session_suggest(session, suite_bytes("CRE"), 3, 3, 1, NULL, 0,
                                    suite_deadline(120000), &suggestions));
    HOLD(nx_suggestions, suggestions);
    REQUIRE(nx_suggestions_status(suggestions) == NX_COMPLETION_READY);
    REQUIRE(nx_suggestions_count(suggestions) == 1);
    nx_completion_kind kind = NX_COMPLETION_LOCAL_DIRECTORY_LOOKUP;
    const uint8_t *value = NULL, *replacement = NULL;
    size_t length = 0, replacement_len = 0;
    uint32_t start = 0, end = 0;
    suite_check(nx_suggestions_at(suggestions, 0, &kind, &value, &length, &start, &end,
                                   &replacement, &replacement_len));
    REQUIRE(kind == NX_COMPLETION_TEXT && length > 0 && replacement_len > 0);
    REQUIRE(start <= 3 && end <= 3 && start <= end);
    // ANCHOR_END: completion
    suite_kind(nx_suggestions_at(suggestions, nx_suggestions_count(suggestions), &kind,
                  &value, &length, &start, &end, &replacement, &replacement_len), NX_ERROR_INVALID_ARGUMENT);
    // ANCHOR: completion_pages
    nx_suggestions *page = NULL;
    const uint8_t *continuation = NULL;
    size_t continuation_len = 0, candidates = 0;
    bool finished = false;
    for (size_t number = 0; number < 64; ++number) {
        nx_suggestions *next = NULL;
        suite_check(nx_session_suggest(session, suite_bytes("CREATE "), 7, 7, 2,
                        continuation, continuation_len, suite_deadline(120000), &next));
        HOLD(nx_suggestions, next);
        /* Keep the preceding page alive until the call has copied its continuation. */
        if (page != NULL) suite_drop(page);
        page = next;
        REQUIRE(nx_suggestions_status(page) == NX_COMPLETION_READY);
        size_t count = nx_suggestions_count(page);
        REQUIRE(count > 0 && count <= 2);
        candidates += count;
        if (!nx_suggestions_continuation(page, &continuation, &continuation_len)) {
            finished = true;
            break;
        }
        REQUIRE(continuation_len > 0);
    }
    REQUIRE(finished && candidates > 2);
    // ANCHOR_END: completion_pages
}

static bool suite_contains(const uint8_t *data, size_t length, const char *text) {
    size_t wanted = strlen(text);
    for (size_t at = 0; wanted <= length && at <= length - wanted; ++at) {
        if (memcmp(data + at, text, wanted) == 0) return true;
    }
    return false;
}

/* How many rows a SHOW ... STATE returned, all of them on its first page. */
static uint64_t suite_state_rows(nx_session *session, const char *show) {
    size_t mark = suite_mark();
    nx_outcome *outcome = suite_completed(session, show);
    nx_inspection *inspection = NULL;
    suite_check(nx_outcome_inspection(outcome, &inspection));
    HOLD(nx_inspection, inspection);
    const uint8_t *name = NULL;
    size_t name_len = 0, columns = 0, frames = 0;
    uint64_t rows = 0;
    bool table = nx_inspection_table(inspection, &name, &name_len, &rows, &columns, &frames);
    suite_cleanup_to(mark);
    REQUIRE(table);
    return rows;
}

/* Rows reach a materialized relay's owner after their submission completes, so a read polls,
 * bounded at 30 seconds, until the owner reports the expected count. */
static void suite_await_state_rows(nx_session *session, const char *show, uint64_t expected) {
    for (int attempt = 0; attempt < 120; ++attempt) {
        if (suite_state_rows(session, show) == expected) return;
        struct timespec pause = {0, 250000000};
        nanosleep(&pause, NULL);
    }
    suite_require(false, "the materialized state reached its owner within 30 seconds");
}

static void test_entity_labels_retain_exact_values_and_revision_views(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_outcome *created = suite_completed(session,
        "CREATE SCHEMA c_labels ( value U32 ) LABELS { 'empty' = '', 'owner' = ' Δ ' };");
    // ANCHOR: entity_labels
    nx_outcome *outcome = suite_completed(session, "SHOW LABELS ON SCHEMA c_labels FORMAT TEXT;");
    nx_entity_labels *labels = NULL;
    suite_check(nx_outcome_entity_labels(outcome, &labels));
    HOLD(nx_entity_labels, labels);
    suite_drop(outcome); /* Retained metadata is independent of its outcome. */
    const uint8_t *text = NULL;
    size_t length = 0;
    REQUIRE(nx_entity_labels_domain(labels, &text, &length));
    REQUIRE(suite_equal(text, length, suite_env("NERVIX_PROBE_DOMAIN")));
    nx_entity_labels_entity_kind(labels, &text, &length);
    REQUIRE(suite_equal(text, length, "SCHEMA"));
    nx_entity_labels_entity_name(labels, &text, &length);
    REQUIRE(suite_equal(text, length, "c_labels"));
    nx_entity_label_view_kind committed_view = nx_entity_labels_view(labels);
    REQUIRE(committed_view == NX_ENTITY_LABEL_VIEW_COMMITTED);
    uint64_t revision = 0, value = 0;
    REQUIRE(nx_entity_labels_revision(labels, &revision));
    REQUIRE(!nx_entity_labels_position(labels, &value));
    REQUIRE(!nx_entity_labels_transaction_id(labels, &text, &length));
    REQUIRE(!nx_entity_labels_planning_basis(labels, &text, &length));
    REQUIRE(nx_entity_labels_policy_revision(labels) > 0);
    uint64_t count = 0, key_bytes = 0, value_bytes = 0, bytes = 0;
    nx_entity_labels_limits(labels, &count, &key_bytes, &value_bytes, &bytes);
    REQUIRE(count == 64 && key_bytes == 128 && value_bytes == 1024 && bytes == 16384);
    REQUIRE(nx_entity_labels_count(labels) == 2);
    const uint8_t *key = NULL, *label_value = NULL;
    size_t key_length = 0, value_length = 0;
    suite_check(nx_entity_labels_entry(labels, 0, &key, &key_length, &label_value, &value_length));
    REQUIRE(suite_equal(key, key_length, "empty") && value_length == 0);
    suite_check(nx_entity_labels_entry(labels, 1, &key, &key_length, &label_value, &value_length));
    REQUIRE(suite_equal(key, key_length, "owner") && suite_equal(label_value, value_length, " Δ "));
    suite_completed(session, "BEGIN;");
    suite_completed(session, "SET LABELS ON SCHEMA c_labels { 'owner' = 'Platform' };");
    nx_outcome *staged_outcome = suite_completed(session, "SHOW LABELS ON SCHEMA c_labels;");
    nx_entity_labels *staged = NULL;
    suite_check(nx_outcome_entity_labels(staged_outcome, &staged));
    HOLD(nx_entity_labels, staged);
    suite_drop(staged_outcome);
    REQUIRE(nx_entity_labels_view(staged) == NX_ENTITY_LABEL_VIEW_STAGED);
    REQUIRE(!nx_entity_labels_revision(staged, &value));
    REQUIRE(nx_entity_labels_transaction_id(staged, &text, &length) && length > 0);
    REQUIRE(nx_entity_labels_position(staged, &value) && value == 1);
    REQUIRE(nx_entity_labels_planning_basis(staged, &text, &length) && length == 32);
    suite_completed(session, "REVERT;");
    suite_check(nx_entity_labels_entry(staged, 1, &key, &key_length, &label_value, &value_length));
    REQUIRE(suite_equal(label_value, value_length, "Platform"));
    suite_check(nx_entity_labels_entry(labels, 1, &key, &key_length, &label_value, &value_length));
    REQUIRE(suite_equal(label_value, value_length, " Δ "));
    // ANCHOR_END: entity_labels
    suite_kind(nx_entity_labels_entry(labels, 2, &key, &key_length, &label_value, &value_length), NX_ERROR_INVALID_ARGUMENT);
    nx_entity_labels *absent = NULL;
    suite_kind(nx_outcome_entity_labels(created, &absent), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(absent == NULL);

    suite_completed(session, "CREATE USER c_label_user WITH PASSWORD 'probe-sign-in-password' LABELS { 'owner' = ' Δ ' };");
    nx_outcome *account_outcome = suite_completed(session, "SHOW LABELS ON USER c_label_user FORMAT JSON;");
    nx_entity_labels *account = NULL;
    suite_check(nx_outcome_entity_labels(account_outcome, &account));
    HOLD(nx_entity_labels, account);
    suite_drop(account_outcome);
    REQUIRE(!nx_entity_labels_domain(account, &text, &length));
    nx_entity_labels_entity_kind(account, &text, &length);
    REQUIRE(suite_equal(text, length, "USER"));
    nx_entity_labels_entity_name(account, &text, &length);
    REQUIRE(suite_equal(text, length, "c_label_user"));
    suite_check(nx_entity_labels_entry(account, 0, &key, &key_length, &label_value, &value_length));
    REQUIRE(suite_equal(key, key_length, "owner") && suite_equal(label_value, value_length, " Δ "));

    suite_completed(session, "CREATE RESOURCE c_label_resource LABELS { 'empty' = '' };");
    nx_outcome *resource_outcome = suite_completed(session, "DESCRIBE RESOURCE c_label_resource;");
    nx_entity_labels *resource = NULL;
    suite_check(nx_outcome_entity_labels(resource_outcome, &resource));
    HOLD(nx_entity_labels, resource);
    suite_drop(resource_outcome);
    REQUIRE(nx_entity_labels_domain(resource, &text, &length));
    REQUIRE(suite_equal(text, length, suite_env("NERVIX_PROBE_DOMAIN")));
    nx_entity_labels_entity_kind(resource, &text, &length);
    REQUIRE(suite_equal(text, length, "RESOURCE"));
    nx_entity_labels_entity_name(resource, &text, &length);
    REQUIRE(suite_equal(text, length, "c_label_resource"));
    suite_check(nx_entity_labels_entry(resource, 0, &key, &key_length, &label_value, &value_length));
    REQUIRE(suite_equal(key, key_length, "empty") && value_length == 0);
}

static void test_node_preview_retains_committed_facts(void) {
    nx_session *session = suite_connect(NULL, NULL);
    // ANCHOR: node_inspection
    nx_outcome *outcome = suite_completed(session, "SHOW NODES WHERE node.name = 'node-1';");
    nx_node_inspection *nodes = NULL;
    suite_check(nx_outcome_node_inspection(outcome, &nodes));
    HOLD(nx_node_inspection, nodes);
    suite_drop(outcome);
    REQUIRE(nx_node_inspection_count(nodes) == 1);
    const uint8_t *name = NULL, *json = NULL;
    size_t name_len = 0, json_len = 0;
    REQUIRE(nx_node_inspection_name(nodes, 0, &name, &name_len));
    REQUIRE(name_len == sizeof "node-1" - 1 && memcmp(name, "node-1", name_len) == 0);
    REQUIRE(!nx_node_inspection_name(nodes, 1, &name, &name_len));
    nx_node_inspection_json(nodes, &json, &json_len);
    REQUIRE(json_len > 0 && suite_contains(json, json_len, "\"architecture\":"));
    REQUIRE(suite_contains(json, json_len, "\"lost\":null"));
    REQUIRE(suite_contains(json, json_len, "\"physical_memory\":[{\"id\":\"host\","));
    REQUIRE(suite_contains(json, json_len, "\"memory\":{\"Reported\":{\"incarnation\":"));
    REQUIRE(suite_contains(json, json_len, "\"room\":{\"bytes\":"));
    suite_drop(nodes);
    // ANCHOR_END: node_inspection
    nodes = NULL;
    nx_outcome *other = suite_completed(session, "DESCRIBE LICENSE;");
    suite_kind(nx_outcome_node_inspection(other, &nodes), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(nodes == NULL);
}

static void test_user_inspection_lists_and_describes_accounts_without_password(void) {
    nx_session *session = suite_connect(NULL, NULL);
    const char *user = "c_inspected_user";
    char sql[256];
    snprintf(sql, sizeof sql,
             "CREATE IF NOT EXISTS USER %s WITH PASSWORD 'host-secret-password' LABELS { 'team' = 'Operations', 'empty' = '' };",
             user);
    suite_completed(session, sql);
    // ANCHOR: user_inspection
    nx_outcome *paged_outcome = suite_completed(session, "SHOW USERS LIMIT 1;");
    nx_user_inspection *paged = NULL;
    suite_check(nx_outcome_user_inspection(paged_outcome, &paged));
    HOLD(nx_user_inspection, paged);
    suite_drop(paged_outcome);
    nx_user_inspection_kind kind = nx_user_inspection_kind_of(paged);
    REQUIRE(kind == NX_USER_INSPECTION_DIRECTORY);
    const uint8_t *next_after = NULL;
    size_t next_after_len = 0;
    REQUIRE(nx_user_inspection_next_after(paged, &next_after, &next_after_len));
    REQUIRE(next_after_len > 0);
    suite_drop(paged);

    nx_outcome *dir_outcome = suite_completed(session, "SHOW USERS;");
    nx_user_inspection *directory = NULL;
    suite_check(nx_outcome_user_inspection(dir_outcome, &directory));
    HOLD(nx_user_inspection, directory);
    suite_drop(dir_outcome);
    REQUIRE(nx_user_inspection_kind_of(directory) == NX_USER_INSPECTION_DIRECTORY);
    uint64_t revision = 0;
    REQUIRE(nx_user_inspection_revision(directory, &revision));
    bool found = false;
    size_t count = nx_user_inspection_user_count(directory);
    for (size_t i = 0; i < count; i++) {
        const uint8_t *entry_name = NULL;
        size_t entry_len = 0;
        nx_user_access_status entry_status = NX_USER_ACCESS_ENABLED;
        suite_check(nx_user_inspection_user_at(directory, i, &entry_name, &entry_len, &entry_status));
        if (suite_equal(entry_name, entry_len, user)) {
            REQUIRE(entry_status == NX_USER_ACCESS_ENABLED);
            found = true;
        }
    }
    REQUIRE(found);
    const uint8_t *json = NULL;
    size_t json_len = 0;
    nx_user_inspection_json(directory, &json, &json_len);
    REQUIRE(!suite_contains(json, json_len, "host-secret-password"));
    suite_drop(directory);

    nx_outcome *cur_outcome = suite_completed(session, "SHOW CURRENT USER;");
    nx_user_inspection *current = NULL;
    suite_check(nx_outcome_user_inspection(cur_outcome, &current));
    HOLD(nx_user_inspection, current);
    suite_drop(cur_outcome);
    REQUIRE(nx_user_inspection_kind_of(current) == NX_USER_INSPECTION_CURRENT_USER);
    const uint8_t *login = NULL, *target = NULL;
    size_t login_len = 0, target_len = 0;
    REQUIRE(nx_user_inspection_current_user(current, &login, &login_len));
    REQUIRE(suite_equal(login, login_len, "default"));
    REQUIRE(!nx_user_inspection_name(current, &target, &target_len));
    suite_drop(current);

    snprintf(sql, sizeof sql, "DESCRIBE USER %s;", user);
    nx_outcome *desc_outcome = suite_completed(session, sql);
    nx_user_inspection *described = NULL;
    suite_check(nx_outcome_user_inspection(desc_outcome, &described));
    HOLD(nx_user_inspection, described);
    suite_drop(desc_outcome);
    REQUIRE(nx_user_inspection_kind_of(described) == NX_USER_INSPECTION_DESCRIPTION);
    REQUIRE(nx_user_inspection_name(described, &target, &target_len));
    REQUIRE(suite_equal(target, target_len, user));
    REQUIRE(!nx_user_inspection_current_user(described, &login, &login_len));
    nx_user_access_status desc_status = NX_USER_ACCESS_ENABLED;
    REQUIRE(nx_user_inspection_status(described, &desc_status));
    REQUIRE(desc_status == NX_USER_ACCESS_ENABLED);
    uint64_t p_rev = 0, p_cnt = 0, p_key = 0, p_val = 0, p_bytes = 0;
    REQUIRE(nx_user_inspection_policy(described, &p_rev, &p_cnt, &p_key, &p_val, &p_bytes));
    REQUIRE(p_rev > 0 && p_cnt == 64);
    REQUIRE(nx_user_inspection_label_count(described) == 2);
    const uint8_t *lkey = NULL, *lval = NULL;
    size_t lkey_len = 0, lval_len = 0;
    suite_check(nx_user_inspection_label_at(described, 0, &lkey, &lkey_len, &lval, &lval_len));
    REQUIRE(suite_equal(lkey, lkey_len, "empty") && lval_len == 0);
    suite_drop(described);

    snprintf(sql, sizeof sql, "SHOW CREATE USER %s;", user);
    nx_outcome *create_outcome = suite_completed(session, sql);
    nx_user_inspection *created = NULL;
    suite_check(nx_outcome_user_inspection(create_outcome, &created));
    HOLD(nx_user_inspection, created);
    suite_drop(create_outcome);
    REQUIRE(nx_user_inspection_kind_of(created) == NX_USER_INSPECTION_CREATE_DECLARATION);
    const uint8_t *decl = NULL;
    size_t decl_len = 0;
    REQUIRE(nx_user_inspection_declaration(created, &decl, &decl_len));
    REQUIRE(suite_contains(decl, decl_len, "WITH PASSWORD <redacted>"));
    REQUIRE(!suite_contains(decl, decl_len, "host-secret-password"));
    suite_drop(created);

    snprintf(sql, sizeof sql, "DESCRIBE USER missing_%s;", user);
    nx_outcome *miss_outcome = suite_execute(session, sql);
    REQUIRE(nx_outcome_disposition(miss_outcome) == NX_DISPOSITION_FAILED);
    nx_user_inspection *missing = NULL;
    suite_check(nx_outcome_user_inspection(miss_outcome, &missing));
    HOLD(nx_user_inspection, missing);
    suite_drop(miss_outcome);
    REQUIRE(nx_user_inspection_kind_of(missing) == NX_USER_INSPECTION_REFUSED);
    nx_user_inspection_refusal refusal = NX_USER_INSPECTION_REFUSAL_INVALID_LIMIT;
    REQUIRE(nx_user_inspection_refusal_of(missing, &refusal));
    REQUIRE(refusal == NX_USER_INSPECTION_REFUSAL_USER_NOT_FOUND);
    REQUIRE(refusal != NX_USER_INSPECTION_REFUSAL_REPLY_TOO_LARGE);
    const uint8_t *detail = NULL;
    size_t detail_len = 0;
    REQUIRE(nx_user_inspection_refusal_detail(missing, &detail, &detail_len));
    REQUIRE(detail_len > 0);
    suite_drop(missing);
    // ANCHOR_END: user_inspection

    nx_user_inspection *absent = NULL;
    nx_outcome *license = suite_completed(session, "DESCRIBE LICENSE;");
    suite_kind(nx_outcome_user_inspection(license, &absent), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(absent == NULL);
}

static void test_cluster_status_names_the_node_and_the_graphs_it_loaded(void) {
    nx_session *session = suite_connect(NULL, NULL);
    // ANCHOR: cluster_status
    nx_outcome *outcome = suite_completed(session, "SHOW CLUSTER STATUS;");
    nx_cluster_status *status = NULL;
    suite_check(nx_outcome_cluster_status(outcome, &status));
    HOLD(nx_cluster_status, status);
    const uint8_t *node = NULL, *json = NULL;
    size_t node_len = 0, json_len = 0;
    uint64_t loaded = 0;
    nx_cluster_status_node(status, &node, &node_len);
    REQUIRE(nx_cluster_status_loaded_revision(status, &loaded));
    REQUIRE(!nx_cluster_status_refused_graphs(status, NULL, NULL, NULL, NULL, NULL));
    REQUIRE(nx_cluster_status_under_replicated_unit_count(status) == 0);
    REQUIRE(!nx_cluster_status_under_replicated_unit(status, 0, NULL, NULL, NULL, NULL, NULL, NULL,
                                                     NULL, NULL, NULL, NULL, NULL));
    nx_cluster_status_json(status, &json, &json_len);
    REQUIRE(suite_contains(json, json_len, "\"refused\":null"));
    REQUIRE(suite_contains(json, json_len, "\"under_replicated_units\":[]"));
    // ANCHOR_END: cluster_status
    const uint8_t *message = NULL;
    size_t message_len = 0;
    char shown[256];
    snprintf(shown, sizeof shown, "- node=%.*s loaded_revision=%llu", (int)node_len,
             (const char *)node, (unsigned long long)loaded);
    nx_outcome_message(outcome, &message, &message_len);
    REQUIRE(suite_contains(message, message_len, shown));
    suite_drop(outcome);
    suite_drop(status);
    status = NULL;
    nx_outcome *other = suite_completed(session, "DESCRIBE LICENSE;");
    suite_kind(nx_outcome_cluster_status(other, &status), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(status == NULL);
}

/* Reads the decimal number after the next `marker` at or after `*at`, and moves `*at` past it. */
static bool suite_next_number(const uint8_t *data, size_t length, const char *marker, size_t *at,
                              uint64_t *number) {
    size_t wanted = strlen(marker);
    for (; *at + wanted < length; ++*at) {
        if (memcmp(data + *at, marker, wanted) != 0) continue;
        *at += wanted;
        size_t digits = *at;
        for (*number = 0; *at < length && data[*at] >= '0' && data[*at] <= '9'; ++*at) {
            *number = *number * 10 + (uint64_t)(data[*at] - '0');
        }
        return *at > digits;
    }
    return false;
}

/* A materialized relay keeps its last row as state, on whichever node owns it, so that node reports
 * a nonzero `State` line. A reply also shows every node's figure in the server's own text, and both
 * must agree. */
static void test_state_memory_is_the_state_line_of_the_node_that_holds_it(void) {
    nx_session *session = suite_connect(NULL, NULL);
    suite_completed(session, "CREATE RELAY c_remembered SCHEMA suite_row UNPARAMETRIZED "
        "WITH MATERIALIZED STATE LAST BY TIMESTAMP;");
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_remember_in FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO c_remembered INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
    nx_producer *producer = suite_producer(session, "c_remember_in");
    uint64_t submission = suite_submit(producer, suite_build(producer, 1401));
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    bool held = false;
    for (int attempt = 0; attempt < 120 && !held; ++attempt) {
        size_t mark = suite_mark();
        nx_outcome *outcome = suite_completed(session, "SHOW NODES;");
        nx_node_inspection *nodes = NULL;
        suite_check(nx_outcome_node_inspection(outcome, &nodes));
        HOLD(nx_node_inspection, nodes);
        const uint8_t *json = NULL, *message = NULL;
        size_t json_len = 0, message_len = 0, typed_at = 0, shown_at = 0;
        nx_node_inspection_json(nodes, &json, &json_len);
        nx_outcome_message(outcome, &message, &message_len);
        uint64_t typed = 0, shown = 0;
        while (suite_next_number(json, json_len, "{\"holder\":\"State\",\"bytes\":", &typed_at, &typed)) {
            REQUIRE(suite_next_number(message, message_len, " state=", &shown_at, &shown));
            REQUIRE(typed == shown);
            held = held || typed > 0;
        }
        REQUIRE(!suite_next_number(message, message_len, " state=", &shown_at, &shown));
        suite_cleanup_to(mark);
        struct timespec pause = {0, 250000000};
        if (!held) nanosleep(&pause, NULL);
    }
    suite_require(held, "a node held the relay's state within 30 seconds");
}

/* A reorderer that is not running yet refuses the read, which then has no table. */
static void suite_await_held_rows(nx_session *session) {
    for (int attempt = 0; attempt < 480; ++attempt) {
        size_t mark = suite_mark();
        nx_outcome *outcome = suite_execute(session,
            "SHOW REORDERER c_held STATE pending FORMAT JSON;");
        nx_inspection *inspection = NULL;
        suite_check(nx_outcome_inspection(outcome, &inspection));
        HOLD(nx_inspection, inspection);
        const uint8_t *name = NULL;
        size_t name_len = 0, columns = 0, frames = 0;
        uint64_t rows = 0;
        bool table = nx_inspection_table(inspection, &name, &name_len, &rows, &columns, &frames);
        suite_cleanup_to(mark);
        if (table && rows == 2) return;
        struct timespec pause = {0, 250000000};
        nanosleep(&pause, NULL);
    }
    suite_require(false, "the reorderer held both rows within 120 seconds");
}

/* A producer's schema names each decimal level's digits, its builder takes unscaled words in
 * native byte order, and a value with more digits than its field is refused before it is sent. */
static void test_decimal_columns_carry_their_digits_through_a_producer(void) {
    nx_session *session = suite_connect(NULL, NULL);
    const char *domain = suite_env("NERVIX_PROBE_DOMAIN");
    suite_completed(session, "CREATE SCHEMA c_quote ( price DECIMAL<10, 2>, fees VEC<DECIMAL<40, 4>> );");
    suite_completed(session, "CREATE RELAY c_quotes SCHEMA c_quote UNPARAMETRIZED;");
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_quotes_in FROM SCHEMA c_quote "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO c_quotes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
    nx_fields *fields = nx_fields_new();
    HOLD(nx_fields, fields);
    suite_check(nx_fields_add_decimal(fields, suite_bytes("price"), 5, 10, 2, false, false));
    suite_check(nx_fields_add(fields, suite_bytes("fees"), 4, NX_TYPE_LIST, 0, false, false));
    suite_check(nx_fields_element_decimal(fields, 40, 4));
    nx_producer *producer = NULL;
    const char *name = "c_quotes_in";
    suite_check(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
                  suite_bytes(name), strlen(name), fields, 1, 1u << 20,
                  suite_deadline(120000), &producer));
    HOLD(nx_producer, producer);
    nx_schema *schema = NULL;
    suite_check(nx_producer_schema(producer, &schema));
    HOLD(nx_schema, schema);
    // ANCHOR: decimal_digits
    nx_type type = NX_TYPE_U8;
    uint32_t length = 0;
    suite_check(nx_schema_field_level(schema, NX_PART_ROWS, 0, 0, &type, &length));
    REQUIRE(type == NX_TYPE_DECIMAL);
    uint8_t precision = 0, scale = 0;
    suite_check(nx_schema_field_level_decimal(schema, NX_PART_ROWS, 0, 0, &precision, &scale));
    REQUIRE(precision == 10 && scale == 2);
    // ANCHOR_END: decimal_digits
    suite_check(nx_schema_field_level_decimal(schema, NX_PART_ROWS, 1, 1, &precision, &scale));
    REQUIRE(precision == 40 && scale == 4);
    suite_kind(nx_schema_field_level_decimal(schema, NX_PART_ROWS, 1, 0, &precision, &scale),
               NX_ERROR_TYPE);
    suite_kind(nx_schema_field_level_decimal(schema, NX_PART_ROWS, 1, 2, &precision, &scale),
               NX_ERROR_INVALID_ARGUMENT);

    // ANCHOR: decimal_column
    uint8_t prices[32];
    suite_check(nx_decimal_words(suite_bytes("19.99"), 5, 10, 2, prices, 16));
    suite_check(nx_decimal_words(suite_bytes("-0.05"), 5, 10, 2, prices + 16, 16));
    uint8_t fees[32];
    suite_check(nx_decimal_words(suite_bytes("0.0001"), 6, 40, 4, fees, sizeof fees));
    uint64_t lists[] = {0, 1, 1};
    nx_batch_builder *builder = NULL;
    suite_check(nx_batch_builder_new(schema, 2, &builder));
    HOLD(nx_batch_builder, builder);
    suite_check(nx_batch_builder_fixed(builder, 0, 0, prices, sizeof prices));
    suite_check(nx_batch_builder_offsets(builder, 1, 0, lists, 3));
    suite_check(nx_batch_builder_fixed(builder, 1, 1, fees, sizeof fees));
    nx_batch *batch = NULL;
    suite_check(nx_batch_builder_finish(builder, &batch));
    HOLD(nx_batch, batch);
    // ANCHOR_END: decimal_column
    uint8_t copied[32];
    suite_check(nx_batch_fixed(batch, 0, 0, copied, sizeof copied));
    REQUIRE(memcmp(copied, prices, sizeof copied) == 0);
    nx_submission_outcome *outcome = suite_rejoin(producer, suite_submit(producer, batch));
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_COMPLETED);

    /* Eleven digits do not fit DECIMAL<10, 2>; Arrow would carry them, so the binding refuses. */
    __int128 too_many = (__int128)10000000000;
    memcpy(prices, &too_many, sizeof too_many);
    nx_batch_builder *refused = NULL;
    suite_check(nx_batch_builder_new(schema, 2, &refused));
    HOLD(nx_batch_builder, refused);
    suite_check(nx_batch_builder_fixed(refused, 0, 0, prices, sizeof prices));
    suite_check(nx_batch_builder_offsets(refused, 1, 0, lists, 3));
    suite_check(nx_batch_builder_fixed(refused, 1, 1, fees, sizeof fees));
    nx_batch *none = NULL;
    suite_kind(nx_batch_builder_finish(refused, &none), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(none == NULL);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
}

/* Two rows reorderer c_held holds back until its route's hourly flush, published through a
 * client ingestor whose producer stays open with their submission pending. */
static nx_producer *suite_rows_held_by_a_reorderer(nx_session *session, const char *domain) {
    suite_completed(session, "CREATE SCHEMA c_reading ( id U32 );");
    suite_completed(session, "CREATE RELAY c_readings SCHEMA c_reading UNPARAMETRIZED;");
    suite_completed(session, "CREATE RELAY c_ordered SCHEMA c_reading UNPARAMETRIZED;");
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_readings_in FROM SCHEMA c_reading "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO c_readings INHERIT ALL UNPARAMETRIZED "
        "FLUSH IMMEDIATE;");
    suite_completed(session,
        "CREATE REORDERER c_held FROM c_readings BY SCHEMA c_reading INHERIT id MAX TIME 1h "
        "UNPARAMETRIZED "
        "TO c_ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;");
    nx_fields *fields = nx_fields_new();
    HOLD(nx_fields, fields);
    suite_check(nx_fields_add(fields, suite_bytes("id"), 2, NX_TYPE_U32, 0, false, false));
    nx_producer *producer = NULL;
    const char *name = "c_readings_in";
    suite_check(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
                  suite_bytes(name), strlen(name), fields, 1, 1u << 20,
                  suite_deadline(120000), &producer));
    HOLD(nx_producer, producer);
    nx_schema *schema = NULL;
    suite_check(nx_producer_schema(producer, &schema));
    HOLD(nx_schema, schema);
    nx_batch_builder *builder = NULL;
    suite_check(nx_batch_builder_new(schema, 2, &builder));
    HOLD(nx_batch_builder, builder);
    uint32_t ids[] = {1, 2};
    suite_check(nx_batch_builder_fixed(builder, 0, 0, ids, sizeof ids));
    nx_batch *batch = NULL;
    suite_check(nx_batch_builder_finish(builder, &batch));
    HOLD(nx_batch, batch);
    suite_submit(producer, batch);
    suite_await_held_rows(session);
    return producer;
}

static void test_drop_report_says_what_the_dropped_entity_discarded(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_producer *producer =
        suite_rows_held_by_a_reorderer(session, suite_env("NERVIX_PROBE_DOMAIN"));
    // ANCHOR: drop_report
    nx_outcome *outcome = suite_completed(session, "DROP REORDERER c_held;");
    nx_drop_report *report = NULL;
    suite_check(nx_outcome_drop_report(outcome, &report));
    HOLD(nx_drop_report, report);
    suite_drop(outcome); /* The report is independent of its outcome. */
    REQUIRE(nx_drop_report_entity_count(report) == 1);
    const uint8_t *kind = NULL, *name = NULL;
    size_t kind_len = 0, name_len = 0, discarded = 0;
    REQUIRE(nx_drop_report_entity(report, 0, &kind, &kind_len, &name, &name_len, &discarded));
    REQUIRE(suite_equal(kind, kind_len, "REORDERER"));
    REQUIRE(suite_equal(name, name_len, "c_held"));
    REQUIRE(discarded == 1);
    nx_discarded_work_kind work = NX_DISCARDED_UNDELIVERED_RECORDS;
    uint64_t items = 0;
    REQUIRE(nx_drop_report_discarded(report, 0, 0, &work, &items));
    REQUIRE(work == NX_DISCARDED_HELD_ROWS && items == 2);
    REQUIRE(nx_drop_report_unreported_count(report) == 0);
    REQUIRE(!nx_drop_report_unreported_node(report, 0, &name, &name_len));
    suite_drop(report);
    // ANCHOR_END: drop_report
    suite_drop(producer);
    nx_outcome *empty = suite_completed(session, "DROP RELAY c_ordered;");
    report = NULL;
    suite_check(nx_outcome_drop_report(empty, &report));
    HOLD(nx_drop_report, report);
    REQUIRE(nx_drop_report_entity(report, 0, &kind, &kind_len, &name, &name_len, &discarded));
    REQUIRE(suite_equal(kind, kind_len, "RELAY") && discarded == 0);
    REQUIRE(!nx_drop_report_discarded(report, 0, 0, &work, &items));
    REQUIRE(!nx_drop_report_entity(report, 1, &kind, &kind_len, &name, &name_len, &discarded));
    nx_outcome *other = suite_completed(session, "SHOW NODES;");
    nx_drop_report *no_drop = NULL;
    suite_kind(nx_outcome_drop_report(other, &no_drop), NX_ERROR_INVALID_ARGUMENT);
    nx_stop_report *no_stop = NULL;
    suite_kind(nx_outcome_stop_report(other, &no_stop), NX_ERROR_INVALID_ARGUMENT);
    nx_sync_report *no_sync = NULL;
    suite_kind(nx_outcome_sync_report(other, &no_sync), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(no_drop == NULL && no_stop == NULL && no_sync == NULL);
}

static void test_stop_report_says_how_the_stop_ended_and_what_it_cut(void) {
    char domain[256];
    int length = snprintf(domain, sizeof domain, "%s_c_stop", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(length > 0 && (size_t)length < sizeof domain);
    char create[320];
    length = snprintf(create, sizeof create, "CREATE UNPACED DOMAIN %s;", domain);
    REQUIRE(length > 0 && (size_t)length < sizeof create);
    nx_session *session = suite_connect(NULL, NULL);
    suite_completed(session, create);
    nx_session *owner = suite_connect(NULL, domain);
    suite_completed(owner, "START;");
    nx_producer *producer = suite_rows_held_by_a_reorderer(owner, domain);
    // ANCHOR: stop_report
    nx_outcome *outcome = suite_completed(owner, "STOP;");
    nx_stop_report *report = NULL;
    suite_check(nx_outcome_stop_report(outcome, &report));
    HOLD(nx_stop_report, report);
    suite_drop(outcome); /* The report is independent of its outcome. */
    const uint8_t *text = NULL, *kind = NULL;
    size_t text_len = 0, kind_len = 0;
    nx_stop_report_domain(report, &text, &text_len);
    REQUIRE(suite_equal(text, text_len, domain));
    REQUIRE(nx_stop_report_ending(report) == NX_STOP_COMPLETED);
    REQUIRE(!nx_stop_report_enforcing_request(report, &text, &text_len));
    uint64_t cut_rows = 0;
    REQUIRE(nx_stop_report_node_count(report) > 0);
    for (size_t node = 0; node < nx_stop_report_node_count(report); ++node) {
        bool reported = false;
        size_t cuts = 0;
        REQUIRE(nx_stop_report_node(report, node, &text, &text_len, &reported, &cuts));
        REQUIRE(reported); /* A node that left or restarted before it reported has no cuts. */
        for (size_t index = 0; index < cuts; ++index) {
            nx_stop_cut_kind cut = NX_STOP_CUT_PUBLISH_ON_THE_WIRE;
            nx_stop_cut_reason reason = NX_STOP_CUT_REASON_ENFORCEMENT;
            uint64_t items = 0;
            REQUIRE(nx_stop_report_cut(report, node, index, &kind, &kind_len, &text, &text_len,
                                       &cut, &reason, &items));
            REQUIRE(suite_equal(kind, kind_len, "REORDERER"));
            REQUIRE(suite_equal(text, text_len, "c_held"));
            REQUIRE(cut == NX_STOP_CUT_REORDERER_ROWS);
            REQUIRE(reason == NX_STOP_CUT_REASON_NOT_SAVED_YET);
            cut_rows += items;
        }
        REQUIRE(!nx_stop_report_cut(report, node, cuts, &kind, &kind_len, &text, &text_len, NULL,
                                    NULL, NULL));
    }
    REQUIRE(cut_rows == 2);
    suite_drop(report);
    // ANCHOR_END: stop_report
    suite_drop(producer);
    suite_completed(owner, "START;");
    nx_outcome *enforced = suite_completed(owner, "STOP ENFORCE AFTER 0s;");
    report = NULL;
    suite_check(nx_outcome_stop_report(enforced, &report));
    HOLD(nx_stop_report, report);
    REQUIRE(nx_stop_report_ending(report) == NX_STOP_ENFORCED_BY_OPERATOR);
    const uint8_t *reference = NULL;
    size_t reference_len = 0;
    REQUIRE(nx_outcome_execution_reference(enforced, &reference, &reference_len));
    REQUIRE(nx_stop_report_enforcing_request(report, &text, &text_len));
    REQUIRE(text_len == reference_len && memcmp(text, reference, text_len) == 0);
}

/* Runs a change that raises no memory warning. */
static void suite_completed_without_memory_warnings(nx_session *session, const char *statement) {
    nx_outcome *outcome = suite_completed(session, statement);
    nx_memory_warnings *none = NULL;
    suite_kind(nx_outcome_memory_warnings(outcome, &none), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(none == NULL);
}

static void test_memory_warnings_say_what_a_change_needs_that_its_servers_lack(void) {
    char domain[256];
    int length = snprintf(domain, sizeof domain, "%s_c_memory", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(length > 0 && (size_t)length < sizeof domain);
    char create[320];
    length = snprintf(create, sizeof create, "CREATE UNPACED DOMAIN %s;", domain);
    REQUIRE(length > 0 && (size_t)length < sizeof create);
    nx_session *session = suite_connect(NULL, NULL);
    suite_completed(session, create);
    nx_session *owner = suite_connect(NULL, domain);
    suite_completed_without_memory_warnings(owner,
        "CREATE SCHEMA purchase ( customer STRING, amount I64 );");
    // ANCHOR: memory_warnings
    /* No server has a pebibyte of room, so the change does not fit. It is made all the same. */
    const uint64_t pebibyte = (uint64_t)1 << 50;
    nx_outcome *outcome = suite_completed(owner,
        "CREATE RELAY purchases SCHEMA purchase UNPARAMETRIZED MEMORY REQUEST 1024TiB;");
    nx_memory_warnings *warnings = NULL;
    suite_check(nx_outcome_memory_warnings(outcome, &warnings));
    HOLD(nx_memory_warnings, warnings);
    suite_drop(outcome); /* The warnings are independent of their outcome. */
    REQUIRE(nx_memory_warnings_shortfall_count(warnings) == 1);
    const uint8_t *server = NULL, *kind = NULL, *name = NULL;
    size_t server_len = 0, kind_len = 0, name_len = 0, nodes = 0;
    uint64_t planned = 0, short_by = 0, room = 0, units = 0;
    bool at_least = true, short_by_at_least = true, complete = false;
    REQUIRE(nx_memory_warnings_shortfall(warnings, 0, &server, &server_len, &planned, &at_least,
                                         &short_by, &short_by_at_least, &nodes));
    REQUIRE(server_len > 0 && nodes == 1 && planned == pebibyte);
    nx_memory_room_bound bound = NX_MEMORY_ROOM_BOUND_DATA;
    REQUIRE(nx_memory_warnings_shortfall_room(warnings, 0, &room, &bound, &complete));
    REQUIRE(short_by == pebibyte - room);
    nx_plan_basis basis = NX_PLAN_BASIS_MAXIMUM;
    REQUIRE(nx_memory_warnings_shortfall_node(warnings, 0, 0, &kind, &kind_len, &name, &name_len,
                                              &units, &planned, &at_least, &basis));
    REQUIRE(suite_equal(kind, kind_len, "RELAY") && suite_equal(name, name_len, "purchases"));
    /* What it stands on: the request of the statement, not what the graph's limits allow. */
    REQUIRE(units == 1 && planned == pebibyte && basis == NX_PLAN_BASIS_REQUEST);
    /* No other server has the room either. */
    REQUIRE(!nx_memory_warnings_shortfall_node_elsewhere(warnings, 0, 0, &server, &server_len));
    // ANCHOR_END: memory_warnings
    REQUIRE(!at_least && !short_by_at_least);
    REQUIRE(nx_memory_warnings_shortfall_control_group(warnings, 0, &name, &name_len)
            == (bound == NX_MEMORY_ROOM_BOUND_CONTROL_GROUP));
    REQUIRE(!nx_memory_warnings_shortfall(warnings, 1, &server, &server_len, NULL, NULL, NULL, NULL,
                                          NULL));
    REQUIRE(!nx_memory_warnings_shortfall_room(warnings, 1, &room, &bound, &complete));
    REQUIRE(!nx_memory_warnings_shortfall_node(warnings, 0, 1, &kind, &kind_len, &name, &name_len,
                                               NULL, NULL, NULL, NULL));
    REQUIRE(nx_memory_warnings_awaiting_count(warnings) == 0);
    REQUIRE(nx_memory_warnings_crowded_count(warnings) == 0);
    uint32_t partitions = 0;
    uint64_t branches = 0;
    REQUIRE(!nx_memory_warnings_crowded(warnings, 0, &name, &name_len, &partitions, &branches));

    suite_completed_without_memory_warnings(owner,
        "CREATE SCHEMA customer_key ( customer STRING );");
    suite_completed_without_memory_warnings(owner,
        "CREATE PARAMETRIZER by_customer SCHEMA customer_key "
        "TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000 EVICT LRU;");
    suite_completed_without_memory_warnings(owner,
        "CREATE RELAY orders SCHEMA purchase PARAMETRIZED BY by_customer;");
    suite_completed_without_memory_warnings(owner,
        "CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( customer string, amount integer );");
    suite_completed_without_memory_warnings(owner,
        "CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA purchase;");
    suite_completed_without_memory_warnings(owner,
        "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9' };");
    /* The domain has not started, so no broker has said how many partitions the topic has. */
    nx_outcome *pending = suite_completed(owner,
        "CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders' OFFSET BY DOMAIN "
        "INSTANCES PER TRANSPORT PARTITION MODE NO ACK ON QUIESCE SUSPEND "
        "DECODE USING order_codec MEMORY REQUEST 2MiB "
        "TO orders INHERIT ALL PARAMETRIZED BY by_customer SET customer = message.customer "
        "FLUSH EACH 1s MAX BATCH SIZE 1MiB;");
    warnings = NULL;
    suite_check(nx_outcome_memory_warnings(pending, &warnings));
    HOLD(nx_memory_warnings, warnings);
    REQUIRE(nx_memory_warnings_shortfall_count(warnings) == 0);
    REQUIRE(nx_memory_warnings_awaiting_count(warnings) == 2);
    REQUIRE(nx_memory_warnings_awaiting(warnings, 0, &kind, &kind_len, &name, &name_len, &planned,
                                        &at_least, &basis));
    REQUIRE(suite_equal(kind, kind_len, "INGESTOR") && suite_equal(name, name_len, "orders_in"));
    REQUIRE(planned == (uint64_t)6000 << 20 && !at_least && basis == NX_PLAN_BASIS_REQUEST);
    /* The relay keeps one batch in each partition, and their number is not known. */
    REQUIRE(nx_memory_warnings_awaiting(warnings, 1, &kind, &kind_len, &name, &name_len, &planned,
                                        &at_least, &basis));
    REQUIRE(suite_equal(kind, kind_len, "RELAY") && suite_equal(name, name_len, "orders"));
    REQUIRE(planned == (uint64_t)1 << 20 && at_least && basis == NX_PLAN_BASIS_MAXIMUM);
    REQUIRE(!nx_memory_warnings_awaiting(warnings, 2, &kind, &kind_len, &name, &name_len, NULL, NULL,
                                         NULL));
}

/* A window processor that asks for memory and limits its state, for up to three customers, and an
 * emitter that writes what the windows give to an HTTP service. No record reaches either. */
static void suite_graph_with_a_window_and_a_destination(nx_session *session) {
    suite_completed(session, "CREATE SCHEMA purchase ( customer STRING, amount I64 );");
    suite_completed(session, "CREATE SCHEMA customer_key ( customer STRING );");
    suite_completed(session,
        "CREATE PARAMETRIZER by_customer SCHEMA customer_key TTL 5m MAX BRANCHES 3 EVICT LRU;");
    suite_completed(session, "CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_customer;");
    suite_completed(session, "CREATE RELAY largest SCHEMA purchase PARAMETRIZED BY by_customer;");
    suite_completed(session,
        "CREATE WINDOW PROCESSOR per_hundred FROM purchases "
        "WIDTH 100 MESSAGES STEP 100 MESSAGES MAX STATE SIZE 1MiB "
        "PARAMETRIZED BY by_customer MEMORY REQUEST 2MiB "
        "TO largest SET customer = FIRST(input.customer), amount = MAX(input.amount);");
    suite_completed(session,
        "CREATE HTTP CLIENT billing CONFIG { endpoint = 'http://127.0.0.1:9', timeout_ms = 5000 };");
    suite_completed(session,
        "CREATE HTTP REQUEST EMITTER invoices FROM largest ATTACHED "
        "TO billing METHOD 'POST' PATH '/invoices' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED "
        "MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY FLUSH IMMEDIATE;");
}

static nx_domain_memory *suite_domain_memory(nx_session *session) {
    nx_outcome *outcome = suite_completed(session, "DESCRIBE DOMAIN;");
    nx_domain_memory *memory = NULL;
    suite_check(nx_outcome_domain_memory(outcome, &memory));
    HOLD(nx_domain_memory, memory);
    return memory;
}

/* The index of the graph node with this kind and this name in the memory report. */
static size_t suite_graph_node(const nx_domain_memory *memory, const char *kind, const char *name) {
    for (size_t index = 0; index < nx_domain_memory_graph_node_count(memory); ++index) {
        const uint8_t *entity_kind = NULL, *entity = NULL;
        size_t entity_kind_len = 0, entity_len = 0;
        REQUIRE(nx_domain_memory_graph_node(memory, index, &entity_kind, &entity_kind_len, &entity,
                                            &entity_len, NULL, NULL));
        if (suite_equal(entity_kind, entity_kind_len, kind) && suite_equal(entity, entity_len, name))
            return index;
    }
    suite_require(false, "the memory report shows the graph node");
    return SIZE_MAX;
}

/* Waits until every server answered the memory report, every branch was counted and the rows c_held
 * keeps are among what is held. */
static void suite_await_measured_rows(nx_session *session) {
    for (int attempt = 0; attempt < 480; ++attempt) {
        size_t mark = suite_mark();
        nx_domain_memory *memory = suite_domain_memory(session);
        bool answered = true, running = false;
        for (size_t server = 0; server < nx_domain_memory_server_count(memory); ++server)
            if (nx_domain_memory_server_unavailable(memory, server, NULL, NULL)) answered = false;
        size_t uncounted = 0;
        REQUIRE(nx_domain_memory_branches(memory, 0, NULL, NULL, NULL, &running, NULL, &uncounted));
        uint64_t bytes = 0;
        REQUIRE(nx_domain_memory_graph_node_total(
            memory, suite_graph_node(memory, "REORDERER", "c_held"), 0, NULL, &bytes, NULL));
        suite_cleanup_to(mark);
        if (answered && running && uncounted == 0 && bytes > 0) return;
        struct timespec pause = {0, 250000000};
        nanosleep(&pause, NULL);
    }
    suite_require(false, "the memory report showed the reorderer's rows within 120 seconds");
}

/* The figures of each graph node, of each server and of the graph describe the same bytes, all of
 * them in the servers' RAM, and every server and every branch is among them. */
static void suite_memory_report_adds_up(const nx_domain_memory *memory) {
    const uint8_t *text = NULL;
    size_t text_len = 0;
    nx_physical_memory_class memory_class = NX_PHYSICAL_MEMORY_CLASS_GPU;
    uint64_t bytes = 0, on_servers = 0;
    uint32_t instance = 0;
    bool at_least = false, is_instance = false;
    for (size_t node = 0; node < nx_domain_memory_graph_node_count(memory); ++node) {
        const uint8_t *kind = NULL;
        size_t kind_len = 0, totals = 0, servers = 0;
        REQUIRE(nx_domain_memory_graph_node(memory, node, &kind, &kind_len, NULL, NULL, &totals,
                                            &servers));
        REQUIRE(totals == 1);
        /* Nothing is planned for a parametrizer, which holds what its live branches cost. */
        REQUIRE(nx_domain_memory_graph_node_plan(memory, node, NULL, NULL, NULL, NULL, NULL)
                != suite_equal(kind, kind_len, "PARAMETRIZER"));
        on_servers = 0;
        for (size_t server = 0; server < servers; ++server) {
            size_t holdings = 0;
            bool answered = false;
            REQUIRE(nx_domain_memory_graph_node_server(memory, node, server, &text, &text_len,
                                                       &answered, &holdings));
            REQUIRE(text_len > 0 && answered);
            for (size_t index = 0; index < holdings; ++index) {
                uint64_t own = 0, shared = 0;
                REQUIRE(nx_domain_memory_holdings(memory, node, server, index, &memory_class, &own,
                                                  &shared, NULL, NULL, NULL));
                REQUIRE(memory_class == NX_PHYSICAL_MEMORY_CLASS_HOST);
                REQUIRE(!nx_domain_memory_holdings_gpu(memory, node, server, index, &text, &text_len,
                                                       &is_instance, &instance));
                on_servers += own + shared;
            }
        }
        REQUIRE(nx_domain_memory_graph_node_total(memory, node, 0, &memory_class, &bytes, NULL));
        REQUIRE(memory_class == NX_PHYSICAL_MEMORY_CLASS_HOST && bytes == on_servers);
    }
    on_servers = 0;
    for (size_t server = 0; server < nx_domain_memory_server_count(memory); ++server) {
        size_t memories = 0;
        REQUIRE(nx_domain_memory_server(memory, server, &text, &text_len, &memories));
        REQUIRE(text_len > 0 && memories == 1);
        REQUIRE(!nx_domain_memory_server_unavailable(memory, server, &text, &text_len));
        uint64_t held = 0, data_limit = 0, room = 0;
        nx_memory_room_bound bound = NX_MEMORY_ROOM_BOUND_DATA;
        REQUIRE(nx_domain_memory_server_reading(memory, server, &held, &data_limit, &room, &bound,
                                                NULL));
        REQUIRE(held <= data_limit);
        REQUIRE(nx_domain_memory_server_control_group(memory, server, &text, &text_len)
                == (bound == NX_MEMORY_ROOM_BOUND_CONTROL_GROUP));
        REQUIRE(nx_domain_memory_server_memory(memory, server, 0, &memory_class, &bytes, NULL));
        REQUIRE(memory_class == NX_PHYSICAL_MEMORY_CLASS_HOST);
        REQUIRE(!nx_domain_memory_server_memory_gpu(memory, server, 0, &text, &text_len,
                                                    &is_instance, &instance));
        on_servers += bytes;
    }
    /* The emitter's request is not measured, so the whole figure is a lower bound too. */
    REQUIRE(nx_domain_memory_total_count(memory) == 1);
    REQUIRE(nx_domain_memory_total(memory, 0, &memory_class, &bytes, &at_least));
    REQUIRE(memory_class == NX_PHYSICAL_MEMORY_CLASS_HOST && bytes == on_servers && at_least);
    uint64_t max_branches = 0, counted = 1, partitions = 0;
    size_t uncounted = 1;
    bool running = false;
    REQUIRE(nx_domain_memory_branches_count(memory) == 1);
    REQUIRE(nx_domain_memory_branches(memory, 0, &text, &text_len, &max_branches, &running,
                                      &counted, &uncounted));
    REQUIRE(suite_equal(text, text_len, "by_customer") && max_branches == 3);
    REQUIRE(running && counted == 0 && uncounted == 0);
    nx_uncounted_reason reason = NX_UNCOUNTED_REASON_WITHOUT_SERVER;
    REQUIRE(!nx_domain_memory_uncounted(memory, 0, 0, &reason, &partitions));
    REQUIRE(!nx_domain_memory_uncounted_server(memory, 0, 0, &text, &text_len));
    REQUIRE(!nx_domain_memory_uncounted_detail(memory, 0, 0, &text, &text_len));
    uint32_t crowding = 0;
    REQUIRE(nx_domain_memory_crowded_count(memory) == 0);
    REQUIRE(!nx_domain_memory_crowded(memory, 0, &text, &text_len, &crowding, &max_branches));
}

static void test_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit(void) {
    char domain[256];
    int length = snprintf(domain, sizeof domain, "%s_c_report", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(length > 0 && (size_t)length < sizeof domain);
    char create[320];
    length = snprintf(create, sizeof create, "CREATE UNPACED DOMAIN %s;", domain);
    REQUIRE(length > 0 && (size_t)length < sizeof create);
    nx_session *session = suite_connect(NULL, NULL);
    nx_domain_memory *none = NULL;
    suite_kind(nx_outcome_domain_memory(suite_completed(session, create), &none),
               NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(none == NULL);
    nx_session *owner = suite_connect(NULL, domain);
    suite_graph_with_a_window_and_a_destination(owner);
    /* A stopped domain has no live branches to count. */
    bool running = true;
    REQUIRE(nx_domain_memory_branches(suite_domain_memory(owner), 0, NULL, NULL, NULL, &running,
                                      NULL, NULL));
    REQUIRE(!running);
    suite_completed(owner, "START;");
    nx_producer *producer = suite_rows_held_by_a_reorderer(owner, domain);
    suite_await_measured_rows(owner);
    // ANCHOR: domain_memory
    const uint64_t mebibyte = (uint64_t)1 << 20;
    nx_outcome *outcome = suite_completed(owner, "DESCRIBE DOMAIN;");
    nx_domain_memory *memory = NULL;
    suite_check(nx_outcome_domain_memory(outcome, &memory));
    HOLD(nx_domain_memory, memory);
    suite_drop(outcome); /* The report is independent of its outcome. */

    /* The window asks for 2 MiB for each branch, and its parametrizer allows three. */
    size_t window = suite_graph_node(memory, "WINDOW PROCESSOR", "per_hundred");
    uint64_t request = 0, planned = 0, maximum = 0;
    bool planned_at_least = true, maximum_at_least = false;
    nx_plan_basis basis = NX_PLAN_BASIS_MAXIMUM;
    REQUIRE(nx_domain_memory_graph_node_request(memory, window, &request));
    REQUIRE(nx_domain_memory_graph_node_plan(memory, window, &planned, &planned_at_least, &basis,
                                             &maximum, &maximum_at_least));
    REQUIRE(request == 2 * mebibyte && planned == 6 * mebibyte && basis == NX_PLAN_BASIS_REQUEST);
    const uint8_t *server = NULL;
    size_t server_len = 0, holdings = 0;
    bool answered = false;
    REQUIRE(nx_domain_memory_graph_node_server(memory, window, 0, &server, &server_len, &answered,
                                               &holdings));
    /* Without an answer there is nothing to show, and no figure of another time either. */
    REQUIRE(answered && holdings == 1);
    nx_limited_resource resource = NX_LIMITED_RESOURCE_GUEST_MEMORY;
    uint64_t limit = 0, copies = 1, used = 1, fullest = 1;
    REQUIRE(nx_domain_memory_holdings_limit(memory, window, 0, 0, 0, &resource, &limit, &copies,
                                            &used, &fullest));
    REQUIRE(resource == NX_LIMITED_RESOURCE_WINDOW_STATE && limit == mebibyte && fullest <= limit);

    /* The reorderer keeps two rows. Everything it holds is measured. */
    size_t reorderer = suite_graph_node(memory, "REORDERER", "c_held");
    nx_physical_memory_class memory_class = NX_PHYSICAL_MEMORY_CLASS_GPU;
    uint64_t bytes = 0;
    bool at_least = true;
    REQUIRE(nx_domain_memory_graph_node_total(memory, reorderer, 0, &memory_class, &bytes,
                                              &at_least));
    REQUIRE(memory_class == NX_PHYSICAL_MEMORY_CLASS_HOST && bytes > 0 && !at_least);

    /* Nobody measures the request an HTTP client sends, so the figure is a lower bound. The answers
     * it reads are measured, and there are none. */
    size_t emitter = suite_graph_node(memory, "EMITTER", "invoices");
    uint64_t own_bytes = 0, shared_bytes = 0;
    size_t limits = 0, buffers = 0, found = 0;
    REQUIRE(nx_domain_memory_holdings(memory, emitter, 0, 0, &memory_class, &own_bytes,
                                      &shared_bytes, &at_least, &limits, &buffers));
    REQUIRE(at_least);
    for (size_t index = 0; index < buffers; ++index) {
        const uint8_t *connector = NULL, *entity = NULL, *buffer = NULL;
        size_t connector_len = 0, entity_len = 0, buffer_len = 0;
        REQUIRE(nx_domain_memory_holdings_buffer(memory, emitter, 0, 0, index, &connector,
                                                 &connector_len, &entity, &entity_len, &buffer,
                                                 &buffer_len));
        REQUIRE(suite_equal(connector, connector_len, "HTTP"));
        REQUIRE(suite_equal(entity, entity_len, "REQUEST"));
        bool measured = nx_domain_memory_holdings_buffer_held(memory, emitter, 0, 0, index, &bytes);
        if (suite_equal(buffer, buffer_len, "request_body")) {
            REQUIRE(!measured);
            ++found;
        } else if (suite_equal(buffer, buffer_len, "response_body")) {
            REQUIRE(measured && bytes == 0);
            ++found;
        }
    }
    REQUIRE(found == 2);
    // ANCHOR_END: domain_memory
    REQUIRE(!planned_at_least && maximum >= 3 * mebibyte && limits == 0);
    /* No customer bought anything yet, so no copy of the window runs. */
    REQUIRE(copies == 0 && used == 0 && fullest == 0);
    REQUIRE(!nx_domain_memory_holdings_limit(memory, window, 0, 0, 1, &resource, &limit, &copies,
                                             &used, &fullest));
    REQUIRE(nx_domain_memory_graph_node_server_planned(memory, window, 0, &planned,
                                                       &planned_at_least));
    REQUIRE(planned == 6 * mebibyte && !planned_at_least);
    REQUIRE(!nx_domain_memory_graph_node_request(memory, reorderer, &request));
    size_t request_index = buffers;
    for (size_t index = 0; index < buffers; ++index) {
        const uint8_t *name = NULL;
        size_t name_len = 0;
        REQUIRE(nx_domain_memory_holdings_buffer(memory, emitter, 0, 0, index, NULL, NULL,
                                                 NULL, NULL, &name, &name_len));
        if (suite_equal(name, name_len, "request_body")) {
            request_index = index;
        }
        const uint8_t *bounded_by = NULL;
        size_t bounded_by_len = 0;
        /* What bounds a buffer is told only where nobody measures it. */
        REQUIRE(nx_domain_memory_holdings_buffer_bounded_by(memory, emitter, 0, 0, index,
                                                            &bounded_by, &bounded_by_len)
                != nx_domain_memory_holdings_buffer_held(memory, emitter, 0, 0, index, NULL));
    }
    REQUIRE(!nx_domain_memory_holdings_buffer(memory, emitter, 0, 0, buffers, NULL, NULL, NULL, NULL,
                                              NULL, NULL));

    /* The driver keeps the request's bytes private. The declaration counts requests. */
    const uint8_t *accounting = NULL, *bound = NULL, *owner_kind = NULL, *shared_client = NULL;
    size_t accounting_len = 0, bound_len = 0, owner_kind_len = 0, shared_client_len = 1;
    size_t request_limits = 0;
    bool count_known = true;
    uint64_t owner_count = UINT64_MAX;
    REQUIRE(nx_domain_memory_holdings_buffer_details(
        memory, emitter, 0, 0, request_index, &accounting, &accounting_len, &bound, &bound_len,
        &owner_kind, &owner_kind_len, &count_known, &owner_count, &shared_client, &shared_client_len,
        &request_limits));
    REQUIRE(suite_equal(accounting, accounting_len, "unknown"));
    REQUIRE(bound != NULL && bound_len > 0);
    REQUIRE(suite_equal(owner_kind, owner_kind_len, "operation") && shared_client_len == 0);
    REQUIRE(!count_known && owner_count == UINT64_MAX && request_limits == 1);
    uint64_t amount = 0;
    const uint8_t *unit = NULL, *scope = NULL;
    size_t unit_len = 0, scope_len = 0;
    REQUIRE(nx_domain_memory_holdings_buffer_limit(memory, emitter, 0, 0, request_index, 0,
                                                    &amount, &unit, &unit_len, &scope, &scope_len));
    REQUIRE(amount == 1 && suite_equal(unit, unit_len, "requests"));
    REQUIRE(suite_equal(scope, scope_len, "per_owner"));
    suite_memory_report_adds_up(memory);
    suite_drop(producer);
}

/* Deduplicator c_seen has let one reading of each of four sensors through and remembers it in the
 * sensor's own branch, where relay c_signals keeps the reading as its record. The first sensor's
 * reading is zero. */
static void suite_readings_seen_by_a_deduplicator(nx_session *session, const char *domain) {
    suite_completed(session, "CREATE SCHEMA c_signal ( sensor U32, reading I64 );");
    suite_completed(session, "CREATE SCHEMA c_sensor ( sensor U32 );");
    suite_completed(session, "CREATE SCHEMA c_reading_key ( reading I64 );");
    suite_completed(session,
        "CREATE PARAMETRIZER c_by_sensor SCHEMA c_sensor TTL 1h PARTITIONS 2 MAX BRANCHES 64 "
        "EVICT LRU;");
    suite_completed(session,
        "CREATE RELAY c_signals SCHEMA c_signal PARAMETRIZED BY c_by_sensor "
        "WITH MATERIALIZED STATE LAST BY TIMESTAMP;");
    suite_completed(session, "CREATE RELAY c_fresh SCHEMA c_signal PARAMETRIZED BY c_by_sensor;");
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_signals_in FROM SCHEMA c_signal "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO c_signals INHERIT ALL "
        "PARAMETRIZED BY c_by_sensor SET sensor = message.sensor FLUSH IMMEDIATE;");
    suite_completed(session,
        "CREATE DEDUPLICATOR c_seen FROM c_signals "
        "DEDUPLICATE ON SCHEMA c_reading_key INHERIT reading MAX TIME 1h "
        "PARAMETRIZED BY c_by_sensor TO c_fresh INHERIT ALL FLUSH IMMEDIATE;");
    nx_fields *fields = nx_fields_new();
    HOLD(nx_fields, fields);
    suite_check(nx_fields_add(fields, suite_bytes("sensor"), 6, NX_TYPE_U32, 0, false, false));
    suite_check(nx_fields_add(fields, suite_bytes("reading"), 7, NX_TYPE_I64, 0, false, false));
    nx_producer *producer = NULL;
    const char *name = "c_signals_in";
    suite_check(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
                  suite_bytes(name), strlen(name), fields, 1, 1u << 20,
                  suite_deadline(120000), &producer));
    HOLD(nx_producer, producer);
    nx_schema *schema = NULL;
    suite_check(nx_producer_schema(producer, &schema));
    HOLD(nx_schema, schema);
    nx_batch_builder *builder = NULL;
    suite_check(nx_batch_builder_new(schema, 4, &builder));
    HOLD(nx_batch_builder, builder);
    uint32_t sensors[] = {1, 2, 3, 4};
    suite_check(nx_batch_builder_fixed(builder, 0, 0, sensors, sizeof sensors));
    int64_t readings[] = {0, 4, 5, 8};
    suite_check(nx_batch_builder_fixed(builder, 1, 0, readings, sizeof readings));
    nx_batch *batch = NULL;
    suite_check(nx_batch_builder_finish(builder, &batch));
    HOLD(nx_batch, batch);
    uint64_t submission = suite_submit(producer, batch);
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_drop(producer);
}

/* How every partition of a report ended, when they all ended alike, and the rows they changed. */
static uint64_t suite_changed_rows(const nx_state_change_report *report,
                                   nx_partition_change_outcome expected) {
    uint64_t rows = 0;
    REQUIRE(nx_state_change_report_partition_count(report) == 2);
    for (size_t index = 0; index < 2; ++index) {
        bool numbered = false;
        uint32_t partition = 0;
        uint64_t examined = 0, changed = 0, rows_changed = 0, in_flight = 0;
        REQUIRE(nx_state_change_report_partition(report, index, &numbered, &partition, &examined,
                                                 &changed, &rows_changed, &in_flight));
        REQUIRE(numbered && partition == index && changed <= examined && in_flight == 0);
        nx_partition_change_outcome outcome = NX_PARTITION_CHANGE_FAILED;
        nx_state_change_cancellation cancellation = NX_STATE_CHANGE_CANCELLATION_REQUESTED;
        REQUIRE(nx_state_change_report_partition_outcome(report, index, &outcome, &cancellation,
                                                         NULL));
        REQUIRE(outcome == expected);
        /* The cancellation is written only for a partition that was cancelled. */
        REQUIRE(cancellation == (expected == NX_PARTITION_CHANGE_CANCELLED
                                     ? NX_STATE_CHANGE_CANCELLATION_LIMIT_PASSED
                                     : NX_STATE_CHANGE_CANCELLATION_REQUESTED));
        rows += rows_changed;
    }
    return rows;
}

static void test_state_change_report_says_what_each_partition_changed(void) {
    nx_session *session = suite_connect(NULL, NULL);
    suite_readings_seen_by_a_deduplicator(session, suite_env("NERVIX_PROBE_DOMAIN"));
    // ANCHOR: state_change
    /* One sensor's reading is zero, so the condition cannot be evaluated in that sensor's branch,
     * which keeps its key. The other three sensors' keys go. */
    nx_outcome *outcome = suite_execute(session,
        "DELETE DEDUPLICATOR c_seen STATE keys WHERE 100 / state.reading > 10;");
    REQUIRE(nx_outcome_disposition(outcome) == NX_DISPOSITION_FAILED);
    nx_state_change_report *report = NULL;
    suite_check(nx_outcome_state_change(outcome, &report));
    HOLD(nx_state_change_report, report);
    suite_drop(outcome); /* The report is independent of its outcome. */
    const uint8_t *kind = NULL, *name = NULL, *fingerprint = NULL;
    size_t kind_len = 0, name_len = 0, fingerprint_len = 0;
    nx_state_change_report_entity(report, &kind, &kind_len, &name, &name_len);
    REQUIRE(suite_equal(kind, kind_len, "DEDUPLICATOR") && suite_equal(name, name_len, "c_seen"));
    nx_state_change_report_table(report, &name, &name_len);
    REQUIRE(suite_equal(name, name_len, "keys"));
    REQUIRE(nx_state_change_report_operation(report) == NX_STATE_CHANGE_DELETE);
    bool numbered = false;
    uint32_t failed_partition = 0;
    nx_state_change_failure failure = NX_STATE_CHANGE_FAILURE_REFUSED;
    REQUIRE(nx_state_change_report_failed_branch_count(report) == 1);
    REQUIRE(nx_state_change_report_failed_branch(report, 0, &numbered, &failed_partition, &failure));
    REQUIRE(numbered && failure == NX_STATE_CHANGE_FAILURE_CONDITION_FAILED);
    REQUIRE(nx_state_change_report_failed_branch_fingerprint(report, 0, &fingerprint,
                                                             &fingerprint_len));
    REQUIRE(fingerprint_len == 32); /* A branch key can be sensitive, so its fingerprint names it. */
    REQUIRE(nx_state_change_report_failed_branches_not_shown(report) == 0);
    uint64_t deleted = 0;
    for (size_t index = 0; index < nx_state_change_report_partition_count(report); ++index) {
        uint32_t partition = 0;
        uint64_t examined = 0, changed = 0, rows = 0, in_flight = 0;
        REQUIRE(nx_state_change_report_partition(report, index, &numbered, &partition, &examined,
                                                 &changed, &rows, &in_flight));
        nx_partition_change_outcome ending = NX_PARTITION_CHANGE_CANCELLED;
        nx_state_change_cancellation cancellation = NX_STATE_CHANGE_CANCELLATION_REQUESTED;
        REQUIRE(nx_state_change_report_partition_outcome(report, index, &ending, &cancellation,
                                                         &failure));
        REQUIRE(ending == (partition == failed_partition ? NX_PARTITION_CHANGE_FAILED
                                                         : NX_PARTITION_CHANGE_APPLIED));
        deleted += rows;
    }
    REQUIRE(deleted == 3);
    // ANCHOR_END: state_change
    REQUIRE(!nx_state_change_report_partition(report, 2, &numbered, &failed_partition, NULL, NULL,
                                              NULL, NULL));
    REQUIRE(!nx_state_change_report_partition_outcome(report, 2, NULL, NULL, NULL));
    REQUIRE(!nx_state_change_report_failed_branch(report, 1, &numbered, &failed_partition, &failure));
    REQUIRE(!nx_state_change_report_failed_branch_fingerprint(report, 1, &fingerprint,
                                                              &fingerprint_len));
    suite_drop(report);

    nx_outcome *cancelled = suite_execute(session,
        "DELETE DEDUPLICATOR c_seen STATE keys CANCEL AFTER 0s;");
    REQUIRE(nx_outcome_disposition(cancelled) == NX_DISPOSITION_FAILED);
    report = NULL;
    suite_check(nx_outcome_state_change(cancelled, &report));
    HOLD(nx_state_change_report, report);
    REQUIRE(suite_changed_rows(report, NX_PARTITION_CHANGE_CANCELLED) == 0);
    REQUIRE(nx_state_change_report_failed_branch_count(report) == 0);

    nx_outcome *applied = suite_completed(session, "DELETE DEDUPLICATOR c_seen STATE keys;");
    report = NULL;
    suite_check(nx_outcome_state_change(applied, &report));
    HOLD(nx_state_change_report, report);
    REQUIRE(suite_changed_rows(report, NX_PARTITION_CHANGE_APPLIED) == 1);

    suite_await_state_rows(session,
        "SHOW RELAY c_signals MATERIALIZED STATE record WHERE state.reading >= 0 FORMAT JSON;", 4);
    /* Dividing by the reading fails for the sensor whose reading is zero, which keeps its record. */
    nx_outcome *updated = suite_execute(session,
        "UPDATE RELAY c_signals MATERIALIZED STATE record SET reading = 100 / state.reading;");
    REQUIRE(nx_outcome_disposition(updated) == NX_DISPOSITION_FAILED);
    report = NULL;
    suite_check(nx_outcome_state_change(updated, &report));
    HOLD(nx_state_change_report, report);
    nx_state_change_report_entity(report, &kind, &kind_len, &name, &name_len);
    REQUIRE(suite_equal(kind, kind_len, "RELAY") && suite_equal(name, name_len, "c_signals"));
    nx_state_change_report_table(report, &name, &name_len);
    REQUIRE(suite_equal(name, name_len, "record"));
    REQUIRE(nx_state_change_report_operation(report) == NX_STATE_CHANGE_UPDATE);
    REQUIRE(nx_state_change_report_failed_branch_count(report) == 1);
    REQUIRE(nx_state_change_report_failed_branch(report, 0, &numbered, &failed_partition, &failure));
    REQUIRE(failure == NX_STATE_CHANGE_FAILURE_ASSIGNMENT_FAILED);
    REQUIRE(suite_state_rows(session,
        "SHOW RELAY c_signals MATERIALIZED STATE record WHERE state.reading = 0 FORMAT JSON;") == 1);
    REQUIRE(suite_state_rows(session,
        "SHOW RELAY c_signals MATERIALIZED STATE record WHERE state.reading > 10 FORMAT JSON;") == 3);

    nx_outcome *other = suite_completed(session, "SHOW NODES;");
    nx_state_change_report *none = NULL;
    suite_kind(nx_outcome_state_change(other, &none), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(none == NULL);

    /* Stateful inferencer UPDATE and DELETE in a dedicated domain so the suite domain keeps no resources. */
    char infer_domain[256], create_domain[320], upload_query[1200];
    int n = snprintf(infer_domain, sizeof infer_domain, "%s_c_infer", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(n > 0 && (size_t)n < sizeof infer_domain);
    n = snprintf(create_domain, sizeof create_domain, "CREATE UNPACED DOMAIN %s;", infer_domain);
    REQUIRE(n > 0 && (size_t)n < sizeof create_domain);
    suite_completed(session, create_domain);
    nx_session *infer = suite_connect(NULL, infer_domain);
    suite_completed(infer, "CREATE RESOURCE inference;");
    n = snprintf(upload_query, sizeof upload_query, "UPLOAD RESOURCE inference VERSION '%s';",
                 suite_env("NERVIX_SUITE_ONNX_DIRECTORY"));
    REQUIRE(n > 0 && (size_t)n < sizeof upload_query);
    nx_execution *upload = suite_prepare(infer, upload_query);
    nx_outcome *uploaded = NULL;
    suite_check(nx_session_execute(infer, upload, suite_deadline(120000), &uploaded));
    HOLD(nx_outcome, uploaded);
    REQUIRE(nx_outcome_disposition(uploaded) == NX_DISPOSITION_COMPLETED);
    suite_completed(infer, "CREATE SCHEMA feat ( sensor U32, x F32, y F32 );");
    suite_completed(infer, "CREATE SCHEMA scored ( score ARRAY<F32, 1> );");
    suite_completed(infer, "CREATE SCHEMA running_state ( total ARRAY<F32, 2> );");
    suite_completed(infer, "CREATE SCHEMA sensor_key ( sensor U32 );");
    suite_completed(infer,
        "CREATE PARAMETRIZER by_sensor SCHEMA sensor_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;");
    suite_completed(infer, "CREATE RELAY feats SCHEMA feat PARAMETRIZED BY by_sensor;");
    suite_completed(infer, "CREATE RELAY scores SCHEMA scored PARAMETRIZED BY by_sensor;");
    suite_completed(infer,
        "CREATE CLIENT PRODUCER INGESTOR feats_in FROM SCHEMA feat "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO feats INHERIT ALL PARAMETRIZED BY by_sensor SET sensor = message.sensor FLUSH IMMEDIATE;");
    suite_completed(infer,
        "CREATE INFERENCER running FROM feats "
        "USING RESOURCE inference VERSION 1 FILE 'running_sum.onnx' WORKING MEMORY RELEASED "
        "INPUTS { 'features' DENSE TENSOR<F32>[2] = [input.x, input.y], 'state_in' DENSE TENSOR<F32>[2] = state.total } "
        "STATE SCHEMA running_state INITIALIZE { total = [1.0, 10.0] } "
        "SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } "
        "OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } "
        "PARAMETRIZED BY by_sensor TO scores SET score = score FLUSH IMMEDIATE;");
    suite_completed(infer, "START;");
    nx_fields *infer_fields = nx_fields_new();
    HOLD(nx_fields, infer_fields);
    suite_check(nx_fields_add(infer_fields, suite_bytes("sensor"), 6, NX_TYPE_U32, 0, false, false));
    suite_check(nx_fields_add(infer_fields, suite_bytes("x"), 1, NX_TYPE_F32, 0, false, false));
    suite_check(nx_fields_add(infer_fields, suite_bytes("y"), 1, NX_TYPE_F32, 0, false, false));
    nx_producer *infer_producer = NULL;
    suite_check(nx_session_open_ingestor(infer, suite_bytes(infer_domain), strlen(infer_domain),
                  suite_bytes("feats_in"), 8, infer_fields, 1, 1u << 20,
                  suite_deadline(120000), &infer_producer));
    HOLD(nx_producer, infer_producer);
    nx_schema *infer_schema = NULL;
    suite_check(nx_producer_schema(infer_producer, &infer_schema));
    HOLD(nx_schema, infer_schema);
    nx_batch_builder *infer_builder = NULL;
    suite_check(nx_batch_builder_new(infer_schema, 2, &infer_builder));
    HOLD(nx_batch_builder, infer_builder);
    uint32_t infer_sensors[] = {1, 2};
    float infer_xs[] = {1.0f, 100.0f};
    float infer_ys[] = {10.0f, 1000.0f};
    suite_check(nx_batch_builder_fixed(infer_builder, 0, 0, infer_sensors, sizeof infer_sensors));
    suite_check(nx_batch_builder_fixed(infer_builder, 1, 0, infer_xs, sizeof infer_xs));
    suite_check(nx_batch_builder_fixed(infer_builder, 2, 0, infer_ys, sizeof infer_ys));
    nx_batch *infer_batch = NULL;
    suite_check(nx_batch_builder_finish(infer_builder, &infer_batch));
    HOLD(nx_batch, infer_batch);
    uint64_t infer_sub = suite_submit(infer_producer, infer_batch);
    REQUIRE(nx_submission_outcome_result(suite_rejoin(infer_producer, infer_sub)) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(infer_producer, suite_deadline(120000)));
    suite_drop(infer_producer);
    suite_await_state_rows(infer, "SHOW INFERENCER running STATE state FORMAT JSON;", 2);

    nx_outcome *updated_infer = suite_completed(infer,
        "UPDATE INFERENCER running STATE state SET total = [50.0, 500.0] WHERE branch.sensor = 1;");
    report = NULL;
    suite_check(nx_outcome_state_change(updated_infer, &report));
    HOLD(nx_state_change_report, report);
    nx_state_change_report_entity(report, &kind, &kind_len, &name, &name_len);
    REQUIRE(suite_equal(kind, kind_len, "INFERENCER") && suite_equal(name, name_len, "running"));
    nx_state_change_report_table(report, &name, &name_len);
    REQUIRE(suite_equal(name, name_len, "state"));
    REQUIRE(nx_state_change_report_operation(report) == NX_STATE_CHANGE_UPDATE);
    REQUIRE(suite_changed_rows(report, NX_PARTITION_CHANGE_APPLIED) == 1);
    REQUIRE(suite_state_rows(infer,
        "SHOW INFERENCER running STATE state WHERE max(state.total) > 400.0 AND max(state.total) < 600.0 FORMAT JSON;") == 1);

    nx_outcome *deleted_infer = suite_completed(infer,
        "DELETE INFERENCER running STATE state WHERE branch.sensor = 2;");
    report = NULL;
    suite_check(nx_outcome_state_change(deleted_infer, &report));
    HOLD(nx_state_change_report, report);
    nx_state_change_report_entity(report, &kind, &kind_len, &name, &name_len);
    REQUIRE(suite_equal(kind, kind_len, "INFERENCER") && suite_equal(name, name_len, "running"));
    nx_state_change_report_table(report, &name, &name_len);
    REQUIRE(suite_equal(name, name_len, "state"));
    REQUIRE(nx_state_change_report_operation(report) == NX_STATE_CHANGE_DELETE);
    REQUIRE(suite_changed_rows(report, NX_PARTITION_CHANGE_APPLIED) == 1);
    REQUIRE(suite_state_rows(infer, "SHOW INFERENCER running STATE state FORMAT JSON;") == 1);
}

/* Asks for more replicas than the cluster has servers, which only the statement's own limit ends.
 * Returns whether every partition waited for more servers; one that was still saving when the limit
 * passed waited for that, so the caller asks again. */
static bool suite_sync_waits_for_more_servers(nx_session *owner) {
    size_t mark = suite_mark();
    // ANCHOR: sync_report_cancelled
    nx_outcome *outcome =
        suite_execute(owner, "SYNC IN MEMORY TO 8 REPLICAS CANCEL AFTER 1s;");
    REQUIRE(nx_outcome_disposition(outcome) == NX_DISPOSITION_FAILED);
    nx_sync_report *report = NULL;
    suite_check(nx_outcome_sync_report(outcome, &report));
    HOLD(nx_sync_report, report);
    REQUIRE(nx_sync_report_ending(report) == NX_SYNC_CANCELLED_BY_LIMIT);
    bool servers = true;
    for (size_t index = 0; index < nx_sync_report_partition_count(report); ++index) {
        const uint8_t *kind = NULL, *name = NULL;
        size_t kind_len = 0, name_len = 0, states = 0, nodes = 0;
        nx_partition_sync_outcome ended = NX_PARTITION_SYNC_REACHED;
        uint32_t confirmed = 0, asked = 0, assigned = 0;
        REQUIRE(nx_sync_report_partition(report, index, &kind, &kind_len, &name, &name_len, &ended,
                                         &confirmed, &asked));
        REQUIRE(ended == NX_PARTITION_SYNC_CANCELLED && confirmed < asked);
        nx_sync_wait_kind wait = NX_SYNC_WAIT_NO_OWNER;
        REQUIRE(nx_sync_report_partition_wait(report, index, &wait, &states, &nodes));
        servers = servers && wait == NX_SYNC_WAIT_SERVERS;
        if (wait == NX_SYNC_WAIT_SERVERS) {
            /* A server beside the owner keeps each copy, and the cluster has at most three. */
            REQUIRE(nx_sync_report_partition_wait_assigned(report, index, &assigned));
            REQUIRE(assigned < 3);
        }
    }
    // ANCHOR_END: sync_report_cancelled
    for (size_t index = 0; index < nx_sync_report_partition_count(report); ++index) {
        const uint8_t *name = NULL;
        size_t name_len = 0, states = 0, nodes = 0;
        nx_sync_wait_kind wait = NX_SYNC_WAIT_NO_OWNER;
        REQUIRE(nx_sync_report_partition_wait(report, index, &wait, &states, &nodes));
        nx_ownership_state_component state = NX_OWNERSHIP_STATE_BRANCH_AGGREGATED;
        for (size_t each = 0; each < states; ++each)
            REQUIRE(nx_sync_report_partition_wait_state(report, index, each, &state));
        REQUIRE(!nx_sync_report_partition_wait_state(report, index, states, &state));
        for (size_t each = 0; each < nodes; ++each)
            REQUIRE(nx_sync_report_partition_wait_node(report, index, each, &name, &name_len));
        REQUIRE(!nx_sync_report_partition_wait_node(report, index, nodes, &name, &name_len));
        nx_sync_failure failure = NX_SYNC_FAILURE_OWNER_LOST;
        REQUIRE(!nx_sync_report_partition_failure(report, index, &failure));
    }
    uint32_t replicas = 0;
    uint64_t nanos = 0;
    REQUIRE(nx_sync_report_level(report) == NX_SYNC_LEVEL_IN_MEMORY_TO_REPLICAS);
    REQUIRE(nx_sync_report_level_replicas(report, &replicas) && replicas == 8);
    REQUIRE(nx_sync_report_cancel_after(report, &nanos) && nanos == 1000000000u);
    REQUIRE(nx_sync_report_partition_count(report) == 3);
    suite_cleanup_to(mark);
    return servers;
}

static void test_sync_report_says_how_far_each_partition_came(void) {
    char domain[256];
    int length = snprintf(domain, sizeof domain, "%s_c_sync", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(length > 0 && (size_t)length < sizeof domain);
    char create[320];
    length = snprintf(create, sizeof create, "CREATE UNPACED DOMAIN %s;", domain);
    REQUIRE(length > 0 && (size_t)length < sizeof create);
    nx_session *session = suite_connect(NULL, NULL);
    suite_completed(session, create);
    nx_session *owner = suite_connect(NULL, domain);
    suite_completed(owner, "START;");
    suite_completed(owner, "CREATE SCHEMA c_receipt ( id U32 );");
    suite_completed(owner, "CREATE RELAY c_receipts SCHEMA c_receipt UNPARAMETRIZED;");
    suite_completed(owner,
        "CREATE CLIENT CONSUMER EMITTER c_receipts_out FROM c_receipts TO SCHEMA c_receipt "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s "
        "INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;");
    nx_producer *producer = suite_rows_held_by_a_reorderer(owner, domain);
    // ANCHOR: sync_report
    nx_outcome *outcome = suite_completed(owner, "SYNC DURABLE TO OWNER;");
    nx_sync_report *report = NULL;
    suite_check(nx_outcome_sync_report(outcome, &report));
    HOLD(nx_sync_report, report);
    suite_drop(outcome); /* The report is independent of its outcome. */
    const uint8_t *text = NULL, *kind = NULL;
    size_t text_len = 0, kind_len = 0;
    nx_sync_report_domain(report, &text, &text_len);
    REQUIRE(suite_equal(text, text_len, domain));
    REQUIRE(nx_sync_report_level(report) == NX_SYNC_LEVEL_DURABLE_TO_OWNER);
    REQUIRE(nx_sync_report_ending(report) == NX_SYNC_REACHED);
    const char *entities[][2] = {
        {"EMITTER", "c_receipts_out"}, {"INGESTOR", "c_readings_in"}, {"REORDERER", "c_held"}};
    REQUIRE(nx_sync_report_partition_count(report) == 3);
    for (size_t index = 0; index < 3; ++index) {
        nx_partition_sync_outcome ended = NX_PARTITION_SYNC_FAILED;
        uint32_t confirmed = 0, asked = 1;
        REQUIRE(nx_sync_report_partition(report, index, &kind, &kind_len, &text, &text_len, &ended,
                                         &confirmed, &asked));
        REQUIRE(suite_equal(kind, kind_len, entities[index][0]));
        REQUIRE(suite_equal(text, text_len, entities[index][1]));
        REQUIRE(ended == NX_PARTITION_SYNC_REACHED && asked == 0);
        REQUIRE(nx_sync_report_partition_owner(report, index, &text, &text_len) && text_len > 0);
    }
    /* What an emitter has not sent yet has no saved form, so no SYNC covers it. */
    size_t states = 0;
    REQUIRE(nx_sync_report_unsaved_count(report) == 1);
    REQUIRE(nx_sync_report_unsaved(report, 0, &kind, &kind_len, &text, &text_len, &states));
    REQUIRE(suite_equal(kind, kind_len, "EMITTER"));
    REQUIRE(suite_equal(text, text_len, "c_receipts_out"));
    nx_ownership_state_component state = NX_OWNERSHIP_STATE_BRANCH_AGGREGATED;
    REQUIRE(states == 1 && nx_sync_report_unsaved_state(report, 0, 0, &state));
    REQUIRE(state == NX_OWNERSHIP_STATE_EMITTER_UNCOMMITTED_RECORDS);
    // ANCHOR_END: sync_report
    uint32_t replicas = 0;
    uint64_t number = 0;
    REQUIRE(!nx_sync_report_level_replicas(report, &replicas));
    REQUIRE(!nx_sync_report_cancel_after(report, &number));
    nx_unit_kind unit = NX_UNIT_PARTITION;
    REQUIRE(nx_sync_report_partition_unit(report, 0, &unit, &number) && unit == NX_UNIT_SINGLE);
    nx_sync_wait_kind wait = NX_SYNC_WAIT_NO_OWNER;
    size_t nodes = 0;
    REQUIRE(!nx_sync_report_partition_wait(report, 0, &wait, &states, &nodes));
    REQUIRE(!nx_sync_report_partition_wait_assigned(report, 0, &replicas));
    REQUIRE(!nx_sync_report_partition_owner(report, 3, &text, &text_len));
    REQUIRE(!nx_sync_report_unsaved_state(report, 0, 1, &state));
    REQUIRE(!nx_sync_report_unsaved(report, 1, &kind, &kind_len, &text, &text_len, &states));
    suite_drop(report);
    suite_completed(owner, "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 8;");
    bool servers = false;
    for (int attempt = 0; attempt < 60 && !servers; ++attempt)
        servers = suite_sync_waits_for_more_servers(owner);
    suite_completed(owner, "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;");
    suite_require(servers, "every partition waited for more servers within 60 statements");
    nx_sync_report *no_sync = NULL;
    suite_kind(nx_outcome_sync_report(suite_completed(owner, "STOP;"), &no_sync),
               NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(no_sync == NULL);
    suite_drop(producer);
}

static void test_inspection_retains_typed_state_after_its_outcome_is_released(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_outcome *created = suite_completed(session,
        "CREATE RELAY c_state SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;");
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_state_in FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO c_state INHERIT ALL UNPARAMETRIZED "
        "FLUSH IMMEDIATE;");
    nx_producer *producer = suite_producer(session, "c_state_in");
    uint64_t submission = suite_submit(producer, suite_build(producer, 1901));
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    const char *show = "SHOW RELAY c_state MATERIALIZED STATE record WHERE state.id = 1901 LIMIT 10 FORMAT JSON;";
    suite_await_state_rows(session, show, 1);
    // ANCHOR: inspection
    {
        nx_outcome *license_outcome = suite_completed(session, "DESCRIBE LICENSE;");
        nx_inspection *license_inspection = NULL;
        suite_check(nx_outcome_inspection(license_outcome, &license_inspection));
        HOLD(nx_inspection, license_inspection);
        suite_drop(license_outcome);
        uint64_t license_branches = 0, license_rows = 0, license_bytes = 0;
        REQUIRE(nx_inspection_counts(license_inspection, &license_branches, &license_rows, &license_bytes));
        REQUIRE(license_branches == 0 && license_rows == 7 && license_bytes > 0);
        uint64_t license_private_bytes = 0, license_shared_bytes = 0;
        REQUIRE(!nx_inspection_state_memory(license_inspection, &license_private_bytes, &license_shared_bytes));
        nx_schema *license_facts = NULL; /* the `summary` section's columns, one per fact */
        suite_check(nx_inspection_schema(license_inspection, 0, 0, &license_facts));
        HOLD(nx_schema, license_facts);
        const uint8_t *fact = NULL;
        size_t fact_len = 0;
        nx_type fact_type = NX_TYPE_STRING;
        bool fact_nullable = true, fact_sensitive = true;
        suite_check(nx_schema_field(license_facts, NX_PART_ROWS, 6, &fact, &fact_len, &fact_type,
                                    &fact_nullable, &fact_sensitive));
        REQUIRE(suite_equal(fact, fact_len, "licensing_time") && fact_type == NX_TYPE_DATETIME);
        REQUIRE(!fact_nullable && !fact_sensitive);
        suite_drop(license_facts);
        const uint8_t *license_frame = NULL;
        size_t license_frame_len = 0;
        suite_check(nx_inspection_row_frame(license_inspection, 0, 0, 0, &license_frame, &license_frame_len));
        REQUIRE(license_frame_len > 8 && memcmp(license_frame + 4, "NXRB", 4) == 0);
        nx_schema *transition_facts = NULL; /* an empty section keeps its columns */
        suite_check(nx_inspection_schema(license_inspection, 0, 2, &transition_facts));
        HOLD(nx_schema, transition_facts);
        suite_check(nx_schema_field(transition_facts, NX_PART_ROWS, 10, &fact, &fact_len, &fact_type,
                                    &fact_nullable, &fact_sensitive));
        REQUIRE(suite_equal(fact, fact_len, "acknowledged") && fact_type == NX_TYPE_BOOL);
        suite_drop(transition_facts);
        const uint8_t *license_json = NULL;
        size_t license_json_len = 0;
        nx_inspection_json(license_inspection, &license_json, &license_json_len);
        REQUIRE(suite_contains(license_json, license_json_len, "\"cluster_license\""));
        suite_drop(license_inspection);
    }
    nx_outcome *outcome = suite_completed(session, show);
    nx_inspection *inspection = NULL;
    suite_check(nx_outcome_inspection(outcome, &inspection));
    HOLD(nx_inspection, inspection);
    suite_drop(outcome); /* The inspection keeps what it read after its outcome is released. */
    const uint8_t *table_name = NULL;
    size_t table_name_len = 0, column_count = 0, frame_count = 0;
    uint64_t rows = 0;
    REQUIRE(nx_inspection_table(inspection, &table_name, &table_name_len, &rows, &column_count, &frame_count));
    REQUIRE(suite_equal(table_name, table_name_len, "record") && rows == 1 && column_count == 13 && frame_count == 1);
    const uint8_t *continuation = NULL;
    size_t continuation_len = 0;
    REQUIRE(!nx_inspection_continuation(inspection, &continuation, &continuation_len));
    nx_inspection_column_scope scope = NX_INSPECTION_COLUMN_PARTITION;
    const uint8_t *col_name = NULL;
    size_t col_name_len = 0;
    suite_check(nx_inspection_table_column(inspection, 0, &scope, &col_name, &col_name_len));
    REQUIRE(scope == NX_INSPECTION_COLUMN_STATE && suite_equal(col_name, col_name_len, "id"));
    const uint8_t *json = NULL;
    size_t json_len = 0;
    nx_inspection_json(inspection, &json, &json_len);
    REQUIRE(json_len > 0 && json[0] == '{' && suite_contains(json, json_len, "\"c_state\""));
    nx_schema *schema = NULL;
    suite_check(nx_inspection_table_schema(inspection, &schema));
    HOLD(nx_schema, schema);
    const uint8_t *frame = NULL;
    size_t frame_len = 0;
    suite_check(nx_inspection_table_row_frame(inspection, 0, &frame, &frame_len));
    REQUIRE(frame_len > 8 && memcmp(frame + 4, "NXRB", 4) == 0); /* a verified Row batch */
    // ANCHOR_END: inspection
    suite_kind(nx_inspection_table_row_frame(inspection, 1, &frame, &frame_len),
               NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_inspection_table_column(inspection, 13, &scope, &col_name, &col_name_len),
               NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(nx_inspection_table_branch_failure_count(inspection) == 0);
    const uint8_t *failure_fp = NULL;
    size_t failure_fp_len = 0;
    nx_inspection_branch_failure_reason failure_reason = NX_INSPECTION_BRANCH_FAILURE_TRAP;
    const uint8_t *failure_detail = NULL;
    size_t failure_detail_len = 0;
    suite_kind(nx_inspection_table_branch_failure(inspection, 0, &failure_fp, &failure_fp_len,
                   &failure_reason, &failure_detail, &failure_detail_len),
               NX_ERROR_INVALID_ARGUMENT);
    suite_drop(inspection);
    size_t fields = 0;
    suite_check(nx_schema_field_count(schema, NX_PART_ROWS, &fields)); /* owned past the inspection */
    REQUIRE(fields == 13); /* suite_row's eleven fields, then the low and high ingestion watermarks */

    nx_outcome *refused = suite_execute(session, "SHOW RELAY c_state MATERIALIZED STATE missing FORMAT JSON;");
    REQUIRE(nx_outcome_disposition(refused) == NX_DISPOSITION_FAILED);
    nx_inspection *rejection = NULL;
    suite_check(nx_outcome_inspection(refused, &rejection));
    HOLD(nx_inspection, rejection);
    uint64_t branches = 0, bytes = 0, private_bytes = 0, shared_input_bytes = 0;
    REQUIRE(!nx_inspection_table(rejection, &table_name, &table_name_len, &rows, &column_count, &frame_count));
    REQUIRE(!nx_inspection_counts(rejection, &branches, &rows, &bytes));
    REQUIRE(!nx_inspection_state_memory(rejection, &private_bytes, &shared_input_bytes));
    const uint8_t *detail = NULL;
    size_t detail_len = 0;
    REQUIRE(nx_inspection_rejection_detail(rejection, &detail, &detail_len));
    REQUIRE(suite_contains(detail, detail_len, "record"));
    nx_schema *absent = NULL;
    suite_kind(nx_inspection_table_schema(rejection, &absent), NX_ERROR_INVALID_ARGUMENT);
    suite_kind(nx_inspection_schema(rejection, 0, 0, &absent), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(absent == NULL);
    nx_inspection *none = NULL;
    suite_kind(nx_outcome_inspection(created, &none), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(none == NULL);
}

static void test_b7_subscription_gap_end_and_variant_accessors(void) {
    nx_session *publishing = suite_connect(NULL, NULL);
    struct suite_peer *peer = NULL;
    nx_session *watching = suite_through(&peer, NULL);
    suite_subscribe(watching, "c_gap");
    suite_publish(publishing, 701);
    nx_event *before = suite_rows(watching);
    const uint8_t *name = NULL;
    size_t name_len = 0;
    uint64_t generation = 0;
    nx_event_subscription(before, &name, &name_len, &generation);
    REQUIRE(suite_equal(name, name_len, "c_gap") && generation > 0);
    nx_restoration_cause cause = NX_RESTORATION_FAILED;
    nx_restoration_wait wait = NX_RESTORATION_WAIT_ANNOUNCEMENT;
    uint64_t retry_after = 0;
    suite_kind(nx_event_restoration_cause(before, &cause), NX_ERROR_TYPE);
    suite_kind(nx_event_restoration_message(before, &name, &name_len), NX_ERROR_TYPE);
    suite_kind(nx_event_restoration_wait(before, &wait), NX_ERROR_TYPE);
    suite_kind(nx_event_restoration_retry_after(before, &retry_after), NX_ERROR_TYPE);
    nx_end_reason ended = NX_END_RELAY_CHANGED;
    suite_kind(nx_event_end_reason(before, &ended), NX_ERROR_TYPE);
    // ANCHOR: subscription_gap
    suite_peer_cut(peer, true);
    nx_event *gap = NULL;
    suite_check(nx_session_next_event(watching, suite_deadline(120000), &gap));
    HOLD(nx_event, gap);
    REQUIRE(nx_event_kind_of(gap) == NX_EVENT_INTERRUPTED);
    nx_event_subscription(gap, &name, &name_len, &generation);
    REQUIRE(suite_equal(name, name_len, "c_gap"));
    suite_peer_cut(peer, false);
    // ANCHOR_END: subscription_gap
    /* A restored subscription is witnessed by its rows, not by a leader-routed command. */
    bool restored = false;
    for (size_t attempt = 0; attempt < 24 && !restored; ++attempt) {
        size_t mark = suite_mark();
        suite_publish(publishing, 703);
        nx_event *event = NULL;
        nx_error *error = nx_session_next_event(watching, suite_deadline(5000), &event);
        if (error == NULL) {
            HOLD(nx_event, event);
            REQUIRE(nx_event_kind_of(event) == NX_EVENT_ROWS);
            uint32_t ids[2];
            suite_check(nx_event_column_fixed(event, NX_PART_ROWS, 0, ids, sizeof ids));
            REQUIRE(ids[0] == 703 && ids[1] == 704);
            restored = true;
        } else {
            suite_kind(error, NX_ERROR_DEADLINE);
        }
        suite_cleanup_to(mark);
    }
    REQUIRE(restored);
    suite_completed(watching, "DELETE SUBSCRIPTION c_gap;");
    suite_completed(watching, "CREATE SCHEMA c_ending_schema ( value I64 );");
    suite_completed(watching, "CREATE RELAY c_ending SCHEMA c_ending_schema UNPARAMETRIZED;");
    suite_completed(watching, "CREATE SUBSCRIPTION c_ended TO c_ending;");
    suite_completed(watching, "DROP RELAY c_ending;");
    nx_event *last = NULL;
    suite_check(nx_session_next_event(watching, suite_deadline(120000), &last));
    HOLD(nx_event, last);
    REQUIRE(nx_event_kind_of(last) == NX_EVENT_ENDED);
    suite_check(nx_event_end_reason(last, &ended));
    REQUIRE(ended == NX_END_RELAY_REMOVED);
}

static void test_b7_refused_subscription_restoration_reports_its_cause_and_recovers(void) {
    nx_session *publishing = suite_connect(NULL, NULL);
    struct suite_peer *peer = NULL;
    nx_session *watching = suite_through(&peer, NULL);
    suite_subscribe(watching, "c_refused");
    suite_peer_cut(peer, true);
    suite_refusal_armed = true; /* Main clears even when an assertion aborts this case. */
    REQUIRE(suite_action_confirmed("refuse-next-subscription-opening"));
    suite_peer_cut(peer, false);
    nx_event *event = NULL;
    suite_check(nx_session_next_event(watching, suite_deadline(120000), &event));
    HOLD(nx_event, event);
    REQUIRE(nx_event_kind_of(event) == NX_EVENT_INTERRUPTED);
    // ANCHOR: restoration_failed
    suite_check(nx_session_next_event(watching, suite_deadline(120000), &event));
    HOLD(nx_event, event);
    REQUIRE(nx_event_kind_of(event) == NX_EVENT_RESTORATION_FAILED);
    nx_restoration_cause cause = NX_RESTORATION_FAILED;
    nx_restoration_wait wait = NX_RESTORATION_WAIT_ANNOUNCEMENT;
    const uint8_t *message = NULL, *name = NULL;
    size_t message_len = 0, name_len = 0;
    uint64_t retry_after = 0, generation = 0;
    suite_check(nx_event_restoration_cause(event, &cause));
    suite_check(nx_event_restoration_message(event, &message, &message_len));
    REQUIRE(cause == NX_RESTORATION_UNAVAILABLE && message != NULL && message_len > 0);
    /* Nothing announces this refusal's end, so the library sends the opening again after a
       declared retry; any other wait ends at its event and has no length. */
    suite_check(nx_event_restoration_wait(event, &wait));
    REQUIRE(wait == NX_RESTORATION_WAIT_RETRY);
    suite_check(nx_event_restoration_retry_after(event, &retry_after));
    REQUIRE(retry_after > 0);
    nx_event_subscription(event, &name, &name_len, &generation);
    REQUIRE(suite_equal(name, name_len, "c_refused") && generation > 0);
    // ANCHOR_END: restoration_failed
    bool restored = false;
    for (size_t attempt = 0; attempt < 24 && !restored; ++attempt) {
        size_t mark = suite_mark();
        suite_publish(publishing, 711);
        nx_event *next = NULL;
        nx_error *error = nx_session_next_event(watching, suite_deadline(5000), &next);
        if (error != NULL) {
            suite_kind(error, NX_ERROR_DEADLINE);
        } else {
            HOLD(nx_event, next);
            if (nx_event_kind_of(next) == NX_EVENT_RESTORATION_FAILED) {
                suite_check(nx_event_restoration_cause(next, &cause));
                REQUIRE(cause == NX_RESTORATION_UNAVAILABLE);
            } else {
                REQUIRE(nx_event_kind_of(next) == NX_EVENT_ROWS);
                uint32_t ids[2];
                suite_check(nx_event_column_fixed(next, NX_PART_ROWS, 0, ids, sizeof ids));
                REQUIRE(ids[0] == 711 && ids[1] == 712);
                uint64_t next_generation = 0;
                nx_event_subscription(next, &name, &name_len, &next_generation);
                REQUIRE(suite_equal(name, name_len, "c_refused") && next_generation == generation);
                restored = true;
            }
        }
        suite_cleanup_to(mark);
    }
    REQUIRE(restored);
    REQUIRE(suite_clear_refusals());
    suite_completed(watching, "DELETE SUBSCRIPTION c_refused;");
}

static void test_b8_backup_recovers_under_its_execution_reference(void) {
    nx_session *session = suite_connect(NULL, NULL);
    char query[2048], path[1024];
    int length = snprintf(path, sizeof path, "%s/c-backup.nvxb", suite_env("NERVIX_SUITE_BACKUP_DIRECTORY"));
    REQUIRE(length > 0 && (size_t)length < sizeof path && strchr(path, '\'') == NULL);
    length = snprintf(query, sizeof query, "BACKUP DOMAIN %s TO '%s';", suite_env("NERVIX_PROBE_DOMAIN"), path);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    nx_execution *execution = suite_prepare(session, query);
    nx_cancel *cancel = nx_cancel_new();
    HOLD(nx_cancel, cancel);
    nx_cancel_trigger(cancel);
    nx_outcome *outcome = NULL;
    nx_error *error = suite_kind(nx_session_execute(session, execution, cancel, &outcome), NX_ERROR_CANCELLED);
    const uint8_t *reference = NULL;
    size_t reference_len = 0;
    REQUIRE(nx_error_execution_reference(error, &reference, &reference_len));
    // ANCHOR: backup
    suite_check(nx_session_execute(session, execution, suite_deadline(120000), &outcome));
    HOLD(nx_outcome, outcome);
    REQUIRE(nx_outcome_disposition(outcome) == NX_DISPOSITION_COMPLETED);
    uint64_t bytes = 0;
    const uint8_t *digest = NULL;
    size_t digest_len = 0;
    REQUIRE(nx_outcome_backup(outcome, &bytes, &digest, &digest_len));
    struct stat archive;
    REQUIRE(stat(path, &archive) == 0 && archive.st_size > 0);
    REQUIRE(bytes == (uint64_t)archive.st_size && digest_len == 32 && digest != NULL);
    // ANCHOR_END: backup
}

static void test_b9_refused_clock_restoration_reports_its_cause_and_recovers(void) {
    struct suite_peer *peer = NULL;
    nx_session *following = suite_through(&peer, NULL);
    nx_cancel *cancel = suite_deadline(120000);
    suite_completed(following, "ATTACH DOMAIN CLOCK;");
    const char *clock_domain = suite_env("NERVIX_PROBE_DOMAIN");
    nx_domain_clock *initial = NULL;
    suite_check(nx_session_domain_clock(following, suite_bytes(clock_domain), strlen(clock_domain), &initial));
    HOLD(nx_domain_clock, initial);
    nx_clock_state state = nx_domain_clock_state(initial);
    REQUIRE(state == NX_CLOCK_UNPACED);
    uint64_t generation = nx_domain_clock_generation(initial);
    suite_drop(initial);
    nx_clock_event *event = NULL;
    suite_peer_cut(peer, true);
    suite_clock_refusal_armed = true; /* Main clears unused refusals after any assertion. */
    REQUIRE(suite_action_confirmed("refuse-next-clock-attachment"));
    suite_peer_cut(peer, false);
    // ANCHOR: clock_restoration_failed
    suite_check(nx_session_next_clock_event(following, cancel, &event));
    HOLD(nx_clock_event, event);
    REQUIRE(nx_clock_event_kind_of(event) == NX_CLOCK_EVENT_INTERRUPTED);
    suite_drop(event);
    suite_check(nx_session_next_clock_event(following, cancel, &event));
    HOLD(nx_clock_event, event);
    REQUIRE(nx_clock_event_kind_of(event) == NX_CLOCK_EVENT_RESTORATION_FAILED);
    nx_restoration_cause cause = NX_RESTORATION_FAILED;
    nx_restoration_wait wait = NX_RESTORATION_WAIT_RETRY;
    const uint8_t *message = NULL, *domain = NULL;
    size_t message_len = 0, domain_len = 0;
    uint64_t retry_after = 0;
    suite_check(nx_clock_event_restoration_cause(event, &cause));
    suite_check(nx_clock_event_restoration_message(event, &message, &message_len));
    suite_check(nx_clock_event_restoration_wait(event, &wait));
    nx_clock_event_domain(event, &domain, &domain_len);
    REQUIRE(suite_equal(domain, domain_len, suite_env("NERVIX_PROBE_DOMAIN")));
    REQUIRE(cause == NX_RESTORATION_IN_TRANSACTION);
    REQUIRE(message != NULL && message_len > 0);
    /* A transaction's refusal waits for the transaction to end, which no timer measures. */
    REQUIRE(wait == NX_RESTORATION_WAIT_TRANSACTION_END);
    suite_kind(nx_clock_event_restoration_retry_after(event, &retry_after), NX_ERROR_TYPE);
    suite_drop(event);
    /* The library keeps the attachment desired and attaches it again once the session holds no
       transaction, which this session never opened. */
    bool restored = false;
    while (!restored) {
        suite_check(nx_session_next_clock_event(following, cancel, &event));
        HOLD(nx_clock_event, event);
        nx_clock_event_domain(event, &domain, &domain_len);
        REQUIRE(suite_equal(domain, domain_len, suite_env("NERVIX_PROBE_DOMAIN")));
        if (nx_clock_event_kind_of(event) == NX_CLOCK_EVENT_STATE) {
            uint64_t actual = 0;
            suite_check(nx_clock_event_state(event, &state));
            suite_check(nx_clock_event_generation(event, &actual));
            REQUIRE(state == NX_CLOCK_UNPACED && actual == generation);
            restored = true;
        } else {
            REQUIRE(nx_clock_event_kind_of(event) == NX_CLOCK_EVENT_RESTORATION_FAILED);
            suite_check(nx_clock_event_restoration_cause(event, &cause));
            REQUIRE(cause == NX_RESTORATION_IN_TRANSACTION);
            suite_check(nx_clock_event_restoration_wait(event, &wait));
            REQUIRE(wait == NX_RESTORATION_WAIT_TRANSACTION_END);
        }
        suite_drop(event);
    }
    // ANCHOR_END: clock_restoration_failed
    suite_completed(following, "DETACH DOMAIN CLOCK;");
}

static void test_b10_restore_streams_the_archive_and_reports_its_steps(void) {
    nx_session *session = suite_connect(NULL, NULL);
    char query[2048], path[1024];
    int length = snprintf(path, sizeof path, "%s/c-restore.nvxb", suite_env("NERVIX_SUITE_BACKUP_DIRECTORY"));
    REQUIRE(length > 0 && (size_t)length < sizeof path && strchr(path, '\'') == NULL);
    length = snprintf(query, sizeof query, "BACKUP DOMAIN %s TO '%s';", suite_env("NERVIX_PROBE_DOMAIN"), path);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    suite_completed(session, query);
    length = snprintf(query, sizeof query, "RESTORE DOMAIN %s AS c_restored FROM '%s' DRY RUN;",
                        suite_env("NERVIX_PROBE_DOMAIN"), path);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    nx_outcome *planned = suite_completed(session, query);
    bool dry_run = false, failed = true;
    uint64_t domains = 0, resources = 0, models = 0;
    REQUIRE(nx_outcome_restore(planned, &dry_run, &domains, &resources, &models, &failed));
    REQUIRE(dry_run && !failed && domains == 1 && resources == 0 && models > 0);
    length = snprintf(query, sizeof query, "RESTORE DOMAIN %s AS c_restored FROM '%s';",
                        suite_env("NERVIX_PROBE_DOMAIN"), path);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    // ANCHOR: restore
    nx_execution *execution = suite_prepare(session, query);
    nx_cancel *cancel = nx_cancel_new();
    HOLD(nx_cancel, cancel);
    nx_cancel_trigger(cancel);
    nx_outcome *restored = NULL;
    suite_kind(nx_session_execute(session, execution, cancel, &restored), NX_ERROR_CANCELLED);
    suite_check(nx_session_execute(session, execution, suite_deadline(120000), &restored));
    HOLD(nx_outcome, restored);
    REQUIRE(nx_outcome_disposition(restored) == NX_DISPOSITION_COMPLETED);
    REQUIRE(nx_outcome_restore(restored, &dry_run, &domains, &resources, &models, &failed));
    REQUIRE(!dry_run && !failed && domains == 1 && resources == 0 && models > 0);
    // ANCHOR_END: restore
}

static nx_session *suite_paced(nx_session *administration, const char *domain) {
    char query[256];
    int length = snprintf(query, sizeof query, "CREATE PACED DOMAIN %s WITH PERIOD 100ms SKEW 10ms;", domain);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    suite_completed(administration, query);
    nx_session *session = suite_connect(suite_env("NERVIX_SUITE_LEADER_GRPC_URI"), domain);
    suite_completed(session, "START AT '2030-01-01T00:00:00Z' TIME RATE 2.0;");
    return session;
}

static nx_clock_event *suite_tick(nx_session *session, uint64_t generation) {
    for (size_t attempt = 0; attempt < 64; ++attempt) {
        nx_clock_event *event = NULL;
        suite_check(nx_session_next_clock_event(session, suite_deadline(120000), &event));
        HOLD(nx_clock_event, event);
        nx_clock_event_kind kind = nx_clock_event_kind_of(event);
        REQUIRE(kind == NX_CLOCK_EVENT_STATE || kind == NX_CLOCK_EVENT_TICK);
        uint64_t actual = 0;
        suite_check(nx_clock_event_generation(event, &actual));
        if (kind == NX_CLOCK_EVENT_TICK && actual == generation) return event;
        suite_drop(event);
    }
    REQUIRE(false);
    return NULL;
}

static void test_b9_clock_events_retain_release_and_restore_after_a_gap(void) {
    nx_session *administration = suite_connect(NULL, NULL);
    suite_paced(administration, "c_clock_events");
    struct suite_peer *peer = NULL;
    nx_session *session = suite_through(&peer, "c_clock_events");
    suite_completed(session, "ATTACH DOMAIN CLOCK;");
    nx_clock_event *event = suite_tick(session, 1);
    // ANCHOR: clock_events
    uint64_t id = 0;
    int64_t boundary = 0, authority = 0, serving = 0;
    suite_check(nx_clock_event_tick(event, &id, &boundary, &authority, &serving));
    REQUIRE(id > 0 && boundary == INT64_C(1893456000000000000) + (int64_t)(id - 1) * 100000000);
    REQUIRE(authority > 0 && serving >= INT64_C(1893456000000000000));
    const uint8_t *domain = NULL;
    size_t length = 0;
    nx_clock_event_domain(event, &domain, &length);
    REQUIRE(suite_equal(domain, length, "c_clock_events"));
    nx_clock_event *held = nx_clock_event_retain(event);
    HOLD(nx_clock_event, held);
    suite_drop(event);
    suite_cross_thread(held, suite_release_nx_clock_event);
    // ANCHOR_END: clock_events
    event = suite_tick(session, 1);
    nx_clock_state state = NX_CLOCK_STOPPED;
    nx_clock_end_reason ending = NX_CLOCK_END_DOMAIN_REMOVED;
    nx_restoration_cause cause = NX_RESTORATION_FAILED;
    nx_restoration_wait waiting = NX_RESTORATION_WAIT_RETRY;
    uint64_t wait = 0;
    suite_kind(nx_clock_event_state(event, &state), NX_ERROR_TYPE);
    suite_kind(nx_clock_event_paced(event, NULL, NULL, NULL, NULL, NULL), NX_ERROR_TYPE);
    suite_kind(nx_clock_event_end_reason(event, &ending), NX_ERROR_TYPE);
    suite_kind(nx_clock_event_restoration_cause(event, &cause), NX_ERROR_TYPE);
    suite_kind(nx_clock_event_restoration_message(event, &domain, &length), NX_ERROR_TYPE);
    suite_kind(nx_clock_event_restoration_wait(event, &waiting), NX_ERROR_TYPE);
    suite_kind(nx_clock_event_restoration_retry_after(event, &wait), NX_ERROR_TYPE);
    suite_peer_cut(peer, true);
    bool interrupted = false;
    for (size_t attempt = 0; attempt < 64 && !interrupted; ++attempt) {
        nx_clock_event *next = NULL;
        suite_check(nx_session_next_clock_event(session, suite_deadline(120000), &next));
        HOLD(nx_clock_event, next);
        interrupted = nx_clock_event_kind_of(next) == NX_CLOCK_EVENT_INTERRUPTED;
        suite_drop(next);
    }
    REQUIRE(interrupted);
    suite_peer_cut(peer, false);
    bool restored = false;
    for (size_t attempt = 0; attempt < 64 && !restored; ++attempt) {
        nx_clock_event *next = NULL;
        suite_check(nx_session_next_clock_event(session, suite_deadline(120000), &next));
        HOLD(nx_clock_event, next);
        if (nx_clock_event_kind_of(next) == NX_CLOCK_EVENT_STATE) {
            suite_check(nx_clock_event_state(next, &state));
            restored = state == NX_CLOCK_PACED;
        }
        suite_drop(next);
    }
    REQUIRE(restored);
    suite_tick(session, 1);
    suite_completed(session, "DETACH DOMAIN CLOCK;");
}

static void test_b11_read_the_attached_clock_before_ticks_and_project_it(void) {
    nx_session *administration = suite_connect(NULL, NULL);
    nx_session *session = suite_paced(administration, "c_clock_reads");
    nx_domain_clock *clock = NULL;
    suite_check(nx_session_domain_clock(session, suite_bytes("c_clock_reads"), 13, &clock));
    REQUIRE(clock == NULL);
    // ANCHOR: clock_read
    suite_completed(session, "ATTACH DOMAIN CLOCK;");
    suite_check(nx_session_domain_clock(session, suite_bytes("c_clock_reads"), 13, &clock));
    HOLD(nx_domain_clock, clock);
    REQUIRE(nx_domain_clock_state(clock) == NX_CLOCK_PACED);
    REQUIRE(nx_domain_clock_generation(clock) == 1);
    uint64_t period = 0, skew = 0;
    int64_t origin = 0, anchor = 0;
    double rate = 0;
    suite_check(nx_domain_clock_paced(clock, &period, &skew, &origin, &anchor, &rate));
    REQUIRE(period == 100000000 && skew == 10000000 && rate == 2.0);
    REQUIRE(origin == INT64_C(1893456000000000000));
    // ANCHOR_END: clock_read
    const uint8_t *domain = NULL;
    size_t length = 0;
    nx_domain_clock_domain(clock, &domain, &length);
    REQUIRE(suite_equal(domain, length, "c_clock_reads"));
    // ANCHOR: clock_project
    int64_t logical = 0, earliest = 0, latest = 0;
    uint64_t wait = 0;
    bool has_window = false, admitted = false;
    suite_check(nx_domain_clock_logical_time_at(clock, anchor, &logical));
    REQUIRE(logical == origin);
    suite_check(nx_domain_clock_wall_duration_until(clock, anchor, origin + (int64_t)period, &wait));
    REQUIRE(wait == period / 2);
    suite_check(nx_domain_clock_admission_window(clock, anchor, &has_window, &earliest, &latest));
    REQUIRE(has_window && earliest == origin && latest == origin);
    suite_check(nx_domain_clock_admits(clock, anchor, origin + (int64_t)skew, &admitted));
    REQUIRE(admitted);
    suite_check(nx_domain_clock_admits(clock, anchor, origin + (int64_t)skew + 1, &admitted));
    REQUIRE(!admitted);
    // ANCHOR_END: clock_project
    uint64_t id = 0;
    int64_t boundary = 0, authority = 0, serving = 0;
    if (nx_domain_clock_tick(clock, &id, &boundary, &authority, &serving)) {
        REQUIRE(id > 0 && authority > 0 && serving >= origin);
    }
    suite_completed(session, "STOP;");
    suite_completed(session, "START AT '2031-01-01T00:00:00Z' TIME RATE 4.0;");
    REQUIRE(nx_domain_clock_generation(clock) == 1); /* This is an immutable read. */
    bool changed = false;
    for (size_t attempt = 0; attempt < 64 && !changed; ++attempt) {
        nx_clock_event *event = NULL;
        suite_check(nx_session_next_clock_event(session, suite_deadline(120000), &event));
        HOLD(nx_clock_event, event);
        if (nx_clock_event_kind_of(event) == NX_CLOCK_EVENT_STATE) {
            uint64_t generation = 0;
            nx_clock_state state = NX_CLOCK_STOPPED;
            suite_check(nx_clock_event_generation(event, &generation));
            suite_check(nx_clock_event_state(event, &state));
            if (generation == 2 && state == NX_CLOCK_PACED) {
                suite_check(nx_clock_event_paced(event, &period, &skew, &origin, &anchor, &rate));
                REQUIRE(origin == INT64_C(1924992000000000000) && rate == 4.0);
                changed = true;
            }
        }
        suite_drop(event);
    }
    REQUIRE(changed);
    suite_completed(session, "DETACH DOMAIN CLOCK;");
    nx_domain_clock *none = NULL;
    suite_check(nx_session_domain_clock(session, suite_bytes("c_clock_reads"), 13, &none));
    REQUIRE(none == NULL);
    nx_domain_clock *held = nx_domain_clock_retain(clock);
    HOLD(nx_domain_clock, held);
    suite_drop(clock);
    suite_drop(session);
    REQUIRE(nx_domain_clock_state(held) == NX_CLOCK_PACED);
    suite_cross_thread(held, suite_release_nx_domain_clock);
}

/* Creates `<prefix>_in`, whose rows reach junction `<prefix>_scorer`, which fails every row it
 * reads: its division always divides by zero, an error of class evaluation that its route's
 * reports as a runtime notice to every session of every node. */
static void suite_failing_junction(nx_session *session, const char *prefix) {
    char query[640];
    int length = snprintf(query, sizeof query,
        "CREATE RELAY %s_readings SCHEMA suite_row UNPARAMETRIZED;", prefix);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    suite_completed(session, query);
    length = snprintf(query, sizeof query,
        "CREATE RELAY %s_ratios SCHEMA suite_row UNPARAMETRIZED;", prefix);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    suite_completed(session, query);
    length = snprintf(query, sizeof query,
        "CREATE CLIENT PRODUCER INGESTOR %s_in FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO %s_readings INHERIT ALL UNPARAMETRIZED "
        "FLUSH IMMEDIATE;", prefix, prefix);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    suite_completed(session, query);
    length = snprintf(query, sizeof query,
        "CREATE JUNCTION %s_scorer FROM %s_readings UNPARAMETRIZED TO %s_ratios "
        "INHERIT ALL SET amount = input.amount / (input.amount - input.amount) "
        "FLUSH IMMEDIATE;", prefix, prefix, prefix);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    suite_completed(session, query);
}

static void suite_assert_rejected_rows(const nx_submission_outcome *outcome) {
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_ROW_OUTCOMES);
    REQUIRE(nx_submission_outcome_row_count(outcome) == 2);
    REQUIRE(nx_submission_outcome_incomplete_count(outcome) == 2);
    for (uint32_t expected = 0; expected < 2; ++expected) {
        uint32_t row = UINT32_MAX;
        nx_submission_row_result result = NX_SUBMISSION_ROW_ACK_TIMED_OUT;
        const uint8_t *message = NULL;
        size_t length = 0;
        suite_check(nx_submission_outcome_row(outcome, expected, &row, &result, &message, &length));
        REQUIRE(row == expected);
        REQUIRE(result == NX_SUBMISSION_ROW_REJECTED);
        REQUIRE(message != NULL && length > 0 && length <= 256);
    }
}

/* Submits one batch to `<prefix>_in` and settles it. The junction's route logged the failure of
 * every row instead of acknowledging it, so the batch was admitted and its acknowledgement failed
 * as rejected downstream. */
static void suite_submit_failing(nx_producer *producer, uint32_t first) {
    uint64_t submission = suite_submit(producer, suite_build(producer, first));
    nx_submission_outcome *outcome = suite_rejoin(producer, submission);
    suite_assert_rejected_rows(outcome);
    suite_drop(outcome);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
}

/* The session is open before the batch is submitted: a session receives the notices published
 * while it is open, and they end with it. */
static void test_b17_runtime_notices_report_the_class_and_node_of_a_junction_error(void) {
    nx_session *session = suite_connect(NULL, NULL);
    suite_failing_junction(session, "c_notice");
    suite_submit_failing(suite_producer(session, "c_notice_in"), 2101);
    // ANCHOR: notices
    nx_cancel *deadline = suite_deadline(120000);
    nx_notice *found = NULL;
    for (size_t attempt = 0; attempt < 64 && found == NULL; ++attempt) {
        nx_notice *notice = NULL;
        suite_check(nx_session_next_notice(session, deadline, &notice));
        HOLD(nx_notice, notice);
        const uint8_t *node = NULL;
        size_t node_len = 0;
        /* Route by kind, and select a runtime error by its typed fields, never by its text. */
        if (nx_notice_kind_of(notice) == NX_NOTICE_KIND_RUNTIME &&
            nx_notice_error(notice, NULL, NULL, NULL, NULL, &node, &node_len) &&
            suite_equal(node, node_len, "c_notice_scorer")) {
            found = notice;
        } else {
            suite_drop(notice);
        }
    }
    REQUIRE(found != NULL);
    nx_notice *held = nx_notice_retain(found); /* a reference of its own, to keep or hand over */
    HOLD(nx_notice, held);
    suite_drop(found);
    const uint8_t *error_class = NULL, *node_kind = NULL, *node = NULL, *message = NULL;
    size_t error_class_len = 0, node_kind_len = 0, node_len = 0, message_len = 0;
    REQUIRE(nx_notice_error(held, &error_class, &error_class_len, &node_kind, &node_kind_len,
                            &node, &node_len));
    REQUIRE(nx_notice_level_of(held) == NX_NOTICE_LEVEL_ERROR);
    REQUIRE(suite_equal(error_class, error_class_len, "evaluation"));
    REQUIRE(suite_equal(node_kind, node_kind_len, "junction"));
    REQUIRE(suite_equal(node, node_len, "c_notice_scorer"));
    nx_notice_message(held, &message, &message_len); /* UTF-8 to display, borrowed from held */
    // ANCHOR_END: notices
    char expected[192];
    int length = snprintf(expected, sizeof expected,
        "junction 'c_notice_scorer' message error in domain '%s'", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(length > 0 && (size_t)length < sizeof expected);
    REQUIRE(suite_contains(message, message_len, expected));
    suite_cross_thread(held, suite_release_nx_notice); /* any thread releases a reference */
}

/* The emitter refuses the record before it sends anything, so nothing listens at its client's
 * address. */
static void test_b17_a_record_too_large_for_its_destination_is_a_destination_limit_notice(void) {
    nx_session *session = suite_connect(NULL, NULL);
    suite_completed(session, "CREATE RELAY c_audit_rows SCHEMA suite_row UNPARAMETRIZED;");
    suite_completed(session, "CREATE SCHEMA c_audit_event (facility U8, severity U8, message STRING);");
    suite_completed(session, "CREATE SYSLOG CODEC c_audit_codec TO SCHEMA c_audit_event;");
    suite_completed(session, "CREATE SYSLOG CLIENT c_audit_collector "
        "CONFIG { protocol = 'udp', addr = '127.0.0.1:1' };");
    /* A datagram carries at most 65,507 bytes, and the message alone is longer than that. */
    suite_completed(session,
        "CREATE SYSLOG COLLECTOR EMITTER c_audit_log FROM c_audit_rows TO c_audit_collector "
        "MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING c_audit_codec "
        "SET facility = CAST::< U8 >(1), severity = CAST::< U8 >(3), message = repeat('x', 65508) "
        "FLUSH IMMEDIATE;");
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_audit_in FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO c_audit_rows INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;");
    suite_submit_failing(suite_producer(session, "c_audit_in"), 2201);
    nx_cancel *deadline = suite_deadline(120000);
    nx_notice *found = NULL;
    const uint8_t *error_class = NULL, *node_kind = NULL, *node = NULL, *message = NULL;
    size_t error_class_len = 0, node_kind_len = 0, node_len = 0, message_len = 0;
    for (size_t attempt = 0; attempt < 64 && found == NULL; ++attempt) {
        nx_notice *notice = NULL;
        suite_check(nx_session_next_notice(session, deadline, &notice));
        HOLD(nx_notice, notice);
        if (nx_notice_error(notice, &error_class, &error_class_len, &node_kind, &node_kind_len,
                            &node, &node_len) &&
            suite_equal(node, node_len, "c_audit_log")) {
            found = notice;
        } else {
            suite_drop(notice);
        }
    }
    REQUIRE(found != NULL);
    REQUIRE(nx_notice_kind_of(found) == NX_NOTICE_KIND_RUNTIME);
    REQUIRE(nx_notice_level_of(found) == NX_NOTICE_LEVEL_ERROR);
    /* The class names the destination's own limit, not the general `limit` it refines. */
    REQUIRE(suite_equal(error_class, error_class_len, "destination_limit"));
    REQUIRE(suite_equal(node_kind, node_kind_len, "emitter"));
    char expected[192];
    int length = snprintf(expected, sizeof expected,
        "emitter 'c_audit_log' message error in domain '%s'", suite_env("NERVIX_PROBE_DOMAIN"));
    REQUIRE(length > 0 && (size_t)length < sizeof expected);
    nx_notice_message(found, &message, &message_len);
    REQUIRE(suite_contains(message, message_len, expected));
}

static void test_b12_exact_fields_and_typed_open_refusals(void) {
    nx_session *session = suite_connect(NULL, NULL);
    const char *domain = suite_env("NERVIX_PROBE_DOMAIN");
    nx_fields *wrong = nx_fields_new();
    HOLD(nx_fields, wrong);
    suite_check(nx_fields_add(wrong, suite_bytes("value"), 5, NX_TYPE_I64, 0, false, false));
    // ANCHOR: open_refusal
    nx_producer *none = NULL;
    nx_error *error = suite_kind(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
        suite_bytes("typed_in"), 8, wrong, 4, 1u << 20, suite_deadline(120000), &none), NX_ERROR_REJECTED);
    nx_open_refusal refusal = NX_OPEN_DOMAIN_NOT_FOUND;
    REQUIRE(nx_error_open_refusal(error, &refusal));
    REQUIRE(refusal == NX_OPEN_SCHEMA_MISMATCH && none == NULL);
    // ANCHOR_END: open_refusal
    nx_fields *fields = suite_fields(false);
    error = suite_kind(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
        suite_bytes("absent"), 6, fields, 4, 1u << 20, suite_deadline(120000), &none), NX_ERROR_REJECTED);
    REQUIRE(nx_error_open_refusal(error, &refusal) && refusal == NX_OPEN_ENDPOINT_NOT_FOUND);
    suite_completed(session, "BEGIN;");
    error = suite_kind(nx_session_open_ingestor(session, suite_bytes(domain), strlen(domain),
        suite_bytes("typed_in"), 8, fields, 4, 1u << 20, suite_deadline(120000), &none), NX_ERROR_REJECTED);
    REQUIRE(nx_error_open_refusal(error, &refusal) && refusal == NX_OPEN_IN_TRANSACTION);
    suite_completed(session, "REVERT;");
    nx_producer *producer = suite_producer(session, "typed_in");
    nx_consumer *consumer = suite_consumer(session);
    REQUIRE(nx_producer_state(producer) == NX_ENDPOINT_ACTIVE);
    REQUIRE(nx_consumer_state(consumer) == NX_ENDPOINT_ACTIVE);
    REQUIRE(nx_producer_admission(producer) == NX_ADMISSION_OPEN);
    REQUIRE(nx_producer_generation(producer) > 0 && nx_consumer_generation(consumer) > 0);
    const uint8_t *contract = NULL;
    size_t contract_len = 0;
    nx_producer_contract(producer, &contract, &contract_len);
    REQUIRE(contract != NULL && contract_len == 32);
    nx_consumer_contract(consumer, &contract, &contract_len);
    REQUIRE(contract != NULL && contract_len == 32);
    uint32_t batches = 0, rows = 0;
    uint64_t bytes = 0, max_bytes = 0;
    nx_producer_grant(producer, &batches, &bytes, &rows, &max_bytes);
    REQUIRE(batches == 4 && bytes == (1u << 20) && rows > 0 && max_bytes > 0);
    nx_consumer_grant(consumer, &batches, &bytes, &rows, &max_bytes);
    REQUIRE(batches == 4 && bytes == (1u << 20) && rows == 16 && max_bytes == (1u << 20));
    nx_ack_window window = NX_ACK_PARALLEL;
    uint64_t outstanding = 0, timeout = 0, backoff = 0, maximum = 0;
    nx_producer_policy(producer, &window, &outstanding, &timeout, &backoff, &maximum);
    REQUIRE(window == NX_ACK_SEQUENTIAL && outstanding == 1 && timeout == UINT64_C(60000000000));
    REQUIRE(backoff == 100000000 && maximum == 1000000000);
    nx_consumer_policy(consumer, &window, &outstanding, &timeout, &backoff, &maximum);
    REQUIRE(window == NX_ACK_SEQUENTIAL && outstanding == 1 && timeout == UINT64_C(60000000000));
    nx_reopen_reason reason = NX_REOPEN_REFUSED;
    REQUIRE(!nx_producer_reopen_reason(producer, &reason, &refusal));
    REQUIRE(!nx_consumer_reopen_reason(consumer, &reason, &refusal));
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
    REQUIRE(nx_producer_state(producer) == NX_ENDPOINT_CLOSED);
    REQUIRE(nx_consumer_state(consumer) == NX_ENDPOINT_CLOSED);
    nx_delivery *delivery = NULL;
    suite_kind(nx_consumer_next(consumer, suite_deadline(120000), &delivery), NX_ERROR_CLOSED);
}

static void test_b13_builders_copy_every_level_and_batches_keep_their_owners(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_producer *producer = suite_producer(session, "typed_in");
    nx_consumer *consumer = suite_consumer(session);
    // ANCHOR: build_submit
    nx_batch *batch = suite_build(producer, 1301);
    suite_assert_batch(batch, 1301, false);
    uint64_t submission = suite_submit(producer, batch);
    suite_drop(batch);
    nx_delivery *delivery = suite_next(consumer);
    nx_batch *received = NULL;
    suite_check(nx_delivery_batch(delivery, &received));
    HOLD(nx_batch, received);
    suite_assert_batch(received, 1301, true);
    suite_ack(delivery);
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    // ANCHOR_END: build_submit
    const uint8_t *stream = NULL, *from_batch = NULL;
    size_t length = 0, batch_len = 0;
    nx_delivery_ipc(delivery, &stream, &length);
    suite_check(nx_batch_ipc(received, &from_batch, &batch_len));
    REQUIRE(length == batch_len && memcmp(stream, from_batch, length) == 0);
    nx_batch *retained = nx_batch_retain(received);
    HOLD(nx_batch, retained);
    suite_drop(received);
    suite_drop(delivery);
    suite_assert_batch(retained, 1301, true);
    suite_cross_thread(retained, suite_release_nx_batch);
    nx_schema *schema = NULL;
    suite_check(nx_producer_schema(producer, &schema));
    HOLD(nx_schema, schema);
    nx_batch_builder *incomplete = NULL;
    suite_check(nx_batch_builder_new(schema, 2, &incomplete));
    HOLD(nx_batch_builder, incomplete);
    nx_batch *none = NULL;
    suite_kind(nx_batch_builder_finish(incomplete, &none), NX_ERROR_INVALID_ARGUMENT);
    REQUIRE(none == NULL);
    nx_schema *output_schema = NULL;
    suite_check(nx_consumer_schema(consumer, &output_schema));
    HOLD(nx_schema, output_schema);
    nx_batch *other = suite_build_schema(output_schema, 1303, true);
    uint64_t ignored = 0;
    suite_kind(nx_producer_submit(producer, other, suite_deadline(120000), &ignored), NX_ERROR_INVALID_ARGUMENT);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
}

static void test_b14_take_or_release_each_submission_and_read_its_outcome_class(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_producer *producer = suite_producer(session, "typed_in");
    nx_consumer *consumer = suite_consumer(session);
    nx_batch *batch = suite_build(producer, 1401);
    uint64_t submission = suite_submit(producer, batch);
    // ANCHOR: pending_rejoin
    size_t count = 0;
    uint64_t pending[4];
    bool resolved[4];
    suite_check(nx_producer_pending(producer, pending, resolved, 4, &count));
    REQUIRE(count == 1 && pending[0] == submission && !resolved[0]);
    nx_cancel *cancel = nx_cancel_new();
    HOLD(nx_cancel, cancel);
    nx_cancel_trigger(cancel);
    nx_submission_outcome *outcome = NULL;
    suite_kind(nx_producer_rejoin(producer, submission, cancel, &outcome), NX_ERROR_CANCELLED);
    suite_ack(suite_next(consumer));
    outcome = suite_rejoin(producer, submission);
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_COMPLETED);
    // ANCHOR_END: pending_rejoin
    const uint8_t *message = NULL;
    size_t message_len = 0;
    nx_submission_outcome_message(outcome, &message, &message_len);
    REQUIRE(message_len == 0);
    nx_submission_refusal refusal = NX_REFUSAL_BUSY;
    uint32_t row = UINT32_MAX;
    nx_submission_row_result result = NX_SUBMISSION_ROW_ACK_TIMED_OUT;
    nx_submission_uncertainty uncertainty = NX_UNCERTAINTY_OWNER_LOST;
    suite_kind(nx_submission_outcome_refusal(outcome, &refusal), NX_ERROR_TYPE);
    REQUIRE(nx_submission_outcome_row_count(outcome) == 0);
    REQUIRE(nx_submission_outcome_incomplete_count(outcome) == 0);
    suite_kind(nx_submission_outcome_row(outcome, 0, &row, &result, NULL, NULL), NX_ERROR_TYPE);
    suite_kind(nx_submission_outcome_uncertainty(outcome, &uncertainty), NX_ERROR_TYPE);
    suite_check(nx_producer_pending(producer, NULL, NULL, 0, &count));
    REQUIRE(count == 0);
    /* A canonical stream of the output schema is valid IPC but invalid for this ingestor. */
    nx_schema *output_schema = NULL;
    suite_check(nx_consumer_schema(consumer, &output_schema));
    HOLD(nx_schema, output_schema);
    nx_batch *foreign = suite_build_schema(output_schema, 1403, true);
    const uint8_t *ipc = NULL;
    size_t ipc_len = 0;
    suite_check(nx_batch_ipc(foreign, &ipc, &ipc_len));
    uint8_t *copy = (uint8_t *)suite_allocate(ipc_len);
    memcpy(copy, ipc, ipc_len);
    suite_check(nx_producer_submit_ipc(producer, copy, ipc_len, suite_deadline(120000), &submission));
    memset(copy, 0, ipc_len);
    outcome = suite_rejoin(producer, submission);
    // ANCHOR: submission_classes
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_NOT_ADMITTED);
    suite_check(nx_submission_outcome_refusal(outcome, &refusal));
    REQUIRE(refusal == NX_REFUSAL_INVALID_BATCH);
    nx_batch_defect defect = NX_DEFECT_MALFORMED;
    suite_check(nx_submission_outcome_defect(outcome, &defect));
    REQUIRE(defect == NX_DEFECT_SCHEMA_MISMATCH);
    submission = suite_submit(producer, suite_build(producer, 1405));
    nx_delivery *rejected = suite_next(consumer);
    nx_settlement settlement = NX_SETTLEMENT_CONSUMER_ENDED;
    suite_check(nx_delivery_reject(rejected, suite_bytes("application refusal"), 19,
                                    suite_deadline(120000), &settlement));
    REQUIRE(settlement == NX_SETTLEMENT_CONFIRMED);
    outcome = suite_rejoin(producer, submission);
    suite_assert_rejected_rows(outcome);
    // ANCHOR_END: submission_classes
    submission = suite_submit(producer, suite_build(producer, 1407));
    outcome = NULL;
    suite_check(nx_producer_release(producer, submission, &outcome));
    REQUIRE(outcome == NULL);
    suite_ack(suite_next(consumer));
    suite_check(nx_producer_pending(producer, NULL, NULL, 0, &count));
    REQUIRE(count == 0);
    suite_kind(nx_producer_rejoin(producer, submission, suite_deadline(120000), &outcome), NX_ERROR_INVALID_ARGUMENT);
    struct suite_peer *peer = NULL;
    nx_session *publishing = suite_through(&peer, NULL);
    nx_producer *interrupted = suite_producer(publishing, "typed_in");
    submission = suite_submit(interrupted, suite_build(interrupted, 1409));
    nx_delivery *held = suite_next(consumer); /* Public evidence of admission before the cut. */
    suite_peer_cut(peer, true);
    // ANCHOR: unknown_submission
    outcome = suite_rejoin(interrupted, submission);
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_OUTCOME_UNKNOWN);
    suite_check(nx_submission_outcome_uncertainty(outcome, &uncertainty));
    REQUIRE(uncertainty == NX_UNCERTAINTY_SESSION_LOST);
    // ANCHOR_END: unknown_submission
    suite_ack(held);
    suite_peer_cut(peer, false);
    submission = suite_submit(interrupted, suite_build(interrupted, 1411));
    REQUIRE(nx_producer_state(interrupted) == NX_ENDPOINT_ACTIVE);
    suite_ack(suite_next(consumer));
    REQUIRE(nx_submission_outcome_result(suite_rejoin(interrupted, submission)) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(interrupted, suite_deadline(120000)));
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
}

static void test_b15_delivery_identity_settlements_and_retained_buffers(void) {
    nx_session *session = suite_connect(NULL, NULL);
    nx_producer *producer = suite_producer(session, "typed_in");
    nx_consumer *consumer = suite_consumer(session);
    uint64_t submission = suite_submit(producer, suite_build(producer, 1501));
    nx_delivery *first = suite_next(consumer);
    const uint8_t *identity = NULL, *reference = NULL, *relay = NULL, *fingerprint = NULL;
    size_t identity_len = 0, reference_len = 0, relay_len = 0, fingerprint_len = 0;
    // ANCHOR: delivery_metadata
    nx_delivery_identity(first, &identity, &identity_len);
    nx_delivery_reference(first, &reference, &reference_len);
    nx_delivery_source_relay(first, &relay, &relay_len);
    REQUIRE(identity_len == 16 && reference_len == 16 && suite_equal(relay, relay_len, "typed_rows"));
    REQUIRE(nx_delivery_branch_fingerprint(first, &fingerprint, &fingerprint_len));
    REQUIRE(fingerprint_len == 32 && nx_delivery_members(first) == 2);
    REQUIRE(nx_delivery_execution_now(first) > 0);
    // ANCHOR_END: delivery_metadata
    uint8_t saved_identity[16], saved_reference[16];
    memcpy(saved_identity, identity, 16);
    memcpy(saved_reference, reference, 16);
    nx_settlement settlement = NX_SETTLEMENT_CONSUMER_ENDED;
    // ANCHOR: retry_delivery
    suite_check(nx_delivery_retry(first, suite_deadline(120000), &settlement));
    REQUIRE(settlement == NX_SETTLEMENT_CONFIRMED);
    nx_delivery *again = suite_next(consumer);
    nx_delivery_identity(again, &identity, &identity_len);
    nx_delivery_reference(again, &reference, &reference_len);
    REQUIRE(identity_len == 16 && memcmp(identity, saved_identity, 16) == 0);
    REQUIRE(reference_len == 16 && memcmp(reference, saved_reference, 16) != 0);
    // ANCHOR_END: retry_delivery
    suite_check(nx_delivery_ack(first, suite_deadline(120000), &settlement));
    REQUIRE(settlement == NX_SETTLEMENT_STALE_REFERENCE);
    suite_kind(nx_delivery_reject(again, NULL, 0, suite_deadline(120000), &settlement), NX_ERROR_INVALID_ARGUMENT);
    nx_delivery *kept = nx_delivery_retain(again);
    HOLD(nx_delivery, kept);
    suite_drop(again);
    const uint8_t *ipc = NULL;
    size_t ipc_len = 0;
    nx_delivery_ipc(kept, &ipc, &ipc_len);
    REQUIRE(ipc != NULL && ipc_len > 0);
    suite_ack(kept);
    suite_cross_thread(kept, suite_release_nx_delivery);
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
}

static void test_b16_consumer_gaps_and_contract_changes_require_checked_reopens(void) {
    nx_session *publishing = suite_connect(NULL, NULL);
    nx_producer *producer = suite_producer(publishing, "typed_in");
    struct suite_peer *peer = NULL;
    nx_session *receiving = suite_through(&peer, NULL);
    nx_consumer *consumer = suite_consumer(receiving);
    uint64_t submission = suite_submit(producer, suite_build(producer, 1601));
    nx_delivery *before = suite_next(consumer);
    const uint8_t *identity = NULL;
    size_t identity_len = 0;
    nx_delivery_identity(before, &identity, &identity_len);
    REQUIRE(identity_len == 16);
    uint8_t saved[16];
    memcpy(saved, identity, 16);
    suite_peer_cut(peer, true);
    nx_delivery *none = NULL;
    // ANCHOR: consumer_gap
    suite_kind(nx_consumer_next(consumer, suite_deadline(120000), &none), NX_ERROR_INTERRUPTED);
    nx_settlement settlement = NX_SETTLEMENT_CONSUMER_ENDED;
    suite_kind(nx_delivery_ack(before, suite_deadline(120000), &settlement), NX_ERROR_REJECTED);
    suite_peer_cut(peer, false);
    nx_delivery *after = suite_next(consumer);
    nx_delivery_identity(after, &identity, &identity_len);
    REQUIRE(identity_len == 16 && memcmp(identity, saved, 16) == 0);
    suite_ack(after);
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    // ANCHOR_END: consumer_gap
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
    suite_check(nx_producer_close(producer, suite_deadline(120000)));

    suite_completed(publishing,
        "CREATE CLIENT PRODUCER INGESTOR c_changing FROM SCHEMA suite_row "
        "MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO watched_rows INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant "
        "FLUSH IMMEDIATE;");
    nx_producer *changing = suite_producer(publishing, "c_changing");
    suite_completed(publishing,
        "ALTER CLIENT PRODUCER INGESTOR c_changing SET FROM SCHEMA suite_row "
        "MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND;");
    nx_cancel *deadline = suite_deadline(120000);
    nx_batch *batch = suite_build(changing, 1603);
    uint64_t ignored = 0;
    // ANCHOR: reopen
    suite_kind(nx_producer_submit(changing, batch, deadline, &ignored), NX_ERROR_REOPEN_REQUIRED);
    nx_reopen_reason reason = NX_REOPEN_REFUSED;
    nx_open_refusal refusal = NX_OPEN_ENDPOINT_NOT_FOUND;
    REQUIRE(nx_producer_reopen_reason(changing, &reason, &refusal));
    REQUIRE(reason == NX_REOPEN_CONTRACT_CHANGED);
    REQUIRE(nx_producer_state(changing) == NX_ENDPOINT_REOPEN_REQUIRED);
    nx_producer *replacement = suite_producer(publishing, "c_changing");
    uint64_t later = suite_submit(replacement, suite_build(replacement, 1605));
    REQUIRE(nx_submission_outcome_result(suite_rejoin(replacement, later)) == NX_SUBMISSION_COMPLETED);
    // ANCHOR_END: reopen
    suite_check(nx_producer_close(replacement, suite_deadline(120000)));
}

static void test_a_complete_application_keeps_endpoints_alive_after_session_release(void) {
    nx_session *session = suite_connect(NULL, NULL);
    // ANCHOR: application
    nx_producer *producer = suite_producer(session, "typed_in");
    nx_consumer *consumer = suite_consumer(session);
    suite_drop(session);
    uint64_t submission = suite_submit(producer, suite_build(producer, 1701));
    nx_delivery *delivery = suite_next(consumer);
    nx_batch *batch = NULL;
    suite_check(nx_delivery_batch(delivery, &batch));
    HOLD(nx_batch, batch);
    suite_assert_batch(batch, 1701, true);
    suite_ack(delivery);
    nx_submission_outcome *outcome = suite_rejoin(producer, submission);
    REQUIRE(nx_submission_outcome_result(outcome) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_drop(delivery);
    REQUIRE(nx_batch_row_count(batch) == 2);
    suite_drop(batch);
    // ANCHOR_END: application
}

struct suite_execution_job {
    nx_session *session;
    nx_execution *execution;
    nx_cancel *cancel;
    nx_error *error;
    nx_outcome *outcome;
    pthread_t worker;
    bool started;
    bool joined;
};

static void *suite_execution_thread(void *argument) {
    struct suite_execution_job *job = (struct suite_execution_job *)argument;
    job->error = nx_session_execute(job->session, job->execution, job->cancel, &job->outcome);
    return NULL;
}

static void suite_execution_free(void *argument) {
    struct suite_execution_job *job = (struct suite_execution_job *)argument;
    nx_cancel_trigger(job->cancel);
    if (job->started && !job->joined) pthread_join(job->worker, NULL);
    if (job->error != NULL) nx_error_free(job->error);
    if (job->outcome != NULL) nx_outcome_free(job->outcome);
    free(job);
}

static void test_b1_cancel_an_admitted_commit_and_recover_its_recorded_outcome(void) {
    nx_session *administration = suite_connect(suite_env("NERVIX_SUITE_LEADER_GRPC_URI"), NULL);
    nx_session *session = suite_connect(NULL, NULL);
    suite_completed(administration,
        "CREATE CLIENT PRODUCER INGESTOR c_commit_input FROM SCHEMA suite_row "
        "MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND "
        "TIMESTAMP NOW TO typed_rows INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant "
        "FLUSH IMMEDIATE;");
    nx_producer *producer = suite_producer(session, "c_commit_input");
    nx_consumer *consumer = suite_consumer(session);
    uint64_t submission = suite_submit(producer, suite_build(producer, 1801));
    nx_delivery *held = suite_next(consumer);
    suite_completed(administration, "BEGIN;");
    suite_completed(administration,
        "ALTER CLIENT PRODUCER INGESTOR c_commit_input REPLACE ROUTE TO typed_rows "
        "INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant "
        "FLUSH EACH 10ms MAX BATCH SIZE 1MiB;");
    nx_execution *execution = suite_prepare(administration, "COMMIT;");
    nx_cancel *cancel = suite_deadline(120000);
    struct suite_execution_job *job = (struct suite_execution_job *)calloc(1, sizeof *job);
    REQUIRE(job != NULL);
    job->session = administration;
    job->execution = execution;
    job->cancel = cancel;
    suite_hold(job, suite_execution_free);
    REQUIRE(pthread_create(&job->worker, NULL, suite_execution_thread, job) == 0);
    job->started = true;
    struct timespec began, now;
    REQUIRE(clock_gettime(CLOCK_MONOTONIC, &began) == 0);
    bool suspended = false;
    do {
        suspended = nx_producer_admission(producer) == NX_ADMISSION_SUSPENDED;
        if (suspended) break;
        REQUIRE(clock_gettime(CLOCK_MONOTONIC, &now) == 0);
        if (now.tv_sec - began.tv_sec >= 120) break;
        struct timespec poll_wait = {0, 10000000};
        nanosleep(&poll_wait, NULL); /* Condition poll, bounded by the admission witness. */
    } while (!suspended);
    // ANCHOR: cancel_admitted
    nx_cancel_trigger(cancel);
    REQUIRE(pthread_join(job->worker, NULL) == 0);
    job->joined = true;
    REQUIRE(suspended);
    nx_error *error = job->error;
    job->error = NULL;
    suite_kind(error, NX_ERROR_CANCELLED);
    const uint8_t *expected = NULL, *actual = NULL;
    size_t expected_len = 0, actual_len = 0;
    nx_execution_reference(execution, &expected, &expected_len);
    REQUIRE(nx_error_execution_reference(error, &actual, &actual_len));
    REQUIRE(expected_len == actual_len && memcmp(expected, actual, actual_len) == 0);
    suite_ack(held);
    nx_outcome *recovered = NULL;
    suite_check(nx_session_execute(administration, execution, suite_deadline(120000), &recovered));
    HOLD(nx_outcome, recovered);
    nx_disposition disposition = nx_outcome_disposition(recovered);
    REQUIRE(disposition == NX_DISPOSITION_COMPLETED || disposition == NX_DISPOSITION_FAILED);
    nx_outcome *again = NULL;
    suite_check(nx_session_execute(administration, execution, suite_deadline(120000), &again));
    HOLD(nx_outcome, again);
    REQUIRE(nx_outcome_disposition(again) == disposition);
    // ANCHOR_END: cancel_admitted
    REQUIRE(nx_submission_outcome_result(suite_rejoin(producer, submission)) == NX_SUBMISSION_COMPLETED);
    nx_outcome *definition = suite_completed(administration, "SHOW CREATE INGESTOR c_commit_input;");
    const uint8_t *message = NULL;
    size_t message_len = 0;
    nx_outcome_message(definition, &message, &message_len);
    char *terminated = (char *)suite_allocate(message_len + 1);
    memcpy(terminated, message, message_len);
    const char *cadence = disposition == NX_DISPOSITION_COMPLETED ? "FLUSH EACH 10ms" : "FLUSH IMMEDIATE";
    REQUIRE(strstr(terminated, cadence) != NULL);
    suite_check(nx_producer_close(producer, suite_deadline(120000)));
    suite_check(nx_consumer_close(consumer, suite_deadline(120000)));
}

static void suite_write_file(const char *path, const char *text) {
    FILE *file = fopen(path, "wb");
    REQUIRE(file != NULL);
    size_t length = strlen(text);
    size_t written = fwrite(text, 1, length, file);
    int closed = fclose(file);
    REQUIRE(written == length && closed == 0);
}

/* Registered after the backup and restore cases: no statement removes a resource, and their
 * archives of this domain must hold no resource version. */
static void test_b1_an_upload_completes_again_under_its_identity_and_refuses_another_archive(void) {
    nx_session *session = suite_connect(NULL, NULL);
    char directory[1024], payload[1100], query[1200];
    int length = snprintf(directory, sizeof directory, "%s/c-bundle", suite_env("NERVIX_SUITE_BACKUP_DIRECTORY"));
    REQUIRE(length > 0 && (size_t)length < sizeof directory && strchr(directory, '\'') == NULL);
    REQUIRE(mkdir(directory, 0700) == 0);
    length = snprintf(payload, sizeof payload, "%s/payload.txt", directory);
    REQUIRE(length > 0 && (size_t)length < sizeof payload);
    suite_write_file(payload, "first archive\n");
    suite_completed(session, "CREATE RESOURCE c_bundle;");
    length = snprintf(query, sizeof query, "UPLOAD RESOURCE c_bundle VERSION '%s';", directory);
    REQUIRE(length > 0 && (size_t)length < sizeof query);
    // ANCHOR: upload
    nx_execution *execution = suite_prepare(session, query);
    nx_upload_failure failure = NX_UPLOAD_INVALID_STREAM;
    for (size_t call = 0; call < 2; ++call) {
        /* A second call of the same execution sends the same archive under the same upload
         * identity, so it completes again instead of installing a second version. */
        nx_outcome *uploaded = NULL;
        suite_check(nx_session_execute(session, execution, suite_deadline(120000), &uploaded));
        HOLD(nx_outcome, uploaded);
        REQUIRE(nx_outcome_disposition(uploaded) == NX_DISPOSITION_COMPLETED);
        REQUIRE(!nx_outcome_upload_failure(uploaded, &failure));
    }
    suite_write_file(payload, "different archive\n");
    nx_outcome *refused = NULL;
    suite_check(nx_session_execute(session, execution, suite_deadline(120000), &refused));
    HOLD(nx_outcome, refused);
    REQUIRE(nx_outcome_disposition(refused) == NX_DISPOSITION_FAILED);
    REQUIRE(nx_outcome_upload_failure(refused, &failure) && failure == NX_UPLOAD_IDENTITY_CONFLICT);
    // ANCHOR_END: upload
}

static void test_b14_rate_limit_skip_pause_and_not_taken(void) {
    nx_session *session = suite_connect(NULL, NULL);
    /* 1. SKIP: row 0 completes, row 1 is reported THROTTLED with a positive retry-after. */
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_rl_skip FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s "
        "RATE LIMIT 1 PER 1h BURST 1 SKIP ON QUIESCE SUSPEND TIMESTAMP NOW "
        "TO watched_rows INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant "
        "FLUSH IMMEDIATE;");
    nx_producer *skip_prod = suite_producer(session, "c_rl_skip");
    uint64_t skip_sub = suite_submit(skip_prod, suite_build(skip_prod, 1901));
    nx_submission_outcome *skip_out = suite_rejoin(skip_prod, skip_sub);
    REQUIRE(nx_submission_outcome_result(skip_out) == NX_SUBMISSION_ROW_OUTCOMES);
    REQUIRE(nx_submission_outcome_row_count(skip_out) == 2);
    REQUIRE(nx_submission_outcome_incomplete_count(skip_out) == 1);
    uint32_t row_index = 0;
    nx_submission_row_result row_result = NX_SUBMISSION_ROW_INTERRUPTED;
    const uint8_t *msg = NULL;
    size_t msg_len = 0;
    suite_check(nx_submission_outcome_row(skip_out, 0, &row_index, &row_result, &msg, &msg_len));
    REQUIRE(row_index == 1 && row_result == NX_SUBMISSION_ROW_THROTTLED && msg_len == 0);
    int64_t retry_after = 0;
    suite_check(nx_submission_outcome_row_retry_after(skip_out, 0, &retry_after));
    REQUIRE(retry_after > 0);
    suite_check(nx_producer_close(skip_prod, suite_deadline(120000)));

    /* 2. PAUSE: row 0 enters, row 1 waits for admission to reopen and both rows complete. */
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_rl_pause FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s "
        "RATE LIMIT 1 PER 200ms BURST 1 PAUSE ON QUIESCE SUSPEND TIMESTAMP NOW "
        "TO watched_rows INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant "
        "FLUSH IMMEDIATE;");
    nx_producer *pause_prod = suite_producer(session, "c_rl_pause");
    uint64_t pause_sub = suite_submit(pause_prod, suite_build(pause_prod, 1911));
    nx_submission_outcome *pause_out = suite_rejoin(pause_prod, pause_sub);
    REQUIRE(nx_submission_outcome_result(pause_out) == NX_SUBMISSION_COMPLETED);
    suite_check(nx_producer_close(pause_prod, suite_deadline(120000)));

    /* 3. NOT_TAKEN: ending the producer during a pause returns the unaccepted row as NOT_TAKEN. */
    suite_completed(session,
        "CREATE CLIENT PRODUCER INGESTOR c_rl_not_taken FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s "
        "RATE LIMIT 1 PER 1h BURST 1 PAUSE ON QUIESCE SUSPEND TIMESTAMP NOW "
        "TO watched_rows INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant "
        "FLUSH IMMEDIATE;");
    nx_producer *held_prod = suite_producer(session, "c_rl_not_taken");
    uint64_t held_sub = suite_submit(held_prod, suite_build(held_prod, 1921));
    struct timespec began, now;
    REQUIRE(clock_gettime(CLOCK_MONOTONIC, &began) == 0);
    bool suspended = false;
    do {
        suspended = nx_producer_admission(held_prod) == NX_ADMISSION_SUSPENDED;
        if (suspended) break;
        REQUIRE(clock_gettime(CLOCK_MONOTONIC, &now) == 0);
        if (now.tv_sec - began.tv_sec >= 120) break;
        struct timespec poll_wait = {0, 10000000};
        nanosleep(&poll_wait, NULL);
    } while (!suspended);
    REQUIRE(suspended);
    suite_completed(session,
        "ALTER CLIENT PRODUCER INGESTOR c_rl_not_taken SET FROM SCHEMA suite_row "
        "MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s "
        "RATE LIMIT 1 PER 1h BURST 1 PAUSE ON QUIESCE SUSPEND;");
    nx_submission_outcome *held_out = suite_rejoin(held_prod, held_sub);
    REQUIRE(nx_submission_outcome_result(held_out) == NX_SUBMISSION_ROW_OUTCOMES);
    REQUIRE(nx_submission_outcome_row_count(held_out) == 2);
    REQUIRE(nx_submission_outcome_incomplete_count(held_out) == 1);
    suite_check(nx_submission_outcome_row(held_out, 0, &row_index, &row_result, &msg, &msg_len));
    REQUIRE(row_index == 1 && row_result == NX_SUBMISSION_ROW_NOT_TAKEN && msg_len == 0);
    suite_kind(nx_submission_outcome_row_retry_after(held_out, 0, &retry_after), NX_ERROR_TYPE);
}

#define SUITE_CONTRACT_TESTS \
    {"boundary", "test_boundary_fields_and_arguments", test_boundary_fields_and_arguments}, \
    {"boundary", "test_boundary_decimal_fields_text_and_words", test_boundary_decimal_fields_text_and_words}, \
    {"boundary", "test_boundary_public_enumeration_domains", test_boundary_public_enumeration_domains}, \
    {"boundary", "test_boundary_notice_reads_refuse_a_missing_session_or_result", test_boundary_notice_reads_refuse_a_missing_session_or_result}, \
    {"boundary", "test_boundary_silent_peer_deadline", test_boundary_silent_peer_deadline}, \
    {"boundary", "test_boundary_connect_cancelled_from_another_thread", test_boundary_connect_cancelled_from_another_thread}, \
    {"cluster", "test_b1_prepare_once_and_recover_cancelled_execution", test_b1_prepare_once_and_recover_cancelled_execution}, \
    {"cluster", "test_b1_cancel_an_admitted_commit_and_recover_its_recorded_outcome", test_b1_cancel_an_admitted_commit_and_recover_its_recorded_outcome}, \
    {"cluster", "test_b2_objects_outlive_their_session_and_release_once", test_b2_objects_outlive_their_session_and_release_once}, \
    {"cluster", "test_b3_event_references_keep_borrowed_frames_alive", test_b3_event_references_keep_borrowed_frames_alive}, \
    {"cluster", "test_b4_strings_options_tls_authentication_and_seeds", test_b4_strings_options_tls_authentication_and_seeds}, \
    {"cluster", "test_b5_calls_run_on_native_host_threads", test_b5_calls_run_on_native_host_threads}, \
    {"cluster", "test_b6_columns_use_size_queries_and_pointer_lengths", test_b6_columns_use_size_queries_and_pointer_lengths}, \
    {"cluster", "test_completion_pages_have_utf8_byte_ranges", test_completion_pages_have_utf8_byte_ranges}, \
    {"cluster", "test_entity_labels_retain_exact_values_and_revision_views", test_entity_labels_retain_exact_values_and_revision_views}, \
    {"cluster", "test_node_preview_retains_committed_facts", test_node_preview_retains_committed_facts}, \
    {"cluster", "test_user_inspection_lists_and_describes_accounts_without_password", test_user_inspection_lists_and_describes_accounts_without_password}, \
    {"cluster", "test_cluster_status_names_the_node_and_the_graphs_it_loaded", test_cluster_status_names_the_node_and_the_graphs_it_loaded}, \
    {"cluster", "test_state_memory_is_the_state_line_of_the_node_that_holds_it", test_state_memory_is_the_state_line_of_the_node_that_holds_it}, \
    {"cluster", "test_drop_report_says_what_the_dropped_entity_discarded", test_drop_report_says_what_the_dropped_entity_discarded}, \
    {"cluster", "test_decimal_columns_carry_their_digits_through_a_producer", test_decimal_columns_carry_their_digits_through_a_producer}, \
    {"cluster", "test_stop_report_says_how_the_stop_ended_and_what_it_cut", test_stop_report_says_how_the_stop_ended_and_what_it_cut}, \
    {"cluster", "test_memory_warnings_say_what_a_change_needs_that_its_servers_lack", test_memory_warnings_say_what_a_change_needs_that_its_servers_lack}, \
    {"cluster", "test_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit", test_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit}, \
    {"cluster", "test_state_change_report_says_what_each_partition_changed", test_state_change_report_says_what_each_partition_changed}, \
    {"cluster", "test_sync_report_says_how_far_each_partition_came", test_sync_report_says_how_far_each_partition_came}, \
    {"cluster", "test_inspection_retains_typed_state_after_its_outcome_is_released", test_inspection_retains_typed_state_after_its_outcome_is_released}, \
    {"cluster", "test_b7_subscription_gap_end_and_variant_accessors", test_b7_subscription_gap_end_and_variant_accessors}, \
    {"cluster", "test_b7_refused_subscription_restoration_reports_its_cause_and_recovers", test_b7_refused_subscription_restoration_reports_its_cause_and_recovers}, \
    {"cluster", "test_b8_backup_recovers_under_its_execution_reference", test_b8_backup_recovers_under_its_execution_reference}, \
    {"cluster", "test_b9_clock_events_retain_release_and_restore_after_a_gap", test_b9_clock_events_retain_release_and_restore_after_a_gap}, \
    {"cluster", "test_b9_refused_clock_restoration_reports_its_cause_and_recovers", test_b9_refused_clock_restoration_reports_its_cause_and_recovers}, \
    {"cluster", "test_b10_restore_streams_the_archive_and_reports_its_steps", test_b10_restore_streams_the_archive_and_reports_its_steps}, \
    {"cluster", "test_b1_an_upload_completes_again_under_its_identity_and_refuses_another_archive", test_b1_an_upload_completes_again_under_its_identity_and_refuses_another_archive}, \
    {"cluster", "test_b11_read_the_attached_clock_before_ticks_and_project_it", test_b11_read_the_attached_clock_before_ticks_and_project_it}, \
    {"cluster", "test_b17_runtime_notices_report_the_class_and_node_of_a_junction_error", test_b17_runtime_notices_report_the_class_and_node_of_a_junction_error}, \
    {"cluster", "test_b17_a_record_too_large_for_its_destination_is_a_destination_limit_notice", test_b17_a_record_too_large_for_its_destination_is_a_destination_limit_notice}, \
    {"cluster", "test_b12_exact_fields_and_typed_open_refusals", test_b12_exact_fields_and_typed_open_refusals}, \
    {"cluster", "test_b13_builders_copy_every_level_and_batches_keep_their_owners", test_b13_builders_copy_every_level_and_batches_keep_their_owners}, \
    {"cluster", "test_b14_take_or_release_each_submission_and_read_its_outcome_class", test_b14_take_or_release_each_submission_and_read_its_outcome_class}, \
    {"cluster", "test_b14_rate_limit_skip_pause_and_not_taken", test_b14_rate_limit_skip_pause_and_not_taken}, \
    {"cluster", "test_b15_delivery_identity_settlements_and_retained_buffers", test_b15_delivery_identity_settlements_and_retained_buffers}, \
    {"cluster", "test_b16_consumer_gaps_and_contract_changes_require_checked_reopens", test_b16_consumer_gaps_and_contract_changes_require_checked_reopens}, \
    {"cluster", "test_a_complete_application_keeps_endpoints_alive_after_session_release", test_a_complete_application_keeps_endpoints_alive_after_session_release},

#endif
