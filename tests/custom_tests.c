#define _POSIX_C_SOURCE 200809L
#include "lab.h"
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL at line %d: %s\n", __LINE__, #cond); \
        return 1; \
    } \
} while (0)

typedef struct { int64_t now; } FakeClock;
static int64_t fake_clock(void *arg) { return ((FakeClock *)arg)->now; }

static Record make_rec(int server, const char *svc, const char *sev, const char *msg) {
    Record r;
    memset(&r, 0, sizeof r);
    r.server = server;
    strcpy(r.timestamp, "2026-10-01T08:00:00Z");
    strcpy(r.service, svc);
    strcpy(r.severity, sev);
    strcpy(r.message, msg);
    return r;
}

/* Test 1: Exact 10s sliding window boundary, 60s cooldown boundary, and per-server isolation */
static int test_time_boundaries(void) {
    Engine e;
    FakeClock fc = {0};
    CHECK(engine_init(&e, fake_clock, &fc) == 0);

    /* Redirect direct ALERT prints during standalone engine test */
    fflush(stdout);
    FILE *tmp = tmpfile();
    CHECK(tmp != NULL);
    int saved_out = dup(STDOUT_FILENO);
    CHECK(saved_out >= 0);
    CHECK(dup2(fileno(tmp), STDOUT_FILENO) >= 0);

    Record err1 = make_rec(1, "app", "ERROR", "Disk failure");
    fc.now = 0 * NS;  engine_process(&e, &err1);
    fc.now = 2 * NS;  engine_process(&e, &err1);
    fc.now = 4 * NS;  engine_process(&e, &err1);
    fc.now = 6 * NS;  engine_process(&e, &err1);

    /* At t=10s, record at t=0s is exactly 10s old -> NOT in (t-10s, t], so count=4 (no alert) */
    fc.now = 10 * NS; engine_process(&e, &err1);
    CHECK(e.server[0].rules[0].alerts == 0);
    CHECK(e.server[0].rules[0].suppressed == 0);

    /* 5th error within (0s, 10s] -> Alert #1 at t=10s */
    fc.now = 10 * NS; engine_process(&e, &err1);
    CHECK(e.server[0].rules[0].alerts == 1);
    CHECK(e.server[0].rules[0].suppressed == 0);

    /* Suppressed match during cooldown must NOT extend cooldown */
    fc.now = 11 * NS; engine_process(&e, &err1);
    CHECK(e.server[0].rules[0].alerts == 1);
    CHECK(e.server[0].rules[0].suppressed == 1);

    /* Refill 4 errors, then hit 5th at exact 60s - 1ns after last_alert (10s) -> suppressed */
    fc.now = 65 * NS; engine_process(&e, &err1);
    fc.now = 66 * NS; engine_process(&e, &err1);
    fc.now = 67 * NS; engine_process(&e, &err1);
    fc.now = 68 * NS; engine_process(&e, &err1);
    fc.now = 70 * NS - 1; engine_process(&e, &err1);
    CHECK(e.server[0].rules[0].alerts == 1);
    CHECK(e.server[0].rules[0].suppressed == 2);

    /* Exact 60s after last_alert (70s - 10s == 60s) -> Alert #2 allowed */
    fc.now = 70 * NS; engine_process(&e, &err1);
    CHECK(e.server[0].rules[0].alerts == 2);
    CHECK(e.server[0].rules[0].suppressed == 2);

    /* Rule 1 (LOGIN) on server 2 + non-matching WARNs */
    Record warn_other_svc = make_rec(2, "web", "WARN", "Login failed");
    Record warn_other_msg = make_rec(2, "auth", "WARN", "Slow login");
    Record login2 = make_rec(2, "auth", "WARN", "Login failed");
    fc.now = 100 * NS; engine_process(&e, &warn_other_svc);
    fc.now = 100 * NS; engine_process(&e, &warn_other_msg);
    fc.now = 100 * NS; engine_process(&e, &login2);
    fc.now = 105 * NS; engine_process(&e, &login2);
    /* t=100s expires at t=110s -> still only 2 in window */
    fc.now = 110 * NS; engine_process(&e, &login2);
    CHECK(e.server[1].rules[1].alerts == 0);

    fc.now = 114 * NS; engine_process(&e, &login2);
    CHECK(e.server[1].rules[1].alerts == 1);

    /* Exact 60s boundary for login alert: 114s + 60s = 174s */
    fc.now = 170 * NS; engine_process(&e, &login2);
    fc.now = 172 * NS; engine_process(&e, &login2);
    fc.now = 174 * NS; engine_process(&e, &login2);
    CHECK(e.server[1].rules[1].alerts == 2);
    CHECK(e.server[1].warns == 9);
    CHECK(e.server[0].total == 13);

    fflush(stdout);
    dup2(saved_out, STDOUT_FILENO);
    close(saved_out);

    rewind(tmp);
    int lines = 0;
    char buf[256];
    while (fgets(buf, sizeof buf, tmp)) {
        if (strncmp(buf, "ALERT ", 6) == 0) lines++;
    }
    fclose(tmp);
    CHECK(lines == 4);

    engine_destroy(&e);
    puts("[PASS] Test 1: 10s/60s exact boundaries & server isolation");
    return 0;
}

/* Test 2: Single-lane high_streak reset + strict 3:1 fairness */
static int test_queue_streak_reset(void) {
    Queue q;
    Record out;
    CHECK(queue_init(&q, 6) == 0);

    for (int i = 1; i <= 4; i++) {
        Record r = make_rec(i, "app", "ERROR", "e");
        CHECK(queue_push(&q, &r) == 1);
    }
    /* Pop 2 high records while normal lane is empty -> streak must reset to 0 */
    CHECK(queue_pop(&q, &out) == 1 && out.server == 1);
    CHECK(queue_pop(&q, &out) == 1 && out.server == 2);

    /* Now add 1 normal (10) and 2 more high (5, 6); remaining: high=[3,4,5,6], normal=[10] */
    Record norm = make_rec(10, "app", "INFO", "ok");
    Record h5 = make_rec(5, "app", "WARN", "w");
    Record h6 = make_rec(6, "app", "ERROR", "e");
    CHECK(queue_push(&q, &norm) == 1);
    CHECK(queue_push(&q, &h5) == 1);
    CHECK(queue_push(&q, &h6) == 1);
    queue_close(&q);

    /* Must take 3 highs (3,4,5), then 1 normal (10), then last high (6) */
    const int expected[] = {3, 4, 5, 10, 6};
    for (int i = 0; i < 5; i++) {
        CHECK(queue_pop(&q, &out) == 1 && out.server == expected[i]);
    }
    CHECK(queue_pop(&q, &out) == 0);
    CHECK(q.accepted == 7 && q.peak == 5);
    queue_destroy(&q);
    puts("[PASS] Test 2: Priority fairness & single-lane streak reset");
    return 0;
}

typedef struct { Queue *q; int tid; int count; } ProdArgs;
static void *producer_fn(void *arg) {
    ProdArgs *pa = arg;
    for (int i = 0; i < pa->count; i++) {
        int srv = (i % MAX_SERVERS) + 1;
        Record r = make_rec(srv, "app", (i % 5 == 0) ? "INFO" : "INFO", "msg");
        if (i % 4 == 1) strcpy(r.severity, "WARN");
        queue_push(pa->q, &r);
    }
    return NULL;
}

/* Test 3: Multi-threaded contention with capacity = 1 */
static int test_contention_cap1(void) {
    Queue q;
    Engine e;
    CHECK(queue_init(&q, 1) == 0);
    CHECK(engine_init(&e, NULL, NULL) == 0);

    pthread_t prods[4], cons[4];
    ProdArgs pa[4];
    WorkerArgs wa = { &q, &e, 0 };

    for (int i = 0; i < 4; i++) {
        CHECK(pthread_create(&cons[i], NULL, worker, &wa) == 0);
    }
    for (int i = 0; i < 4; i++) {
        pa[i].q = &q; pa[i].tid = i; pa[i].count = 500;
        CHECK(pthread_create(&prods[i], NULL, producer_fn, &pa[i]) == 0);
    }
    for (int i = 0; i < 4; i++) pthread_join(prods[i], NULL);
    queue_close(&q);
    for (int i = 0; i < 4; i++) pthread_join(cons[i], NULL);

    uint64_t total = 0, warns = 0;
    for (int i = 0; i < MAX_SERVERS; i++) {
        CHECK(e.server[i].total == 200);
        total += e.server[i].total;
        warns += e.server[i].warns;
    }
    CHECK(q.accepted == 2000 && total == 2000 && warns == 500 && q.peak == 1);

    engine_destroy(&e);
    queue_destroy(&q);
    puts("[PASS] Test 3: Multi-threaded contention at capacity=1");
    return 0;
}

typedef struct { Audit *a; int tid; } AuditSenderArgs;
static void *audit_sender_fn(void *arg) {
    AuditSenderArgs *sa = arg;
    for (int i = 0; i < 25; i++) {
        Alert ev = { .server = (sa->tid % MAX_SERVERS) + 1, .rule = i % 2, .time_ns = (int64_t)(sa->tid * 100 + i) * NS };
        if (audit_send(sa->a, &ev) != 0) return (void *)1;
    }
    return NULL;
}

/* Test 4: Concurrent audit pipe writers + reader failure (EPIPE) detection */
static int test_audit_pipe(void) {
    /* Part A: 4 concurrent writers -> 100 atomic alerts */
    fflush(stdout);
    FILE *tmp = tmpfile();
    CHECK(tmp != NULL);
    int saved_out = dup(STDOUT_FILENO);
    CHECK(saved_out >= 0);
    CHECK(dup2(fileno(tmp), STDOUT_FILENO) >= 0);

    Audit a;
    CHECK(audit_start(&a) == 0);

    /* Restore parent stdout; audit child keeps writing to tmp */
    dup2(saved_out, STDOUT_FILENO);
    close(saved_out);

    pthread_t th[4];
    AuditSenderArgs args[4];
    for (int i = 0; i < 4; i++) {
        args[i].a = &a; args[i].tid = i + 1;
        CHECK(pthread_create(&th[i], NULL, audit_sender_fn, &args[i]) == 0);
    }
    for (int i = 0; i < 4; i++) {
        void *ret = NULL;
        pthread_join(th[i], &ret);
        CHECK(ret == NULL);
    }
    CHECK(audit_finish(&a) == 0);

    rewind(tmp);
    int lines = 0;
    char buf[256];
    while (fgets(buf, sizeof buf, tmp)) {
        int srv = 0; char rule[16]; long long t = 0;
        CHECK(sscanf(buf, "ALERT server=%d rule=%15s time_ns=%lld", &srv, rule, &t) == 3);
        CHECK(srv >= 1 && srv <= MAX_SERVERS);
        CHECK(strcmp(rule, "ERROR") == 0 || strcmp(rule, "LOGIN") == 0);
        lines++;
    }
    fclose(tmp);
    CHECK(lines == 100);

    /* Part B: Audit reader dies -> audit_send fails with EPIPE & audit_finish reports failure */
    Audit broken;
    CHECK(audit_start(&broken) == 0);
    CHECK(kill(broken.pid, SIGKILL) == 0);

    int write_failed = 0;
    Alert ev = { .server = 1, .rule = 0, .time_ns = 123 };
    for (int attempt = 0; attempt < 100; attempt++) {
        if (audit_send(&broken, &ev) != 0) {
            write_failed = 1;
            break;
        }
        sleep_us(5000);
    }
    CHECK(write_failed == 1);
    CHECK(atomic_load(&broken.failed) == 1);
    CHECK(audit_finish(&broken) != 0);

    puts("[PASS] Test 4: Audit pipe concurrent writers & broken-pipe detection");
    return 0;
}

int main(void) {
    if (test_time_boundaries()) return 1;
    if (test_queue_streak_reset()) return 1;
    if (test_contention_cap1()) return 1;
    if (test_audit_pipe()) return 1;
    puts("All 4 custom tests passed.");
    return 0;
}
