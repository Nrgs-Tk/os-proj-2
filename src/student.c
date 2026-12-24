#define _POSIX_C_SOURCE 200809L
#include "lab.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* Implement all marked TODO regions. Provided functions and signatures are fixed. */
int queue_init(Queue *q,size_t capacity){
/* STUDENT_BEGIN queue_init */
    if (!q || capacity == 0) {
        return -1;
    }
    memset(q, 0, sizeof *q);
    q->capacity = capacity;

    q->items[0] = calloc(capacity, sizeof(Record));
    if (!q->items[0]) {
        return -1;
    }
    q->items[1] = calloc(capacity, sizeof(Record));
    if (!q->items[1]) {
        free(q->items[0]);
        q->items[0] = NULL;
        return -1;
    }
    if (pthread_mutex_init(&q->lock, NULL) != 0) {
        goto fail_mem;
    }
    if (pthread_cond_init(&q->not_empty, NULL) != 0) {
        goto fail_lock;
    }
    if (pthread_cond_init(&q->not_full, NULL) != 0) {
        goto fail_not_empty;
    }
    return 0;

fail_not_empty:
    pthread_cond_destroy(&q->not_empty);
fail_lock:
    pthread_mutex_destroy(&q->lock);
fail_mem:
    free(q->items[0]);
    free(q->items[1]);
    q->items[0] = NULL;
    q->items[1] = NULL;
    return -1;
/* STUDENT_END queue_init */
}
int queue_push(Queue *q,const Record *r){
/* STUDENT_BEGIN queue_push */
    if (!q || !r || !q->items[0] || !q->items[1]) {
        return 0;
    }
    pthread_mutex_lock(&q->lock);
    while (!q->closed && q->count == q->capacity) {
        pthread_cond_wait(&q->not_full, &q->lock);
    }
    if (q->closed) {
        pthread_mutex_unlock(&q->lock);
        return 0;
    }

    int lane = (strcmp(r->severity, "ERROR") == 0 || strcmp(r->severity, "WARN") == 0) ? 1 : 0;
    size_t tail = (q->head[lane] + q->lane_count[lane]) % q->capacity;
    q->items[lane][tail] = *r;
    q->lane_count[lane]++;
    q->count++;
    q->accepted++;
    if (q->count > q->peak) {
        q->peak = q->count;
    }

    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
    return 1;
/* STUDENT_END queue_push */
}
int queue_pop(Queue *q,Record *r){
/* STUDENT_BEGIN queue_pop */
    if (!q || !r || !q->items[0] || !q->items[1]) {
        return 0;
    }
    pthread_mutex_lock(&q->lock);
    while (q->count == 0 && !q->closed) {
        pthread_cond_wait(&q->not_empty, &q->lock);
    }
    if (q->count == 0) {
        pthread_mutex_unlock(&q->lock);
        return 0;
    }

    int lane;
    if (q->lane_count[1] > 0 && q->lane_count[0] > 0) {
        if (q->high_streak < (unsigned)HIGH_BURST) {
            lane = 1;
            q->high_streak++;
        } else {
            lane = 0;
            q->high_streak = 0;
        }
    } else if (q->lane_count[1] > 0) {
        lane = 1;
        q->high_streak = 0;
    } else {
        lane = 0;
        q->high_streak = 0;
    }

    *r = q->items[lane][q->head[lane]];
    q->head[lane] = (q->head[lane] + 1) % q->capacity;
    q->lane_count[lane]--;
    q->count--;

    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);
    return 1;
/* STUDENT_END queue_pop */
}
void queue_close(Queue *q){
/* STUDENT_BEGIN queue_close */
    if (!q) {
        return;
    }
    pthread_mutex_lock(&q->lock);
    q->closed = 1;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->lock);
/* STUDENT_END queue_close */
}
void queue_destroy(Queue *q){
/* STUDENT_BEGIN queue_destroy */
    if (!q) {
        return;
    }
    pthread_cond_destroy(&q->not_full);
    pthread_cond_destroy(&q->not_empty);
    pthread_mutex_destroy(&q->lock);
    free(q->items[0]);
    free(q->items[1]);
    q->items[0] = NULL;
    q->items[1] = NULL;
/* STUDENT_END queue_destroy */
}
int engine_init(Engine *e,Clock clock,void *arg){
/* STUDENT_BEGIN engine_init */
    if (!e) {
        return -1;
    }
    memset(e, 0, sizeof *e);
    e->clock = clock ? clock : monotonic_ns;
    e->clock_arg = arg;
    e->audit = NULL;

    for (int i = 0; i < MAX_SERVERS; i++) {
        if (pthread_mutex_init(&e->lock[i], NULL) != 0) {
            for (int j = 0; j < i; j++) {
                pthread_mutex_destroy(&e->lock[j]);
            }
            return -1;
        }
    }
    return 0;
/* STUDENT_END engine_init */
}
/* Caller holds the corresponding server lock. */
static int rule_update(Rule *r,unsigned k,int64_t t){
/* STUDENT_BEGIN rule_update */
    if (!r || k == 0 || k > 5) {
        return 0;
    }

    unsigned kept = 0;
    for (unsigned i = 0; i < r->count; i++) {
        if (t - r->recent[i] < 10 * NS) {
            r->recent[kept++] = r->recent[i];
        }
    }
    if (kept == k) {
        memmove(&r->recent[0], &r->recent[1], (k - 1) * sizeof(int64_t));
        kept--;
    }
    r->recent[kept++] = t;
    r->count = kept;

    if (r->count < k) {
        return 0;
    }
    if (!r->has_alert || (t - r->last_alert) >= 60 * NS) {
        r->has_alert = 1;
        r->last_alert = t;
        r->alerts++;
        return 1;
    }
    r->suppressed++;
    return 0;
/* STUDENT_END rule_update */
}
void engine_process(Engine *e,const Record *r){
/* STUDENT_BEGIN engine_process */
    if (!e || !r || r->server < 1 || r->server > MAX_SERVERS) {
        return;
    }
    int idx = r->server - 1;
    int is_error = (strcmp(r->severity, "ERROR") == 0);
    int is_warn = (strcmp(r->severity, "WARN") == 0);
    int is_login = (is_warn && strcmp(r->service, "auth") == 0 && strcmp(r->message, "Login failed") == 0);

    int fire = 0;
    Alert ev;
    memset(&ev, 0, sizeof ev);

    pthread_mutex_lock(&e->lock[idx]);
    e->server[idx].total++;
    if (is_error) {
        e->server[idx].errors++;
        int64_t t = e->clock(e->clock_arg);
        if (rule_update(&e->server[idx].rules[0], 5, t)) {
            fire = 1;
            ev.server = r->server;
            ev.rule = 0;
            ev.time_ns = t;
        }
    } else if (is_warn) {
        e->server[idx].warns++;
        if (is_login) {
            int64_t t = e->clock(e->clock_arg);
            if (rule_update(&e->server[idx].rules[1], 3, t)) {
                fire = 1;
                ev.server = r->server;
                ev.rule = 1;
                ev.time_ns = t;
            }
        }
    }
    pthread_mutex_unlock(&e->lock[idx]);

    if (fire) {
        if (e->audit) {
            audit_send(e->audit, &ev);
        } else {
            printf("ALERT server=%d rule=%s time_ns=%lld\n",
                   ev.server, ev.rule == 0 ? "ERROR" : "LOGIN",
                   (long long)ev.time_ns);
            fflush(stdout);
        }
    }
/* STUDENT_END engine_process */
}
void engine_destroy(Engine *e){
/* STUDENT_BEGIN engine_destroy */
    if (!e) {
        return;
    }
    for (int i = 0; i < MAX_SERVERS; i++) {
        pthread_mutex_destroy(&e->lock[i]);
    }
/* STUDENT_END engine_destroy */
}
/* Fixed-size events are small enough for an atomic blocking pipe write.
 * The reader must still tolerate arbitrary short reads and EINTR. */
_Static_assert(sizeof(Alert) <= PIPE_BUF, "Alert must fit in PIPE_BUF");
static int audit_read_loop(int fd) {
/* STUDENT_BEGIN audit_read_loop */
    for (;;) {
        Alert ev;
        unsigned char *buf = (unsigned char *)&ev;
        size_t got = 0;
        while (got < sizeof ev) {
            ssize_t n = read(fd, buf + got, sizeof ev - got);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return 1;
            }
            if (n == 0) {
                return got == 0 ? 0 : 1;
            }
            got += (size_t)n;
        }
        if (ev.server < 1 || ev.server > MAX_SERVERS || (ev.rule != 0 && ev.rule != 1)) {
            return 1;
        }
        if (printf("ALERT server=%d rule=%s time_ns=%lld\n",
                   ev.server, ev.rule == 0 ? "ERROR" : "LOGIN",
                   (long long)ev.time_ns) < 0 || fflush(stdout) == EOF) {
            return 1;
        }
    }
/* STUDENT_END audit_read_loop */
}
int audit_start(Audit *a) {
/* STUDENT_BEGIN audit_start */
    if (!a) {
        return -1;
    }
    a->fd = -1;
    a->pid = -1;
    atomic_init(&a->failed, 0);

    struct sigaction ign;
    memset(&ign, 0, sizeof ign);
    ign.sa_handler = SIG_IGN;
    sigemptyset(&ign.sa_mask);
    sigaction(SIGPIPE, &ign, NULL);

    int fds[2];
    if (pipe(fds) < 0) {
        atomic_store(&a->failed, 1);
        return -1;
    }
    int f0 = fcntl(fds[0], F_GETFD);
    int f1 = fcntl(fds[1], F_GETFD);
    if (f0 < 0 || f1 < 0 ||
        fcntl(fds[0], F_SETFD, f0 | FD_CLOEXEC) < 0 ||
        fcntl(fds[1], F_SETFD, f1 | FD_CLOEXEC) < 0) {
        close(fds[0]);
        close(fds[1]);
        atomic_store(&a->failed, 1);
        return -1;
    }

    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    if (pid < 0) {
        close(fds[0]);
        close(fds[1]);
        atomic_store(&a->failed, 1);
        return -1;
    }
    if (pid == 0) {
        sigset_t block;
        sigemptyset(&block);
        sigaddset(&block, SIGINT);
        sigaddset(&block, SIGTERM);
        sigprocmask(SIG_BLOCK, &block, NULL);

        close(fds[1]);
        int rc = audit_read_loop(fds[0]);
        close(fds[0]);
        _exit(rc ? 1 : 0);
    }

    close(fds[0]);
    a->fd = fds[1];
    a->pid = pid;
    return 0;
/* STUDENT_END audit_start */
}
int audit_send(Audit *a, const Alert *event) {
/* STUDENT_BEGIN audit_send */
    if (!a || !event || a->fd < 0) {
        if (a) {
            atomic_store(&a->failed, 1);
        }
        return -1;
    }

    Alert copy;
    memset(&copy, 0, sizeof copy);
    copy.server = event->server;
    copy.rule = event->rule;
    copy.time_ns = event->time_ns;

    ssize_t n;
    do {
        n = write(a->fd, &copy, sizeof copy);
    } while (n < 0 && errno == EINTR);

    if (n != (ssize_t)sizeof copy) {
        atomic_store(&a->failed, 1);
        return -1;
    }
    return 0;
/* STUDENT_END audit_send */
}
int audit_finish(Audit *a) {
/* STUDENT_BEGIN audit_finish */
    if (!a) {
        return -1;
    }
    if (a->fd >= 0) {
        if (close(a->fd) < 0) {
            atomic_store(&a->failed, 1);
        }
        a->fd = -1;
    }
    if (a->pid > 0) {
        int status = 0;
        pid_t w;
        do {
            w = waitpid(a->pid, &status, 0);
        } while (w < 0 && errno == EINTR);
        a->pid = -1;
        if (w < 0 || !(WIFEXITED(status) && WEXITSTATUS(status) == 0)) {
            atomic_store(&a->failed, 1);
        }
    }
    return atomic_load(&a->failed) ? -1 : 0;
/* STUDENT_END audit_finish */
}
void *worker(void *p){
/* STUDENT_BEGIN worker */
    WorkerArgs *args = p;
    if (!args || !args->queue || !args->engine) {
        return NULL;
    }
    Record rec;
    while (queue_pop(args->queue, &rec)) {
        if (args->delay_us > 0) {
            sleep_us(args->delay_us);
        }
        engine_process(args->engine, &rec);
    }
    return NULL;
/* STUDENT_END worker */
}
int children_spawn(Children *c,int n,int port,int records,unsigned delay,unsigned seed){
/* STUDENT_BEGIN children_spawn */
    if (!c || n < 1 || n > MAX_SERVERS) {
        return -1;
    }
    memset(c, 0, sizeof *c);
    for (int i = 0; i < MAX_SERVERS; i++) {
        c->pid[i] = -1;
    }

    char port_s[32], rec_s[32], delay_s[32], seed_s[32];
    snprintf(port_s, sizeof port_s, "%d", port);
    snprintf(rec_s, sizeof rec_s, "%d", records);
    snprintf(delay_s, sizeof delay_s, "%u", delay);
    snprintf(seed_s, sizeof seed_s, "%u", seed);

    fflush(stdout);
    fflush(stderr);
    for (int i = 0; i < n; i++) {
        char id_s[16];
        snprintf(id_s, sizeof id_s, "%d", i + 1);
        pid_t pid = fork();
        if (pid < 0) {
            c->failed = 1;
            return -1;
        }
        if (pid == 0) {
            sigset_t empty;
            sigemptyset(&empty);
            sigprocmask(SIG_SETMASK, &empty, NULL);
            signal(SIGPIPE, SIG_DFL);
            signal(SIGINT, SIG_DFL);
            signal(SIGTERM, SIG_DFL);

            execl("./bin/loggen", "./bin/loggen", port_s, id_s, rec_s, delay_s, seed_s, (char *)NULL);
            _exit(127);
        }
        c->pid[i] = pid;
        c->n = i + 1;
    }
    return 0;
/* STUDENT_END children_spawn */
}
void children_poll(Children *c){
/* STUDENT_BEGIN children_poll */
    if (!c) {
        return;
    }
    for (int i = 0; i < c->n && i < MAX_SERVERS; i++) {
        if (c->pid[i] <= 0) {
            continue;
        }
        int status = 0;
        pid_t w = waitpid(c->pid[i], &status, WNOHANG);
        if (w == c->pid[i]) {
            c->pid[i] = -1;
            if (!(WIFEXITED(status) && WEXITSTATUS(status) == 0)) {
                c->failed = 1;
            }
        } else if (w < 0 && errno != EINTR) {
            c->pid[i] = -1;
            c->failed = 1;
        }
    }
/* STUDENT_END children_poll */
}
void children_stop(Children *c){
/* STUDENT_BEGIN children_stop */
    if (!c) {
        return;
    }
    for (int i = 0; i < c->n && i < MAX_SERVERS; i++) {
        if (c->pid[i] > 0) {
            kill(c->pid[i], SIGTERM);
        }
    }
/* STUDENT_END children_stop */
}
void children_join(Children *c){
/* STUDENT_BEGIN children_join */
    if (!c) {
        return;
    }
    for (int i = 0; i < c->n && i < MAX_SERVERS; i++) {
        if (c->pid[i] <= 0) {
            continue;
        }
        int status = 0;
        pid_t w;
        do {
            w = waitpid(c->pid[i], &status, 0);
        } while (w < 0 && errno == EINTR);
        c->pid[i] = -1;
        if (w < 0 || !(WIFEXITED(status) && WEXITSTATUS(status) == 0)) {
            c->failed = 1;
        }
    }
/* STUDENT_END children_join */
}
/* Provided callback adapter; queue_push copies the temporary input record. */
static int on_record(void *p,const Record *r){return queue_push(p,r);}
int run_project(int n,int workers,size_t capacity,int records,unsigned delay,unsigned seed,unsigned work_us){
/* STUDENT_BEGIN run_project */
    if (n < 1 || n > MAX_SERVERS || workers < 1 || workers > 64 || capacity == 0) {
        return 1;
    }

    int64_t t_start = monotonic_ns(NULL);
    struct rusage ru_start;
    memset(&ru_start, 0, sizeof ru_start);
    getrusage(RUSAGE_SELF, &ru_start);

    struct sigaction ign;
    memset(&ign, 0, sizeof ign);
    ign.sa_handler = SIG_IGN;
    sigemptyset(&ign.sa_mask);
    sigaction(SIGPIPE, &ign, NULL);

    sigset_t sigset, oldmask;
    sigemptyset(&sigset);
    sigaddset(&sigset, SIGINT);
    sigaddset(&sigset, SIGTERM);
    int mask_saved = (pthread_sigmask(SIG_BLOCK, &sigset, &oldmask) == 0);

    Queue queue;
    Engine engine;
    Audit audit;
    Children children;
    memset(&children, 0, sizeof children);
    for (int i = 0; i < MAX_SERVERS; i++) {
        children.pid[i] = -1;
    }

    Input *in = NULL;
    pthread_t *tids = NULL;
    WorkerArgs wargs = { &queue, &engine, work_us };

    int queue_ready = 0;
    int engine_ready = 0;
    int audit_ready = 0;
    int input_started = 0;
    int workers_started = 0;
    int interrupted = 0;
    int failed = 0;
    int port = 0;

    if (queue_init(&queue, capacity) != 0) {
        failed = 1;
        goto shutdown;
    }
    queue_ready = 1;

    if (engine_init(&engine, NULL, NULL) != 0) {
        failed = 1;
        goto shutdown;
    }
    engine_ready = 1;

    if (audit_start(&audit) != 0) {
        failed = 1;
        goto shutdown;
    }
    audit_ready = 1;
    engine.audit = &audit;

    in = input_open(n, &port);
    if (!in) {
        failed = 1;
        goto shutdown;
    }

    if (children_spawn(&children, n, port, records, delay, seed) != 0) {
        failed = 1;
        goto shutdown;
    }

    tids = calloc((size_t)workers, sizeof(pthread_t));
    if (!tids) {
        failed = 1;
        goto shutdown;
    }
    for (int i = 0; i < workers; i++) {
        if (pthread_create(&tids[i], NULL, worker, &wargs) != 0) {
            failed = 1;
            goto shutdown;
        }
        workers_started = i + 1;
    }

    if (input_start(in, on_record, &queue) != 0) {
        failed = 1;
        goto shutdown;
    }
    input_started = 1;

    fprintf(stderr, "READY\n");
    fflush(stderr);

    for (;;) {
        children_poll(&children);
        if (input_failed(in) || children.failed || atomic_load(&audit.failed)) {
            failed = 1;
            break;
        }
        if (input_done(in)) {
            break;
        }

        struct timespec ts = { 0, 1000000L }; /* 1 ms */
        int sig = sigtimedwait(&sigset, NULL, &ts);
        if (sig == SIGINT || sig == SIGTERM) {
            interrupted = 1;
            break;
        } else if (sig < 0 && errno != EAGAIN && errno != EINTR) {
            failed = 1;
            break;
        }
    }

shutdown:
    if (interrupted || failed) {
        if (children.n > 0) {
            children_stop(&children);
        }
        if (in) {
            stop_input(in);
        }
    }

    if (input_started) {
        join_input(in);
        input_started = 0;
    }
    if (!interrupted && in && input_failed(in)) {
        failed = 1;
    }

    if (queue_ready) {
        queue_close(&queue);
    }
    for (int i = 0; i < workers_started; i++) {
        pthread_join(tids[i], NULL);
    }
    free(tids);
    tids = NULL;

    if (children.n > 0) {
        children_join(&children);
        if (!interrupted && children.failed) {
            failed = 1;
        }
    }

    if (audit_ready) {
        if (audit_finish(&audit) != 0) {
            failed = 1;
        }
        audit_ready = 0;
    }

    if (queue_ready && engine_ready) {
        int64_t t_end = monotonic_ns(NULL);
        double seconds = (double)(t_end - t_start) / (double)NS;
        if (seconds <= 0.0) {
            seconds = 1e-9;
        }

        struct rusage ru_end;
        double cpu_seconds = 0.0;
        long rss_kb = 0;
        if (getrusage(RUSAGE_SELF, &ru_end) == 0) {
            double end_cpu = (double)ru_end.ru_utime.tv_sec + (double)ru_end.ru_utime.tv_usec / 1e6
                           + (double)ru_end.ru_stime.tv_sec + (double)ru_end.ru_stime.tv_usec / 1e6;
            double start_cpu = (double)ru_start.ru_utime.tv_sec + (double)ru_start.ru_utime.tv_usec / 1e6
                             + (double)ru_start.ru_stime.tv_sec + (double)ru_start.ru_stime.tv_usec / 1e6;
            cpu_seconds = end_cpu - start_cpu;
            if (cpu_seconds < 0.0) {
                cpu_seconds = 0.0;
            }
            rss_kb = ru_end.ru_maxrss;
        }
        print_summary(&queue, &engine, interrupted, failed, seconds, cpu_seconds, rss_kb);
    }

    if (in) {
        input_free(in);
        in = NULL;
    }
    if (engine_ready) {
        engine_destroy(&engine);
    }
    if (queue_ready) {
        queue_destroy(&queue);
    }
    if (mask_saved) {
        pthread_sigmask(SIG_SETMASK, &oldmask, NULL);
    }
    return failed ? 1 : 0;
/* STUDENT_END run_project */
}
