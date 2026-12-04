// Contracts v2.0 fake Whisperbook processor library for Companion worker pool tests.
// Exports:
//   - wb_fake_call_with_events(invocation_json, store_path, event_cb, cancel_cb, user_data)
//   - wb_fake_free(ptr)
//
// Keeps a static `calls` counter across warm calls in the same worker process.
// Payload modes:
//   - default: emits 1 progress event (done=calls, total=calls, message=store_path) + completed.
//   - "crash": calls abort().
//   - "chatty": writes to stdout before answering (verifies fd-duped protocol channel isolation).
//   - "sleep": writes <store>/sleeping.pid and sleeps 30s without checking cancel (hard-kill path).
//   - "coop_cancel": emits live progress(0/10, "started"), polls cancel_cb every 10ms, and on cancel
//                    emits cancelled event cleanly WITHOUT dying (keeps warm worker alive!).
//   - "stream_steps": emits 3 live progress events separated by 25ms via event_cb, then completed.
//   - "nap": sleeps `ms` milliseconds and emits progress("window", done=start_ms, total=end_ms).
//   - "inode": emits progress("inode", done=ino, total=ino) for <store>/<inode_path>.
// Extra payload directives:
//   - "emit_sha", "emit_len", "emit_media": includes output_ref in completed result.
//   - "stage_dir": creates <store>/<stage_dir>/staged to verify post-job store pruning.
//   - "list_path": emits progress("list:<csv>") of <store>/<list_path>.
//   - "write_path" / "rewrite_path": mutates files inside store to verify read-only & inode safety.

#include <dirent.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

typedef void (*wb_event_cb)(const char *event_json, void *user_data);
typedef bool (*wb_cancel_cb)(void *user_data);

static int calls = 0;

static void field(const char *json, const char *key, char *out, size_t cap) {
    char pat[64];
    snprintf(pat, sizeof pat, "\"%s\":\"", key);
    out[0] = 0;
    const char *p = strstr(json, pat);
    if (!p) return;
    p += strlen(pat);
    size_t n = 0;
    while (*p && *p != '"' && n + 1 < cap) out[n++] = *p++;
    out[n] = 0;
}

static void object(const char *json, const char *key, char *out, size_t cap) {
    char pat[64];
    snprintf(pat, sizeof pat, "\"%s\":{", key);
    snprintf(out, cap, "{}");
    const char *start = strstr(json, pat);
    if (!start) return;
    start += strlen(pat) - 1;
    int depth = 0, quoted = 0;
    const char *p = start;
    for (; *p; p++) {
        if (quoted) {
            if (*p == '\\' && p[1]) p++;
            else if (*p == '"') quoted = 0;
        } else if (*p == '"') {
            quoted = 1;
        } else if (*p == '{') {
            depth++;
        } else if (*p == '}' && --depth == 0) {
            break;
        }
    }
    size_t n = (size_t)(p - start) + 1;
    if (!*p || n + 1 > cap) return;
    memcpy(out, start, n);
    out[n] = 0;
}

static void array(const char *json, const char *key, char *out, size_t cap) {
    char pat[64];
    snprintf(pat, sizeof pat, "\"%s\":[", key);
    snprintf(out, cap, "[]");
    const char *start = strstr(json, pat);
    if (!start) return;
    start += strlen(pat) - 1;
    int depth = 0, quoted = 0;
    const char *p = start;
    for (; *p; p++) {
        if (quoted) {
            if (*p == '\\' && p[1]) p++;
            else if (*p == '"') quoted = 0;
        } else if (*p == '"') {
            quoted = 1;
        } else if (*p == '[') {
            depth++;
        } else if (*p == ']' && --depth == 0) {
            break;
        }
    }
    size_t n = (size_t)(p - start) + 1;
    if (!*p || n + 1 > cap) return;
    memcpy(out, start, n);
    out[n] = 0;
}

static long number(const char *json, const char *key) {
    char pat[64];
    snprintf(pat, sizeof pat, "\"%s\":", key);
    const char *p = strstr(json, pat);
    return p ? atol(p + strlen(pat)) : 0;
}

static long long now_ms(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (long long)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static void sleep_ms(long ms) {
    struct timespec d = {ms / 1000, (ms % 1000) * 1000000L};
    nanosleep(&d, NULL);
}

static void list_tree(const char *root, const char *rel, char *out, size_t cap, size_t *n) {
    char path[4600];
    snprintf(path, sizeof path, rel[0] ? "%s/%s" : "%s%s", root, rel);
    DIR *d = opendir(path);
    if (!d) return;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        char child[1024], full[5700];
        snprintf(child, sizeof child, rel[0] ? "%s/%s" : "%s%s", rel, e->d_name);
        if (*n + strlen(child) + 2 < cap)
            *n += (size_t)snprintf(out + *n, cap - *n, "%s%s", *n ? "," : "", child);
        snprintf(full, sizeof full, "%s/%s", root, child);
        struct stat st;
        if (lstat(full, &st) == 0 && S_ISDIR(st.st_mode)) list_tree(root, child, out, cap, n);
    }
    closedir(d);
}

static void escape(const char *s, char *out, size_t cap) {
    size_t n = 0;
    for (; *s && n + 3 < cap; s++) {
        if (*s == '"' || *s == '\\') out[n++] = '\\';
        out[n++] = *s;
    }
    out[n] = 0;
}

static void emit_ev(wb_event_cb cb, void *ud, const char *ev) {
    if (cb) cb(ev, ud);
}

char *wb_fake_call_with_events(
    const char *invocation_json,
    const char *store_path,
    wb_event_cb event_cb,
    wb_cancel_cb cancel_cb,
    void *user_data
) {
    if (strstr(invocation_json, "\"mode\":\"crash\"")) abort();
    if (strstr(invocation_json, "\"mode\":\"chatty\"")) {
        printf("chatty processor: loading models\n");
        fflush(stdout);
    }
    if (strstr(invocation_json, "\"mode\":\"sleep\"")) {
        char marker[4096];
        snprintf(marker, sizeof marker, "%s/sleeping.pid", store_path);
        FILE *f = fopen(marker, "w");
        if (f) {
            fprintf(f, "%d\n", (int)getpid());
            fclose(f);
        }
        sleep(30);
    }

    char exec_id[256], attempt[256];
    field(invocation_json, "execution_id", exec_id, sizeof exec_id);
    field(invocation_json, "attempt_id", attempt, sizeof attempt);

    calls++;

    // Cooperative cancel mode: stream progress immediately, then wait for cancel_cb!
    if (strstr(invocation_json, "\"mode\":\"coop_cancel\"")) {
        char ev[2048];
        snprintf(ev, sizeof ev,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":0,"
            "\"type\":\"progress\",\"done\":%d,\"total\":10,\"message\":\"coop_started\"}",
            exec_id, attempt, calls);
        emit_ev(event_cb, user_data, ev);

        for (int i = 0; i < 1000; i++) {
            if (cancel_cb && cancel_cb(user_data)) {
                snprintf(ev, sizeof ev,
                    "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":1,"
                    "\"type\":\"cancelled\",\"error\":{\"code\":\"cancelled\","
                    "\"message\":\"Cancelled cooperatively\",\"retryable\":false}}",
                    exec_id, attempt);
                emit_ev(event_cb, user_data, ev);
                char *ret = malloc(4);
                strcpy(ret, "[]");
                return ret;
            }
            sleep_ms(10);
        }
    }

    char rel[256], path[4600], emit[1024] = "";
    field(invocation_json, "write_path", rel, sizeof rel);
    if (rel[0]) {
        snprintf(path, sizeof path, "%s/%s", store_path, rel);
        FILE *f = fopen(path, "w");
        if (!f) abort();
        fputs("overwritten in place", f);
        fclose(f);
    }
    field(invocation_json, "rewrite_path", rel, sizeof rel);
    if (rel[0]) {
        char tmp[4700], buf[65536];
        snprintf(path, sizeof path, "%s/%s", store_path, rel);
        snprintf(tmp, sizeof tmp, "%s.tmp", path);
        FILE *in = fopen(path, "r"), *out = fopen(tmp, "w");
        if (!in || !out) abort();
        size_t got;
        while ((got = fread(buf, 1, sizeof buf, in)) > 0) fwrite(buf, 1, got, out);
        fclose(in);
        fclose(out);
        if (rename(tmp, path) != 0) abort();
    }
    field(invocation_json, "stage_dir", rel, sizeof rel);
    if (rel[0]) {
        snprintf(path, sizeof path, "%s/%s", store_path, rel);
        mkdir(path, 0700);
        snprintf(path, sizeof path, "%s/%s/staged", store_path, rel);
        FILE *f = fopen(path, "w");
        if (!f) abort();
        fputs("staged", f);
        fclose(f);
    }
    char listing[8192] = "";
    field(invocation_json, "list_path", rel, sizeof rel);
    int list = rel[0] != 0;
    if (list) {
        size_t used = 0;
        snprintf(path, sizeof path, "%s/%s", store_path, rel);
        list_tree(path, "", listing, sizeof listing, &used);
    }
    char emit_sha[128], emit_media[128];
    field(invocation_json, "emit_sha", emit_sha, sizeof emit_sha);
    field(invocation_json, "emit_media", emit_media, sizeof emit_media);
    if (emit_sha[0])
        snprintf(emit, sizeof emit,
            "{\"schema_id\":\"whisperbook.blob\",\"schema_version\":2,"
            "\"sha256\":\"%s\",\"media_type\":\"%s\",\"byte_length\":%ld}",
            emit_sha, emit_media, number(invocation_json, "emit_len"));

    long long started = now_ms();
    int nap = strstr(invocation_json, "\"mode\":\"nap\"") != NULL;
    if (nap) {
        long ms = number(invocation_json, "ms");
        sleep_ms(ms);
    }
    long long ended = now_ms();

    size_t len = strlen(invocation_json) + 64;
    char *profile = malloc(len);
    char *semantic_settings = malloc(len);
    char *model_assets = malloc(len);
    object(invocation_json, "execution_profile", profile, len);
    object(profile, "semantic_settings", semantic_settings, len);
    array(profile, "model_assets", model_assets, len);

    char profile_id[128], adapter[128], version[64];
    field(profile, "profile_id", profile_id, sizeof profile_id);
    field(profile, "adapter_id", adapter, sizeof adapter);
    field(profile, "adapter_version", version, sizeof version);

    size_t store_cap = 2 * strlen(store_path) + 4;
    char *store = malloc(store_cap);
    escape(store_path, store, store_cap);

    int sequence = 0;
    char ev[16384];

    if (strstr(invocation_json, "\"mode\":\"stream_steps\"")) {
        for (int step = 1; step <= 3; step++) {
            snprintf(ev, sizeof ev,
                "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
                "\"type\":\"progress\",\"done\":%d,\"total\":3,\"message\":\"step-%d\"}",
                exec_id, attempt, sequence++, step, step);
            emit_ev(event_cb, user_data, ev);
            sleep_ms(25);
        }
    } else {
        snprintf(ev, sizeof ev,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":%d,\"total\":%d,\"message\":\"%s\"}",
            exec_id, attempt, sequence++, calls, calls, store);
        emit_ev(event_cb, user_data, ev);
    }

    if (nap) {
        snprintf(ev, sizeof ev,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":%lld,\"total\":%lld,\"message\":\"window\"}",
            exec_id, attempt, sequence++, started, ended);
        emit_ev(event_cb, user_data, ev);
    }
    if (strstr(invocation_json, "\"mode\":\"inode\"")) {
        field(invocation_json, "inode_path", rel, sizeof rel);
        snprintf(path, sizeof path, "%s/%s", store_path, rel);
        struct stat st;
        long long ino = stat(path, &st) == 0 ? (long long)st.st_ino : 0;
        snprintf(ev, sizeof ev,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":%lld,\"total\":%lld,\"message\":\"inode\"}",
            exec_id, attempt, sequence++, ino, ino);
        emit_ev(event_cb, user_data, ev);
    }
    if (list) {
        snprintf(ev, sizeof ev,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":0,\"total\":0,\"message\":\"list:%s\"}",
            exec_id, attempt, sequence++, listing);
        emit_ev(event_cb, user_data, ev);
    }

    // Build SemanticExecutionProfile (runtime_hints intentionally stripped per Contracts v2.0!)
    size_t cap = strlen(semantic_settings) + strlen(model_assets) + strlen(emit) + 4096;
    char *completed = malloc(cap);
    snprintf(completed, cap,
        "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
        "\"type\":\"completed\",\"result\":{\"input_dependencies\":[],"
        "\"output_refs\":[%s],\"coverage\":{\"status\":\"complete\"},"
        "\"implementation_provenance\":{\"adapter_id\":\"%s\","
        "\"adapter_version\":\"%s\",\"execution_profile\":{"
        "\"profile_id\":\"%s\",\"adapter_id\":\"%s\",\"adapter_version\":\"%s\","
        "\"model_assets\":%s,\"semantic_settings\":%s},"
        "\"diagnostic\":true},\"quality_observations\":[]}}",
        exec_id, attempt, sequence, emit, adapter, version,
        profile_id, adapter, version, model_assets, semantic_settings);
    emit_ev(event_cb, user_data, completed);

    free(completed);
    free(store);
    free(profile);
    free(semantic_settings);
    free(model_assets);

    char *ret = malloc(4);
    strcpy(ret, "[]");
    return ret;
}

void wb_fake_free(char *p) { free(p); }
