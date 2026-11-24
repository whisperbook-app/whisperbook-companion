// Fake Whisperbook processor library for worker tests.
// Keeps a static call counter. Each call answers two events: a `progress`
// event whose `done`/`total` carry the counter and whose `message` carries the
// store path, then a `completed` event with a standard v1 result.
// Payload modes: "crash" aborts; "sleep" writes <store>/sleeping.pid and sleeps
// 30 s before answering; "chatty" prints to stdout before answering; "nap"
// sleeps the payload's "ms" milliseconds and adds a second progress event,
// message "window", whose done/total are the call's monotonic start/end in ms.
// "inode" adds a progress event, message "inode", whose done/total are the
// inode (0 when absent) of <store>/<payload "inode_path">.
// Independent of the mode: "write_path" truncates and rewrites that file in
// place (abort() if it cannot); "rewrite_path" replaces that file by a copy of
// itself through a temp file and rename; "stage_dir" makes that directory and
// writes a file "staged" in it (as Voice stages its engine in engine-work/);
// "list_path" adds a progress event whose message is "list:" and the
// comma-separated paths of every entry under <store>/<list_path>, recursively,
// relative to it; "emit_sha" (with "emit_len", "emit_media") lists one output
// ref in the completed result.
#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/stat.h>
#include <unistd.h>

static int calls = 0;

// Copies the string value of "key":"..." from json into out (no unescaping).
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

// Copies the JSON object value of "key":{...} from json into out, or "{}".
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

// Returns the integer value of "key":N in json, or 0.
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

// Appends to out (at *n) the paths of every entry under root/rel, recursively,
// relative to root and comma-separated.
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

// Writes s into out as JSON string content, escaping quotes and backslashes.
static void escape(const char *s, char *out, size_t cap) {
    size_t n = 0;
    for (; *s && n + 3 < cap; s++) {
        if (*s == '"' || *s == '\\') out[n++] = '\\';
        out[n++] = *s;
    }
    out[n] = 0;
}

char *wb_fake_call(const char *store_path, const char *invocation_json) {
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
            "{\"schema_id\":\"whisperbook.blob\",\"schema_version\":1,"
            "\"sha256\":\"%s\",\"media_type\":\"%s\",\"byte_length\":%ld}",
            emit_sha, emit_media, number(invocation_json, "emit_len"));
    long long started = now_ms();
    int nap = strstr(invocation_json, "\"mode\":\"nap\"") != NULL;
    if (nap) {
        long ms = number(invocation_json, "ms");
        struct timespec d = {ms / 1000, (ms % 1000) * 1000000L};
        nanosleep(&d, NULL);
    }
    long long ended = now_ms();
    calls++;
    char exec_id[256], attempt[256], adapter[128], version[64];
    field(invocation_json, "execution_id", exec_id, sizeof exec_id);
    field(invocation_json, "attempt_id", attempt, sizeof attempt);
    size_t len = strlen(invocation_json) + 3;
    char *profile = malloc(len);
    object(invocation_json, "execution_profile", profile, len);
    field(profile, "adapter_id", adapter, sizeof adapter);
    field(profile, "adapter_version", version, sizeof version);
    size_t store_cap = 2 * strlen(store_path) + 4;
    char *store = malloc(store_cap);
    escape(store_path, store, store_cap);
    size_t cap = strlen(profile) + strlen(store) + strlen(emit) + strlen(listing) + 4 * (sizeof exec_id + sizeof attempt) + 1024;
    char *out = malloc(cap);
    size_t n = (size_t)snprintf(out, cap,
        "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":0,"
        "\"type\":\"progress\",\"done\":%d,\"total\":%d,\"message\":\"%s\"}\n",
        exec_id, attempt, calls, calls, store);
    int sequence = 1;
    if (nap) {
        n += (size_t)snprintf(out + n, cap - n,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":%lld,\"total\":%lld,"
            "\"message\":\"window\"}\n",
            exec_id, attempt, sequence++, started, ended);
    }
    if (strstr(invocation_json, "\"mode\":\"inode\"")) {
        field(invocation_json, "inode_path", rel, sizeof rel);
        snprintf(path, sizeof path, "%s/%s", store_path, rel);
        struct stat st;
        long long ino = stat(path, &st) == 0 ? (long long)st.st_ino : 0;
        n += (size_t)snprintf(out + n, cap - n,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":%lld,\"total\":%lld,"
            "\"message\":\"inode\"}\n",
            exec_id, attempt, sequence++, ino, ino);
    }
    if (list) {
        n += (size_t)snprintf(out + n, cap - n,
            "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
            "\"type\":\"progress\",\"done\":0,\"total\":0,"
            "\"message\":\"list:%s\"}\n",
            exec_id, attempt, sequence++, listing);
    }
    snprintf(out + n, cap - n,
        "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":%d,"
        "\"type\":\"completed\",\"result\":{\"input_dependencies\":[],"
        "\"output_refs\":[%s],\"coverage\":{\"status\":\"complete\"},"
        "\"implementation_provenance\":{\"adapter_id\":\"%s\","
        "\"adapter_version\":\"%s\",\"execution_profile\":%s,"
        "\"diagnostic\":true},\"quality_observations\":[]}}\n",
        exec_id, attempt, sequence, emit, adapter, version, profile);
    free(store);
    free(profile);
    return out;
}

void wb_fake_free(char *p) { free(p); }
