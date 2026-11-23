// Fake Whisperbook processor library for worker tests.
// Keeps a static call counter. Each call answers two events: a `progress`
// event whose `done`/`total` carry the counter and whose `message` carries the
// store path, then a `completed` event with a standard v1 result.
// Payload modes: "crash" aborts; "sleep" writes <store>/sleeping.pid and sleeps
// 30 s before answering; "chatty" prints to stdout before answering.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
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
    size_t cap = strlen(profile) + strlen(store) + 2 * (sizeof exec_id + sizeof attempt) + 1024;
    char *out = malloc(cap);
    snprintf(out, cap,
        "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":0,"
        "\"type\":\"progress\",\"done\":%d,\"total\":%d,\"message\":\"%s\"}\n"
        "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":1,"
        "\"type\":\"completed\",\"result\":{\"input_dependencies\":[],"
        "\"output_refs\":[],\"coverage\":{\"status\":\"complete\"},"
        "\"implementation_provenance\":{\"adapter_id\":\"%s\","
        "\"adapter_version\":\"%s\",\"execution_profile\":%s,"
        "\"diagnostic\":true},\"quality_observations\":[]}}\n",
        exec_id, attempt, calls, calls, store,
        exec_id, attempt, adapter, version, profile);
    free(store);
    free(profile);
    return out;
}

void wb_fake_free(char *p) { free(p); }
