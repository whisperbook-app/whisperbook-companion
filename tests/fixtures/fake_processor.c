// Fake Whisperbook processor library for worker tests.
// Keeps a static call counter, answers one `completed` event per call.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

char *wb_fake_call(const char *store_path, const char *invocation_json) {
    if (strstr(invocation_json, "\"mode\":\"crash\"")) abort();
    calls++;
    char exec_id[128], attempt[128];
    field(invocation_json, "execution_id", exec_id, sizeof exec_id);
    field(invocation_json, "attempt_id", attempt, sizeof attempt);
    size_t cap = strlen(store_path) + 512;
    char *out = malloc(cap);
    snprintf(out, cap,
        "{\"execution_id\":\"%s\",\"attempt_id\":\"%s\",\"sequence\":0,"
        "\"type\":\"completed\",\"result\":{\"calls\":%d,\"store\":\"%s\"}}\n",
        exec_id, attempt, calls, store_path);
    return out;
}

void wb_fake_free(char *p) { free(p); }
