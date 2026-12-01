#ifndef SHA256_H
#define SHA256_H
#include <stddef.h>

#define SHA256_HEX_LEN 64

/* SHA-256 of a buffer as 64 lowercase hex characters plus a NUL (§13). */
void sha256_hex(const void *data, size_t len, char out[SHA256_HEX_LEN + 1]);

#endif
