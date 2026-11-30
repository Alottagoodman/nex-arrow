#ifndef NEX_ARROW_RING_H
#define NEX_ARROW_RING_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct na_ring na_ring;

/* 16 MiB (16,777,216 bytes) fixed slot size for high-throughput PyArrow batch streams */
#define NA_SLOT_SIZE 16777216u

na_ring *na_create(const char *name, uint32_t capacity);
na_ring *na_open(const char *name);
void na_close(na_ring *ring);
int na_unlink(const char *name);
int na_reserve(na_ring *ring, uint64_t *token, void **payload);
int na_commit(na_ring *ring, uint64_t token, uint32_t length);
int na_acquire(na_ring *ring, uint64_t *token, const void **payload, uint32_t *length);
int na_release(na_ring *ring, uint64_t token);
int na_publish(na_ring *ring, const void *payload, uint32_t length);
uint32_t na_capacity(const na_ring *ring);
uint32_t na_slot_size(const na_ring *ring);

#ifdef __cplusplus
}
#endif

#endif
