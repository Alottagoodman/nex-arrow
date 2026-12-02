#ifndef NEX_ARROW_RING_H
#define NEX_ARROW_RING_H

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

#if defined(__aarch64__) && defined(__APPLE__)
#define NA_CACHE_LINE 128
#else
#define NA_CACHE_LINE 64
#endif

#define NA_MAGIC 0x4E45584152524F57ULL
#define NA_VERSION 1U
#define NA_SLOT_SIZE 16777216U

typedef struct {
    _Alignas(NA_CACHE_LINE) _Atomic uint64_t sequence;
    _Atomic uint32_t length;
    uint32_t reserved;
    uint8_t payload[NA_SLOT_SIZE];
} na_cell_t;

typedef struct {
    uint64_t magic;
    uint32_t version;
    uint32_t capacity;
    uint32_t slot_size;
    uint32_t mask;
    _Alignas(NA_CACHE_LINE) _Atomic uint64_t enqueue_pos;
    _Alignas(NA_CACHE_LINE) _Atomic uint64_t dequeue_pos;
    _Alignas(NA_CACHE_LINE) na_cell_t cells[];
} na_ring_header_t;

typedef struct {
    na_ring_header_t *hdr;
    size_t map_size;
    int fd;
} na_ring_t;

na_ring_t *na_create(const char *name, uint32_t capacity);
na_ring_t *na_open(const char *name);
void na_close(na_ring_t *ring);
int na_unlink(const char *name);

int na_reserve(na_ring_t *ring, uint64_t *out_token, void **out_ptr);
int na_commit(na_ring_t *ring, uint64_t token, uint32_t length);
int na_acquire(na_ring_t *ring, uint64_t *out_token, void **out_ptr, uint32_t *out_len);
int na_release(na_ring_t *ring, uint64_t token);
int na_publish(na_ring_t *ring, const void *data, uint32_t length);

uint32_t na_capacity(const na_ring_t *ring);
uint32_t na_slot_size(const na_ring_t *ring);

#endif