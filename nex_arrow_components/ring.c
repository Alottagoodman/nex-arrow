#include "ring.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

static int is_power_of_two(uint32_t v) {
    return v >= 2 && (v & (v - 1)) == 0;
}

static size_t compute_ring_bytes(uint32_t capacity) {
    return sizeof(na_ring_header_t) + ((size_t)capacity * sizeof(na_cell_t));
}

/*
 * Darwin/macOS enforces PSHMNAMLEN = 31 bytes on shm_open() names.
 * Fold names > 30 bytes deterministically into 28-byte "/na_<24hex>" identifiers.
 */
static void normalize_shm_name(const char *name, char *out, size_t out_sz) {
    size_t len = strlen(name);
    if (len <= 30 && name[0] == '/') {
        snprintf(out, out_sz, "%s", name);
        return;
    }
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < len; i++) {
        uint8_t c = (uint8_t)name[i];
        h1 = (h1 ^ c) * 1099511628211ULL;
        h2 = (h2 ^ (uint64_t)(c + 31U)) * 1099511628211ULL;
    }
    snprintf(out, out_sz, "/na_%016llx%08x", (unsigned long long)h1, (uint32_t)(h2 >> 32));
}

na_ring_t *na_create(const char *name, uint32_t capacity) {
    if (!name || !is_power_of_two(capacity)) {
        return NULL;
    }
    char shm_buf[32];
    normalize_shm_name(name, shm_buf, sizeof(shm_buf));

    size_t total = compute_ring_bytes(capacity);
    int fd = shm_open(shm_buf, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (fd < 0) {
        return NULL;
    }
    if (ftruncate(fd, (off_t)total) != 0) {
        close(fd);
        shm_unlink(shm_buf);
        return NULL;
    }
    void *mem = mmap(NULL, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mem == MAP_FAILED) {
        close(fd);
        shm_unlink(shm_buf);
        return NULL;
    }

    na_ring_header_t *hdr = (na_ring_header_t *)mem;
    hdr->magic = NA_MAGIC;
    hdr->version = NA_VERSION;
    hdr->capacity = capacity;
    hdr->slot_size = NA_SLOT_SIZE;
    hdr->mask = capacity - 1U;
    atomic_init(&hdr->enqueue_pos, 0);
    atomic_init(&hdr->dequeue_pos, 0);
    for (uint32_t i = 0; i < capacity; i++) {
        atomic_init(&hdr->cells[i].sequence, (uint64_t)i);
        atomic_init(&hdr->cells[i].length, 0U);
        hdr->cells[i].reserved = 0U;
    }

    na_ring_t *ring = (na_ring_t *)calloc(1, sizeof(na_ring_t));
    if (!ring) {
        munmap(mem, total);
        close(fd);
        shm_unlink(shm_buf);
        return NULL;
    }
    ring->hdr = hdr;
    ring->map_size = total;
    ring->fd = fd;
    return ring;
}

na_ring_t *na_open(const char *name) {
    if (!name) {
        return NULL;
    }
    char shm_buf[32];
    normalize_shm_name(name, shm_buf, sizeof(shm_buf));

    int fd = shm_open(shm_buf, O_RDWR, 0600);
    if (fd < 0) {
        return NULL;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || (size_t)st.st_size < sizeof(na_ring_header_t)) {
        close(fd);
        return NULL;
    }
    size_t map_sz = (size_t)st.st_size;
    void *mem = mmap(NULL, map_sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mem == MAP_FAILED) {
        close(fd);
        return NULL;
    }
    na_ring_header_t *hdr = (na_ring_header_t *)mem;
    if (hdr->magic != NA_MAGIC || hdr->version != NA_VERSION ||
        !is_power_of_two(hdr->capacity) || hdr->slot_size != NA_SLOT_SIZE) {
        munmap(mem, map_sz);
        close(fd);
        return NULL;
    }
    size_t expected = compute_ring_bytes(hdr->capacity);
    /* Permit Darwin 16KB Mach VM page-rounding padding up to 64KB */
    if (map_sz < expected || map_sz > expected + 65536U) {
        munmap(mem, map_sz);
        close(fd);
        return NULL;
    }

    na_ring_t *ring = (na_ring_t *)calloc(1, sizeof(na_ring_t));
    if (!ring) {
        munmap(mem, map_sz);
        close(fd);
        return NULL;
    }
    ring->hdr = hdr;
    ring->map_size = map_sz;
    ring->fd = fd;
    return ring;
}

void na_close(na_ring_t *ring) {
    if (!ring) {
        return;
    }
    if (ring->hdr && ring->hdr != MAP_FAILED) {
        munmap(ring->hdr, ring->map_size);
    }
    if (ring->fd >= 0) {
        close(ring->fd);
    }
    free(ring);
}

int na_unlink(const char *name) {
    if (!name) {
        return -1;
    }
    char shm_buf[32];
    normalize_shm_name(name, shm_buf, sizeof(shm_buf));
    return shm_unlink(shm_buf);
}

int na_reserve(na_ring_t *ring, uint64_t *out_token, void **out_ptr) {
    if (!ring || !ring->hdr || !out_token || !out_ptr) {
        return -1;
    }
    na_ring_header_t *hdr = ring->hdr;
    uint64_t pos = atomic_load_explicit(&hdr->enqueue_pos, memory_order_relaxed);
    for (;;) {
        na_cell_t *cell = &hdr->cells[pos & hdr->mask];
        uint64_t seq = atomic_load_explicit(&cell->sequence, memory_order_acquire);
        int64_t diff = (int64_t)seq - (int64_t)pos;
        if (diff == 0) {
            if (atomic_compare_exchange_weak_explicit(
                    &hdr->enqueue_pos, &pos, pos + 1, memory_order_relaxed, memory_order_relaxed)) {
                *out_token = pos;
                *out_ptr = (void *)cell->payload;
                return 1;
            }
        } else if (diff < 0) {
            return 0;
        } else {
            pos = atomic_load_explicit(&hdr->enqueue_pos, memory_order_relaxed);
        }
    }
}

int na_commit(na_ring_t *ring, uint64_t token, uint32_t length) {
    if (!ring || !ring->hdr || length > NA_SLOT_SIZE) {
        return -1;
    }
    na_ring_header_t *hdr = ring->hdr;
    na_cell_t *cell = &hdr->cells[token & hdr->mask];
    atomic_store_explicit(&cell->length, length, memory_order_relaxed);
    atomic_store_explicit(&cell->sequence, token + 1, memory_order_release);
    return 1;
}

int na_acquire(na_ring_t *ring, uint64_t *out_token, void **out_ptr, uint32_t *out_len) {
    if (!ring || !ring->hdr || !out_token || !out_ptr || !out_len) {
        return -1;
    }
    na_ring_header_t *hdr = ring->hdr;
    uint64_t pos = atomic_load_explicit(&hdr->dequeue_pos, memory_order_relaxed);
    for (;;) {
        na_cell_t *cell = &hdr->cells[pos & hdr->mask];
        uint64_t seq = atomic_load_explicit(&cell->sequence, memory_order_acquire);
        int64_t diff = (int64_t)seq - (int64_t)(pos + 1);
        if (diff == 0) {
            if (atomic_compare_exchange_weak_explicit(
                    &hdr->dequeue_pos, &pos, pos + 1, memory_order_relaxed, memory_order_relaxed)) {
                *out_token = pos;
                *out_ptr = (void *)cell->payload;
                *out_len = atomic_load_explicit(&cell->length, memory_order_relaxed);
                return 1;
            }
        } else if (diff < 0) {
            return 0;
        } else {
            pos = atomic_load_explicit(&hdr->dequeue_pos, memory_order_relaxed);
        }
    }
}

int na_release(na_ring_t *ring, uint64_t token) {
    if (!ring || !ring->hdr) {
        return -1;
    }
    na_ring_header_t *hdr = ring->hdr;
    na_cell_t *cell = &hdr->cells[token & hdr->mask];
    atomic_store_explicit(&cell->sequence, token + hdr->capacity, memory_order_release);
    return 1;
}

int na_publish(na_ring_t *ring, const void *data, uint32_t length) {
    if (!ring || (!data && length > 0) || length > NA_SLOT_SIZE) {
        return -1;
    }
    uint64_t token = 0;
    void *ptr = NULL;
    int rc = na_reserve(ring, &token, &ptr);
    if (rc <= 0) {
        return rc;
    }
    if (length > 0) {
        memcpy(ptr, data, length);
    }
    return na_commit(ring, token, length);
}

uint32_t na_capacity(const na_ring_t *ring) {
    return (ring && ring->hdr) ? ring->hdr->capacity : 0U;
}

uint32_t na_slot_size(const na_ring_t *ring) {
    return (ring && ring->hdr) ? ring->hdr->slot_size : 0U;
}