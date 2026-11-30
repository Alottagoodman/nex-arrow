#define _POSIX_C_SOURCE 200809L
#include "ring.h"
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#define NA_MAGIC UINT64_C(0x4e45584152524f57)
#define NA_VERSION 1u

typedef struct {
    _Alignas(64) _Atomic uint64_t value;
    unsigned char padding[56];
} na_counter;

typedef struct {
    uint64_t magic;
    uint32_t version;
    uint32_t capacity;
    uint32_t slot_size;
    uint32_t reserved;
    unsigned char padding[40];
} na_config;

typedef struct {
    _Alignas(64) _Atomic uint64_t sequence;
    uint32_t length;
    unsigned char padding[52];
} na_cell;

struct na_ring {
    na_counter enqueue;
    na_counter dequeue;
    na_config config;
};

_Static_assert(sizeof(na_counter) == 64, "counter must occupy one cache line");
_Static_assert(sizeof(na_config) == 64, "configuration line size mismatch");
_Static_assert(sizeof(na_cell) == 64, "cell metadata must occupy one cache line");
_Static_assert(sizeof(struct na_ring) == 192, "header layout mismatch");

static int valid_name(const char *name) {
    return name != NULL && name[0] == '/' && name[1] != '\0' && strchr(name + 1, '/') == NULL;
}

static int valid_capacity(uint32_t capacity) {
    return capacity >= 2u && (capacity & (capacity - 1u)) == 0u;
}

static size_t mapping_size(uint32_t capacity) {
    size_t cells = (size_t)capacity * sizeof(na_cell);
    size_t payload = (size_t)capacity * NA_SLOT_SIZE;
    return sizeof(struct na_ring) + cells + payload;
}

static char *fallback_path(const char *name) {
    static const char base_dir[] = "/tmp";
    static const char prefix[] = "nex_arrow_";
    size_t total = sizeof(base_dir) + sizeof(prefix) + strlen(name + 1) + 2;
    char *path = (char *)malloc(total);
    if (path == NULL) return NULL;
    snprintf(path, total, "%s/%s%s", base_dir, prefix, name + 1);
    return path;
}

static na_cell *cell_at(na_ring *ring, uint64_t position) {
    unsigned char *base = (unsigned char *)ring + sizeof(struct na_ring);
    return (na_cell *)(base + (size_t)(position & (ring->config.capacity - 1u)) * sizeof(na_cell));
}

static unsigned char *payload_at(na_ring *ring, uint64_t position) {
    size_t index = (size_t)(position & (ring->config.capacity - 1u));
    size_t offset = sizeof(struct na_ring) + (size_t)ring->config.capacity * sizeof(na_cell);
    return (unsigned char *)ring + offset + index * NA_SLOT_SIZE;
}

static int initialize_ring(void *address, size_t size, uint32_t capacity) {
    na_ring *ring = (na_ring *)address;
    memset(address, 0, size);
    atomic_init(&ring->enqueue.value, 0);
    atomic_init(&ring->dequeue.value, 0);
    ring->config.magic = NA_MAGIC;
    ring->config.version = NA_VERSION;
    ring->config.capacity = capacity;
    ring->config.slot_size = NA_SLOT_SIZE;
    for (uint32_t i = 0; i < capacity; ++i) {
        atomic_init(&cell_at(ring, i)->sequence, i);
    }
    return 1;
}

static na_ring *map_existing(int fd, size_t size) {
    void *address = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (address == MAP_FAILED) return NULL;
    na_ring *ring = (na_ring *)address;
    if (ring->config.magic != NA_MAGIC || ring->config.version != NA_VERSION ||
        ring->config.slot_size != NA_SLOT_SIZE || !valid_capacity(ring->config.capacity)) {
        munmap(address, size);
        return NULL;
    }
    size_t expected = mapping_size(ring->config.capacity);
    /* Accommodate Darwin Mach VM page-rounding: Apple Silicon uses 16KB pages where
     * st_size is rounded up to the nearest page boundary. Ensure size is at least
     * expected and within page padding margin (64KB). */
    if (size < expected || size > expected + 65536u) {
        munmap(address, size);
        return NULL;
    }
    return ring;
}

static na_ring *create_file_backed(const char *name, uint32_t capacity, size_t size) {
    char *path = fallback_path(name);
    if (path == NULL) return NULL;
    unlink(path); /* Clear stale files */
    int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) {
        free(path);
        return NULL;
    }
    if (ftruncate(fd, (off_t)size) != 0) {
        close(fd);
        unlink(path);
        free(path);
        return NULL;
    }
    void *address = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    free(path);
    if (address == MAP_FAILED) return NULL;
    initialize_ring(address, size, capacity);
    return (na_ring *)address;
}

na_ring *na_create(const char *name, uint32_t capacity) {
    if (!valid_name(name) || !valid_capacity(capacity)) return NULL;
    size_t size = mapping_size(capacity);
    if (size == 0) return NULL;

    /* Eradicate stale kernel or filesystem segment left from previous runs */
    shm_unlink(name);
    char *stale = fallback_path(name);
    if (stale) { unlink(stale); free(stale); }

    int fd = shm_open(name, O_RDWR | O_CREAT | O_EXCL, 0600);
    if (fd < 0) {
        return create_file_backed(name, capacity, size);
    }
    if (ftruncate(fd, (off_t)size) != 0) {
        close(fd);
        shm_unlink(name);
        return create_file_backed(name, capacity, size);
    }
    void *address = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (address == MAP_FAILED) {
        shm_unlink(name);
        return create_file_backed(name, capacity, size);
    }
    initialize_ring(address, size, capacity);
    return (na_ring *)address;
}

na_ring *na_open(const char *name) {
    if (!valid_name(name)) return NULL;
    struct stat st;

    int fd = shm_open(name, O_RDWR, 0600);
    if (fd >= 0) {
        if (fstat(fd, &st) == 0 && st.st_size >= (off_t)sizeof(struct na_ring)) {
            na_ring *ring = map_existing(fd, (size_t)st.st_size);
            if (ring) return ring;
        } else {
            close(fd);
        }
    }

    char *path = fallback_path(name);
    if (!path) return NULL;
    fd = open(path, O_RDWR);
    free(path);
    if (fd < 0) return NULL;
    if (fstat(fd, &st) != 0 || st.st_size < (off_t)sizeof(struct na_ring)) {
        close(fd);
        return NULL;
    }
    return map_existing(fd, (size_t)st.st_size);
}

void na_close(na_ring *ring) {
    if (!ring) return;
    size_t size = mapping_size(ring->config.capacity);
    if (size) munmap(ring, size);
}

int na_unlink(const char *name) {
    if (!valid_name(name)) return -1;
    shm_unlink(name);
    char *path = fallback_path(name);
    if (path) {
        unlink(path);
        free(path);
    }
    return 0;
}

int na_reserve(na_ring *ring, uint64_t *token, void **payload) {
    if (!ring || !token || !payload) return -1;
    uint64_t position = atomic_load_explicit(&ring->enqueue.value, memory_order_relaxed);
    for (;;) {
        na_cell *cell = cell_at(ring, position);
        uint64_t sequence = atomic_load_explicit(&cell->sequence, memory_order_acquire);
        int64_t difference = (int64_t)(sequence - position);
        if (difference == 0) {
            if (atomic_compare_exchange_weak_explicit(&ring->enqueue.value, &position, position + 1,
                    memory_order_relaxed, memory_order_relaxed)) {
                *token = position;
                *payload = payload_at(ring, position);
                return 1;
            }
        } else if (difference < 0) {
            return 0;
        } else {
            position = atomic_load_explicit(&ring->enqueue.value, memory_order_relaxed);
        }
    }
}

int na_commit(na_ring *ring, uint64_t token, uint32_t length) {
    if (!ring) return -1;
    na_cell *cell = cell_at(ring, token);
    if (length > NA_SLOT_SIZE) {
        cell->length = 0;
        atomic_store_explicit(&cell->sequence, token + 1, memory_order_release);
        return -1;
    }
    cell->length = length;
    atomic_store_explicit(&cell->sequence, token + 1, memory_order_release);
    return 1;
}

int na_acquire(na_ring *ring, uint64_t *token, const void **payload, uint32_t *length) {
    if (!ring || !token || !payload || !length) return -1;
    uint64_t position = atomic_load_explicit(&ring->dequeue.value, memory_order_relaxed);
    for (;;) {
        na_cell *cell = cell_at(ring, position);
        uint64_t sequence = atomic_load_explicit(&cell->sequence, memory_order_acquire);
        int64_t difference = (int64_t)(sequence - (position + 1));
        if (difference == 0) {
            if (atomic_compare_exchange_weak_explicit(&ring->dequeue.value, &position, position + 1,
                    memory_order_relaxed, memory_order_relaxed)) {
                *token = position;
                *payload = payload_at(ring, position);
                *length = cell->length;
                return 1;
            }
        } else if (difference < 0) {
            return 0;
        } else {
            position = atomic_load_explicit(&ring->dequeue.value, memory_order_relaxed);
        }
    }
}

int na_release(na_ring *ring, uint64_t token) {
    if (!ring) return -1;
    na_cell *cell = cell_at(ring, token);
    if (atomic_load_explicit(&cell->sequence, memory_order_acquire) != token + 1) return -1;
    atomic_store_explicit(&cell->sequence, token + ring->config.capacity, memory_order_release);
    return 1;
}

int na_publish(na_ring *ring, const void *payload, uint32_t length) {
    uint64_t token;
    void *destination;
    if (!payload || length > NA_SLOT_SIZE) return -1;
    int status = na_reserve(ring, &token, &destination);
    if (status != 1) return status;
    memcpy(destination, payload, length);
    return na_commit(ring, token, length);
}

uint32_t na_capacity(const na_ring *ring) {
    return ring ? ring->config.capacity : 0;
}

uint32_t na_slot_size(const na_ring *ring) {
    return ring ? ring->config.slot_size : 0;
}
