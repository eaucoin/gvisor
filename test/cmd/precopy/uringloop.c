// Copyright 2026 The gVisor Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// uringloop submits io_uring no-ops one at a time, without end, so that the
// Sentry writes completions into its completion ring while checkpoints copy
// the sandbox's memory: the Sentry writes the ring through a mapping that it
// keeps, without the marks that copy-on-write checkpoints copy memory before,
// so that only the copy of the ring at the save point keeps the image exact.
// The completion ring spans 1 MiB, and uringloop completes 8192 no-ops before
// it is ready, so that the completions that follow land in pages, and in
// dirty tracking units of up to 64 KiB, that uringloop never writes itself.
//
//   uringloop COMM
//
// uringloop appends "READY" to COMM/out once it has completed its first
// no-ops, and, on SIGUSR1, "COMPLETED <n>": the no-ops completed since. On an
// error, it appends "FAIL <what>: <errno>" and exits.
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#define NR_IO_URING_SETUP 425
#define NR_IO_URING_ENTER 426
#define IORING_ENTER_GETEVENTS (1U << 0)
#define IORING_OFF_SQ_RING 0ULL
#define IORING_OFF_SQES 0x10000000ULL
#define IORING_OP_NOP 0

// Submission entries; the completion ring has twice as many, of 16 bytes.
#define ENTRIES 32768

// The no-ops completed before uringloop is ready: 128 KiB of completions.
#define PREFILL 8192

struct sqring_offsets {
  uint32_t head, tail, ring_mask, ring_entries, flags, dropped, array, resv1;
  uint64_t resv2;
};

struct cqring_offsets {
  uint32_t head, tail, ring_mask, ring_entries, overflow, cqes, flags, resv1;
  uint64_t resv2;
};

struct uring_params {
  uint32_t sq_entries, cq_entries, flags, sq_thread_cpu, sq_thread_idle;
  uint32_t features, wq_fd, resv[3];
  struct sqring_offsets sq_off;
  struct cqring_offsets cq_off;
};

struct uring_sqe {
  uint8_t opcode;
  uint8_t flags;
  uint16_t ioprio;
  int32_t fd;
  uint64_t off;
  uint64_t addr;
  uint32_t len;
  uint32_t op_flags;
  uint64_t user_data;
  uint64_t pad[3];
};

struct uring_cqe {
  uint64_t user_data;
  int32_t res;
  uint32_t flags;
};

static const char* comm;

// report appends a line to COMM/out.
static void report(const char* format, ...) {
  char path[4096];
  snprintf(path, sizeof path, "%s/out", comm);
  int out = open(path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0666);
  if (out < 0) {
    perror("open out");
    exit(1);
  }
  char line[256];
  va_list ap;
  va_start(ap, format);
  int n = vsnprintf(line, sizeof line, format, ap);
  va_end(ap);
  if (write(out, line, n) != n) {
    perror("write out");
    exit(1);
  }
  close(out);
}

static void die(const char* what) {
  int e = errno;
  report("FAIL %s: %d\n", what, e);
  exit(1);
}

int main(int argc, char** argv) {
  if (argc != 2) {
    fprintf(stderr, "usage: %s COMM\n", argv[0]);
    return 2;
  }
  comm = argv[1];
  struct uring_params p;
  memset(&p, 0, sizeof p);
  int ring = syscall(NR_IO_URING_SETUP, ENTRIES, &p);
  if (ring < 0) die("io_uring_setup");
  // The submission and completion rings share one mapping
  // (IORING_FEAT_SINGLE_MMAP).
  size_t sq_size = p.sq_off.array + p.sq_entries * sizeof(uint32_t);
  size_t cq_size = p.cq_off.cqes + p.cq_entries * sizeof(struct uring_cqe);
  size_t rings_size = sq_size > cq_size ? sq_size : cq_size;
  char* rings = mmap(NULL, rings_size, PROT_READ | PROT_WRITE,
                     MAP_SHARED | MAP_POPULATE, ring, IORING_OFF_SQ_RING);
  if (rings == MAP_FAILED) die("mmap rings");
  struct uring_sqe* sqes = mmap(
      NULL, p.sq_entries * sizeof(struct uring_sqe), PROT_READ | PROT_WRITE,
      MAP_SHARED | MAP_POPULATE, ring, IORING_OFF_SQES);
  if (sqes == MAP_FAILED) die("mmap sqes");
  uint32_t* sq_head = (uint32_t*)(rings + p.sq_off.head);
  uint32_t* sq_tail = (uint32_t*)(rings + p.sq_off.tail);
  uint32_t sq_mask = *(uint32_t*)(rings + p.sq_off.ring_mask);
  uint32_t* sq_array = (uint32_t*)(rings + p.sq_off.array);
  uint32_t* cq_head = (uint32_t*)(rings + p.cq_off.head);
  uint32_t* cq_tail = (uint32_t*)(rings + p.cq_off.tail);

  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGUSR1);
  if (sigprocmask(SIG_BLOCK, &set, NULL)) die("sigprocmask");

  const struct timespec pause = {0, 100 * 1000};
  const struct timespec no_wait = {0};
  uint64_t completed = 0;
  for (uint64_t n = 0;; n++) {
    if (n == PREFILL) {
      report("READY\n");
    }
    if (n >= PREFILL && sigtimedwait(&set, NULL, &no_wait) == SIGUSR1) {
      report("COMPLETED %llu\n", (unsigned long long)(completed - PREFILL));
    }
    uint32_t tail = __atomic_load_n(sq_tail, __ATOMIC_ACQUIRE);
    uint32_t index = tail & sq_mask;
    memset(&sqes[index], 0, sizeof sqes[index]);
    sqes[index].opcode = IORING_OP_NOP;
    sqes[index].user_data = n;
    sq_array[index] = index;
    __atomic_store_n(sq_tail, tail + 1, __ATOMIC_RELEASE);
    // A checkpoint's pause may interrupt the call, before or after it
    // submitted the no-op: submit what is left, and wait again.
    while (syscall(NR_IO_URING_ENTER, ring,
                   tail + 1 - __atomic_load_n(sq_head, __ATOMIC_ACQUIRE), 1,
                   IORING_ENTER_GETEVENTS, NULL, 0) < 0) {
      if (errno != EINTR) die("io_uring_enter");
    }
    // Consume the completion: only the head moves; the entries are read.
    uint32_t head = __atomic_load_n(cq_head, __ATOMIC_ACQUIRE);
    if (head == __atomic_load_n(cq_tail, __ATOMIC_ACQUIRE)) {
      errno = 0;
      die("no completion");
    }
    __atomic_store_n(cq_head, head + 1, __ATOMIC_RELEASE);
    completed++;
    if (n >= PREFILL) {
      nanosleep(&pause, NULL);
    }
  }
}
