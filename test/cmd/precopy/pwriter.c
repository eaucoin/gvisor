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

// pwriter rewrites a file with write system calls, without end, so that a
// file system that keeps the file in a memory file writes its pages while
// checkpoints copy them: a tmpfs whose memory file is backed by a file on
// disk, such as the root file system's overlay in a file store, writes 64 KiB
// or more at once with a host write to that file, which copy-on-write
// checkpoints copy the pages before (its tmpfs mark).
//
//   pwriter [-r] FILE MIB COMM
//
// FILE is MIB MiB, written once, then rewritten 64 KiB at a time at random
// offsets every 100 microseconds. With -r, pwriter instead reads FILE into
// a buffer of MIB MiB of anonymous memory once, then 64 KiB of it at a time,
// from random offsets to random offsets of the buffer, every 100
// microseconds: the Sentry writes the buffer, which pwriter never writes
// itself, through its internal mappings (the mapinternal mark).
//
// pwriter appends "READY" to COMM/out once FILE is written (and read), and, on
// SIGUSR1, "WRITTEN <n>": the 64 KiB chunks written (or read) since.
#define _GNU_SOURCE
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

#define CHUNK (64 << 10)

static const char* comm;

static void die(const char* what) {
  perror(what);
  exit(1);
}

// report appends line to COMM/out.
static void report(const char* line) {
  char path[4096];
  snprintf(path, sizeof path, "%s/out", comm);
  int out = open(path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0666);
  if (out < 0) die("open out");
  size_t n = strlen(line);
  if (write(out, line, n) != (ssize_t)n) die("write out");
  close(out);
}

int main(int argc, char** argv) {
  int reads = argc == 5 && strcmp(argv[1], "-r") == 0;
  if (argc != 4 && !reads) {
    fprintf(stderr, "usage: %s [-r] FILE MIB COMM\n", argv[0]);
    return 2;
  }
  argv += reads;
  comm = argv[3];
  uint64_t chunks = strtoull(argv[2], NULL, 10) * (1 << 20) / CHUNK;
  if (chunks == 0) {
    fprintf(stderr, "MIB must be at least 1\n");
    return 2;
  }
  int fd = open(argv[1], O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) die("open file");
  static char buf[CHUNK];
  uint64_t gen = 1;
  for (uint64_t i = 0; i < chunks; i++) {
    memset(buf, (int)(i + gen), sizeof buf);
    if (pwrite(fd, buf, CHUNK, i * CHUNK) != CHUNK) die("pwrite");
  }
  char* dst = NULL;
  if (reads) {
    dst = mmap(NULL, chunks * CHUNK, PROT_READ | PROT_WRITE,
               MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (dst == MAP_FAILED) die("mmap");
    for (uint64_t i = 0; i < chunks; i++) {
      if (pread(fd, dst + i * CHUNK, CHUNK, i * CHUNK) != CHUNK) die("pread");
    }
  }

  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGUSR1);
  if (sigprocmask(SIG_BLOCK, &set, NULL)) die("sigprocmask");
  report("READY\n");

  const struct timespec pause = {0, 100 * 1000};
  const struct timespec no_wait = {0};
  uint64_t x = 0x9e3779b97f4a7c15;
  uint64_t written = 0;
  for (;;) {
    if (sigtimedwait(&set, NULL, &no_wait) == SIGUSR1) {
      char line[64];
      snprintf(line, sizeof line, "WRITTEN %llu\n",
               (unsigned long long)written);
      report(line);
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    uint64_t i = x % chunks;
    if (reads) {
      // To another chunk than the one read, so that its contents change.
      uint64_t j = (i + 1 + (x >> 32) % (chunks > 1 ? chunks - 1 : 1)) % chunks;
      if (pread(fd, dst + j * CHUNK, CHUNK, i * CHUNK) != CHUNK) die("pread");
    } else {
      gen++;
      memset(buf, (int)(i + gen), sizeof buf);
      if (pwrite(fd, buf, CHUNK, i * CHUNK) != CHUNK) die("pwrite");
    }
    written++;
    nanosleep(&pause, NULL);
  }
}
