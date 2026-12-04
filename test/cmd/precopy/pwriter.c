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
//   pwriter FILE MIB COMM
//
// FILE is MIB MiB, written once, then rewritten 64 KiB at a time at random
// offsets every 100 microseconds. pwriter appends "READY" to COMM/out once
// FILE is written.
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define CHUNK (64 << 10)

static void die(const char* what) {
  perror(what);
  exit(1);
}

int main(int argc, char** argv) {
  if (argc != 4) {
    fprintf(stderr, "usage: %s FILE MIB COMM\n", argv[0]);
    return 2;
  }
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

  char path[4096];
  snprintf(path, sizeof path, "%s/out", argv[3]);
  int out = open(path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0666);
  if (out < 0) die("open out");
  if (write(out, "READY\n", 6) != 6) die("write out");
  close(out);

  const struct timespec pause = {0, 100 * 1000};
  uint64_t x = 0x9e3779b97f4a7c15;
  for (;;) {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    uint64_t i = x % chunks;
    gen++;
    memset(buf, (int)(i + gen), sizeof buf);
    if (pwrite(fd, buf, CHUNK, i * CHUNK) != CHUNK) die("pwrite");
    nanosleep(&pause, NULL);
  }
}
