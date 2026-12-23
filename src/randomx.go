package main

/*
#cgo linux LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdlib.h>

static void *library, *cache, *vm;
static void *(*alloc_cache)(int);
static void (*init_cache)(void*, const void*, size_t);
static void *(*create_vm)(int, void*, void*);
static void (*destroy_vm)(void*);
static void (*calculate)(void*, const void*, size_t, void*);
static int (*get_flags)(void);
static const char *load_rx(const char *bundled) {
 library = dlopen(bundled, RTLD_NOW | RTLD_LOCAL);
 if (!library) library = dlopen("librandomx.so.0", RTLD_NOW | RTLD_LOCAL);
 if (!library) library = dlopen("librandomx.so", RTLD_NOW | RTLD_LOCAL);
 if (!library) return dlerror();
 #define LOAD(f,name) if (!(f = dlsym(library, name))) return dlerror()
 LOAD(alloc_cache,"randomx_alloc_cache");
 LOAD(init_cache,"randomx_init_cache");
 LOAD(create_vm,"randomx_create_vm");
 LOAD(destroy_vm,"randomx_destroy_vm");
 LOAD(calculate,"randomx_calculate_hash");
 LOAD(get_flags,"randomx_get_flags");
 return NULL;
}
static int seed_rx(const void *key, size_t len) {
 // Use light mode and version 1 flags only.
 int flags = get_flags() & (2 | 8 | 16 | 32 | 64);
 if (vm) { destroy_vm(vm); vm = NULL; }
 if (!cache) cache = alloc_cache(flags);
 if (!cache) return 0;
 init_cache(cache,key,len);
 vm = create_vm(flags,cache,NULL);
 return vm != NULL;
}
static void hash_rx(const void *input, size_t len, void *out) { calculate(vm,input,len,out); }
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
	"unsafe"
)

type workHashFunction func(seed, input []byte) ([32]byte, error)

func openRandomX() (workHashFunction, error) {
	executablePath, err := os.Executable()
	if err != nil {
		return nil, err
	}
	path := C.CString(filepath.Join(filepath.Dir(executablePath), "..", "lib", "bettor", "librandomx.so"))
	defer C.free(unsafe.Pointer(path))
	if loadError := C.load_rx(path); loadError != nil {
		return nil, errors.New(C.GoString(loadError))
	}
	var hashMutex sync.Mutex
	var activeSeed []byte
	hash := func(seed, input []byte) (out [32]byte, err error) {
		hashMutex.Lock()
		defer hashMutex.Unlock()
		if !bytes.Equal(seed, activeSeed) {
			activeSeed = nil
			if C.seed_rx(unsafe.Pointer(&seed[0]), C.size_t(len(seed))) == 0 {
				return out, errors.New("RandomX VM initialization failed")
			}
			activeSeed = bytes.Clone(seed)
		}
		C.hash_rx(unsafe.Pointer(&input[0]), C.size_t(len(input)), unsafe.Pointer(&out[0]))
		return out, nil
	}
	knownAnswer, err := hash([]byte("test key 000"), []byte("This is a test"))
	if err != nil {
		return nil, err
	}
	if hex.EncodeToString(knownAnswer[:]) != "639183aae1bf4c9a35884cb46b09cad9175f04efd7684e7262a0ac1c2f0b4e3f" {
		return nil, errors.New("RandomX v1 known-answer test failed")
	}
	return hash, nil
}

func benchmarkMining() error {
	hash, err := openRandomX()
	if err != nil {
		return err
	}
	seed := []byte("bettor benchmark seed")
	input := make([]byte, 256)
	if _, err = hash(seed, input); err != nil {
		return err
	}
	start := time.Now()
	var count uint64
	for time.Since(start) < 5*time.Second {
		binary.LittleEndian.PutUint64(input, count)
		if _, err = hash(seed, input); err != nil {
			return err
		}
		count++
	}
	rate := float64(count) / time.Since(start).Seconds()
	fmt.Printf("%.1f H/s; expected time per ticket %.1f minutes (difficulty %d)\n", rate, float64(ticketDifficulty)/rate/60, ticketDifficulty)
	return nil
}
