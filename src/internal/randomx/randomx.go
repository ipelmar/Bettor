package randomx

/*
#cgo linux LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdlib.h>

static void *library;
typedef struct { void *cache; void *vm; } rx_context;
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
static int seed_rx(rx_context *ctx, const void *key, size_t len) {
 // Use light mode and version 1 flags only.
 int flags = get_flags() & (2 | 8 | 16 | 32 | 64);
 if (ctx->vm) { destroy_vm(ctx->vm); ctx->vm = NULL; }
 if (!ctx->cache) ctx->cache = alloc_cache(flags);
 if (!ctx->cache) return 0;
 init_cache(ctx->cache,key,len);
 ctx->vm = create_vm(flags,ctx->cache,NULL);
 return ctx->vm != NULL;
}
static void hash_rx(rx_context *ctx, const void *input, size_t len, void *out) { calculate(ctx->vm,input,len,out); }
*/
import "C"

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
	"unsafe"
)

type HashFunction func(seed, input []byte) ([32]byte, error)

var libraryOnce sync.Once
var libraryError error

// Two light-mode workers default to roughly 512 MiB of native cache memory.
// Mining and verification can run concurrently without sharing mutable VMs.
func Open() (HashFunction, error) {
	libraryOnce.Do(func() {
		executablePath, err := os.Executable()
		if err != nil {
			libraryError = err
			return
		}
		path := C.CString(filepath.Join(filepath.Dir(executablePath), "..", "lib", "bettor", "librandomx.so"))
		defer C.free(unsafe.Pointer(path))
		if loadError := C.load_rx(path); loadError != nil {
			libraryError = errors.New(C.GoString(loadError))
		}
	})
	if libraryError != nil {
		return nil, libraryError
	}
	// Workers are allocated once per process, also across benchmark/Open calls.
	return openSharedWorkers()
}

type hashWorker struct {
	native C.rx_context
	seed   []byte
}

var workersOnce sync.Once
var workerPool *workerScheduler
var sharedMiningHash HashFunction
var sharedHash HashFunction
var sharedError error

func openSharedWorkers() (HashFunction, error) {
	workersOnce.Do(func() {
		count := 2
		if configured := os.Getenv("BETTOR_RANDOMX_WORKERS"); configured != "" {
			parsed, err := strconv.Atoi(configured)
			if err != nil || parsed < 1 || parsed > 4 {
				sharedError = errors.New("BETTOR_RANDOMX_WORKERS must be between 1 and 4")
				return
			}
			count = parsed
		}
		workerPool = newWorkerScheduler(count)
		calculate := func(mining bool, seed, input []byte) (out [32]byte, err error) {
			if len(seed) == 0 {
				return out, errors.New("RandomX seed is empty")
			}
			worker := workerPool.acquire(mining)
			defer workerPool.release(worker, mining)
			if !bytes.Equal(seed, worker.seed) {
				worker.seed = nil
				if C.seed_rx(&worker.native, unsafe.Pointer(unsafe.SliceData(seed)), C.size_t(len(seed))) == 0 {
					return out, errors.New("RandomX VM initialization failed")
				}
				worker.seed = bytes.Clone(seed)
			}
			C.hash_rx(&worker.native, unsafe.Pointer(unsafe.SliceData(input)), C.size_t(len(input)), unsafe.Pointer(&out[0]))
			return out, nil
		}
		hash := HashFunction(func(seed, input []byte) ([32]byte, error) { return calculate(false, seed, input) })
		sharedMiningHash = func(seed, input []byte) ([32]byte, error) { return calculate(true, seed, input) }
		knownAnswer, err := hash([]byte("test key 000"), []byte("This is a test"))
		if err != nil {
			sharedError = err
			return
		}
		if hex.EncodeToString(knownAnswer[:]) != "639183aae1bf4c9a35884cb46b09cad9175f04efd7684e7262a0ac1c2f0b4e3f" {
			sharedError = errors.New("RandomX v1 known-answer test failed")
			return
		}
		sharedHash = hash
	})
	return sharedHash, sharedError
}

func BenchmarkHashRate() (float64, error) {
	hash, err := Open()
	if err != nil {
		return 0, err
	}
	seed := []byte("bettor benchmark seed")
	input := make([]byte, 256)
	if _, err = hash(seed, input); err != nil {
		return 0, err
	}
	start := time.Now()
	var count uint64
	for time.Since(start) < 5*time.Second {
		binary.LittleEndian.PutUint64(input, count)
		if _, err = hash(seed, input); err != nil {
			return 0, err
		}
		count++
	}
	return float64(count) / time.Since(start).Seconds(), nil
}
