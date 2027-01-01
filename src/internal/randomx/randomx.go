package randomx

/*
#cgo linux LDFLAGS: -ldl
#include <dlfcn.h>
#include <stdlib.h>

static void *library;
typedef struct { void *cache; void *vm; } rx_context;
static void *(*alloc_cache)(int);
static void (*release_cache)(void*);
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
 LOAD(release_cache,"randomx_release_cache");
 LOAD(create_vm,"randomx_create_vm");
 LOAD(destroy_vm,"randomx_destroy_vm");
 LOAD(calculate,"randomx_calculate_hash");
 LOAD(get_flags,"randomx_get_flags");
 return NULL;
}
static void *new_cache(const void *key, size_t len) {
 int flags = get_flags() & (2 | 8 | 16 | 32 | 64);
 void *cache = alloc_cache(flags);
 if (cache) init_cache(cache,key,len);
 return cache;
}
static void clear_vm(rx_context *ctx) {
 if (ctx->vm) destroy_vm(ctx->vm);
 ctx->vm = NULL;
 ctx->cache = NULL;
}
static int attach_cache(rx_context *ctx, void *cache) {
 int flags = get_flags() & (2 | 8 | 16 | 32 | 64);
 ctx->cache = cache;
 ctx->vm = create_vm(flags,cache,NULL);
 return ctx->vm != NULL;
}
static void free_cache(void *cache) { release_cache(cache); }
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

// Workers share immutable seed caches while retaining independent mutable VMs.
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
	cache  *seedCache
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
				if err := worker.prepareSeed(seed); err != nil {
					return out, err
				}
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

// Cache memory is immutable after initialization. References belong to VMs,
// including idle ones; the last detached VM releases the native allocation.
type seedCache struct {
	memory     unsafe.Pointer
	references int
}

var seedCaches = struct {
	sync.Mutex
	entries map[string]*seedCache
}{entries: make(map[string]*seedCache)}

func (worker *hashWorker) prepareSeed(seed []byte) error {
	seedCaches.Lock()
	defer seedCaches.Unlock()
	if bytes.Equal(worker.seed, seed) && worker.cache != nil {
		return nil
	}
	C.clear_vm(&worker.native)
	if previous := worker.cache; previous != nil {
		previous.references--
		if previous.references == 0 {
			delete(seedCaches.entries, string(worker.seed))
			C.free_cache(previous.memory)
		}
	}
	worker.cache = nil
	worker.seed = nil
	key := string(seed)
	cache := seedCaches.entries[key]
	if cache == nil {
		memory := C.new_cache(unsafe.Pointer(unsafe.SliceData(seed)), C.size_t(len(seed)))
		if memory == nil {
			return errors.New("RandomX cache allocation failed")
		}
		cache = &seedCache{memory: memory}
		seedCaches.entries[key] = cache
	}
	if C.attach_cache(&worker.native, cache.memory) == 0 {
		C.clear_vm(&worker.native)
		if cache.references == 0 {
			delete(seedCaches.entries, key)
			C.free_cache(cache.memory)
		}
		return errors.New("RandomX VM initialization failed")
	}
	cache.references++
	worker.cache = cache
	worker.seed = bytes.Clone(seed)
	return nil
}
