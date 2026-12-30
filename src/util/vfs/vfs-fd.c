/* Copyright (c) 2013-2020 Jeffrey Pfau
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/. */
#include <mgba-util/vfs.h>

#include <fcntl.h>
#include <sys/stat.h>
#ifdef _WIN32
#include <windows.h>
#elif defined(_POSIX_MAPPED_FILES)
#include <sys/mman.h>
#include <sys/time.h>
#else
#include <mgba-util/memory.h>
#endif

#include <mgba-util/vector.h>

#if defined(__3DS__) && !defined(__LIBRETRO__)
#include <3ds.h>
#include <stdlib.h>
#include <string.h>

#define CTR_ASYNC_SYNC_MAX 0x40000

static LightLock _ctrSyncLock;
static CondVar _ctrSyncWorkCond;
static CondVar _ctrSyncDoneCond;
static Thread _ctrSyncThread = NULL;
static bool _ctrSyncReady = false;
static bool _ctrSyncFailed = false;
static bool _ctrSyncShutdownFlag = false;

static uint8_t* _ctrSyncPendingBuf = NULL;
static size_t _ctrSyncPendingCap = 0;
static uint8_t* _ctrSyncActiveBuf = NULL;
static size_t _ctrSyncActiveCap = 0;

static bool _ctrSyncHasPending = false;
static int _ctrSyncPendingFd = -1;
static size_t _ctrSyncPendingSize = 0;
static off_t _ctrSyncPendingTrailOff = 0;
static size_t _ctrSyncPendingTrailSize = 0;
static uint8_t _ctrSyncPendingTrailBuf[64];

static int _ctrSyncInFlightFd = -1;
static size_t _ctrSyncActiveSize = 0;
static size_t _ctrSyncActiveTrailSize = 0;
static int _ctrSyncErrorFd = -1;

static bool _ctrWriteAll(int fd, const uint8_t* data, size_t size) {
	size_t done = 0;
	while (done < size) {
		ssize_t w = write(fd, data + done, size - done);
		if (w <= 0) {
			return false;
		}
		done += (size_t) w;
	}
	return true;
}

static bool _ctrReadAll(int fd, uint8_t* data, size_t size) {
	size_t done = 0;
	while (done < size) {
		ssize_t r = read(fd, data + done, size - done);
		if (r <= 0) {
			return false;
		}
		done += (size_t) r;
	}
	return true;
}

static void _ctrSyncWorker(void* arg) {
	UNUSED(arg);
	LightLock_Lock(&_ctrSyncLock);
	while (true) {
		while (!_ctrSyncHasPending && !_ctrSyncShutdownFlag) {
			CondVar_Wait(&_ctrSyncWorkCond, &_ctrSyncLock);
		}
		if (!_ctrSyncHasPending && _ctrSyncShutdownFlag) {
			break;
		}
		uint8_t* tmpBuf = _ctrSyncActiveBuf;
		size_t tmpCap = _ctrSyncActiveCap;
		_ctrSyncActiveBuf = _ctrSyncPendingBuf;
		_ctrSyncActiveCap = _ctrSyncPendingCap;
		_ctrSyncPendingBuf = tmpBuf;
		_ctrSyncPendingCap = tmpCap;

		int fd = _ctrSyncPendingFd;
		size_t size = _ctrSyncPendingSize;
		off_t trailOff = _ctrSyncPendingTrailOff;
		size_t trailSize = _ctrSyncPendingTrailSize;
		uint8_t trailBuf[64];
		if (trailSize) {
			memcpy(trailBuf, _ctrSyncPendingTrailBuf, trailSize);
		}
		_ctrSyncHasPending = false;
		_ctrSyncPendingFd = -1;
		_ctrSyncPendingSize = 0;
		_ctrSyncPendingTrailSize = 0;
		_ctrSyncInFlightFd = fd;
		_ctrSyncActiveSize = size;
		_ctrSyncActiveTrailSize = trailSize;
		LightLock_Unlock(&_ctrSyncLock);

		bool ok = true;
		off_t savedPos = lseek(fd, 0, SEEK_CUR);
		if (savedPos < 0) {
			ok = false;
		}
		if (ok && (lseek(fd, 0, SEEK_SET) < 0 || !_ctrWriteAll(fd, _ctrSyncActiveBuf, size))) {
			ok = false;
		}
		if (ok && trailSize) {
			if (lseek(fd, trailOff, SEEK_SET) < 0 || !_ctrWriteAll(fd, trailBuf, trailSize)) {
				ok = false;
			}
		}
		if (savedPos >= 0 && lseek(fd, savedPos, SEEK_SET) < 0) {
			ok = false;
		}
		if (fsync(fd) < 0) {
			ok = false;
		}

		LightLock_Lock(&_ctrSyncLock);
		if (!ok) {
			_ctrSyncErrorFd = fd;
		}
		_ctrSyncInFlightFd = -1;
		_ctrSyncActiveSize = 0;
		_ctrSyncActiveTrailSize = 0;
		CondVar_Broadcast(&_ctrSyncDoneCond);
	}
	LightLock_Unlock(&_ctrSyncLock);
}

static void _ctrSyncShutdown(void) {
	if (!_ctrSyncReady || !_ctrSyncThread) {
		return;
	}
	LightLock_Lock(&_ctrSyncLock);
	_ctrSyncShutdownFlag = true;
	CondVar_Signal(&_ctrSyncWorkCond);
	LightLock_Unlock(&_ctrSyncLock);
	threadJoin(_ctrSyncThread, U64_MAX);
	threadFree(_ctrSyncThread);
	_ctrSyncThread = NULL;
	free(_ctrSyncPendingBuf);
	free(_ctrSyncActiveBuf);
	_ctrSyncPendingBuf = NULL;
	_ctrSyncActiveBuf = NULL;
	_ctrSyncPendingCap = 0;
	_ctrSyncActiveCap = 0;
}

static bool _ctrSyncEnsure(void) {
	if (_ctrSyncReady) {
		return _ctrSyncThread != NULL;
	}
	if (_ctrSyncFailed) {
		return false;
	}
	LightLock_Init(&_ctrSyncLock);
	CondVar_Init(&_ctrSyncWorkCond);
	CondVar_Init(&_ctrSyncDoneCond);
	APT_SetAppCpuTimeLimit(20);
	_ctrSyncThread = threadCreate(_ctrSyncWorker, NULL, 0x4000, 0x1F, 1, false);
	if (!_ctrSyncThread) {
		_ctrSyncThread = threadCreate(_ctrSyncWorker, NULL, 0x4000, 0x1F, -2, false);
	}
	if (!_ctrSyncThread) {
		_ctrSyncFailed = true;
		return false;
	}
	_ctrSyncReady = true;
	atexit(_ctrSyncShutdown);
	return true;
}

static void _ctrSyncDrainFdLocked(int fd) {
	while ((_ctrSyncHasPending && (fd < 0 || _ctrSyncPendingFd == fd)) ||
	       (_ctrSyncInFlightFd >= 0 && (fd < 0 || _ctrSyncInFlightFd == fd))) {
		CondVar_Wait(&_ctrSyncDoneCond, &_ctrSyncLock);
	}
}
#endif


#ifdef _WIN32
struct HandleMappingTuple {
	HANDLE handle;
	void* mapping;
};

DECLARE_VECTOR(HandleMappingList, struct HandleMappingTuple);
DEFINE_VECTOR(HandleMappingList, struct HandleMappingTuple);
#endif

struct VFileFD {
	struct VFile d;
	int fd;
#ifdef _WIN32
	struct HandleMappingList handles;
#elif !defined(_POSIX_MAPPED_FILES)
	bool writable;
#endif
#if defined(__3DS__) && !defined(__LIBRETRO__)
	off_t logicalPos;
	ssize_t logicalSize;
	bool hasLogicalPos;
	bool syncError;
#endif
};

#if defined(__3DS__) && !defined(__LIBRETRO__)
static void _ctrSyncDrainVfdLocked(struct VFileFD* vfd) {
	_ctrSyncDrainFdLocked(vfd->fd);
	if (_ctrSyncErrorFd >= 0 && _ctrSyncErrorFd == vfd->fd) {
		vfd->syncError = true;
		_ctrSyncErrorFd = -1;
	}
}

static bool _ctrSyncDrainVfd(struct VFileFD* vfd) {
	if (_ctrSyncReady && _ctrSyncThread) {
		LightLock_Lock(&_ctrSyncLock);
		_ctrSyncDrainVfdLocked(vfd);
		LightLock_Unlock(&_ctrSyncLock);
	}
	return !vfd->syncError;
}
#endif

static bool _vfdClose(struct VFile* vf);
static off_t _vfdSeek(struct VFile* vf, off_t offset, int whence);
static ssize_t _vfdRead(struct VFile* vf, void* buffer, size_t size);
static ssize_t _vfdWrite(struct VFile* vf, const void* buffer, size_t size);
static void* _vfdMap(struct VFile* vf, size_t size, int flags);
static void _vfdUnmap(struct VFile* vf, void* memory, size_t size);
static void _vfdTruncate(struct VFile* vf, size_t size);
static ssize_t _vfdSize(struct VFile* vf);
static bool _vfdSync(struct VFile* vf, void* buffer, size_t size);

struct VFile* VFileOpenFD(const char* path, int flags) {
	if (!path) {
		return 0;
	}
#ifdef _WIN32
	flags |= O_BINARY;
	wchar_t wpath[PATH_MAX];
	MultiByteToWideChar(CP_UTF8, 0, path, -1, wpath, sizeof(wpath) / sizeof(*wpath));
	int fd = _wopen(wpath, flags, _S_IREAD | _S_IWRITE);
#else
	int fd = open(path, flags, 0666);
#endif
	return VFileFromFD(fd);
}

struct VFile* VFileFromFD(int fd) {
	if (fd < 0) {
		return 0;
	}

	struct stat stat;
	if (fstat(fd, &stat) < 0 || (stat.st_mode & S_IFDIR)) {
		close(fd);
		return 0;
	}

	struct VFileFD* vfd = malloc(sizeof(struct VFileFD));
	if (!vfd) {
		return 0;
	}

	vfd->fd = fd;
	vfd->d.close = _vfdClose;
	vfd->d.seek = _vfdSeek;
	vfd->d.read = _vfdRead;
	vfd->d.readline = VFileReadline;
	vfd->d.write = _vfdWrite;
	vfd->d.map = _vfdMap;
	vfd->d.unmap = _vfdUnmap;
	vfd->d.truncate = _vfdTruncate;
	vfd->d.size = _vfdSize;
	vfd->d.sync = _vfdSync;
#ifdef _WIN32
	HandleMappingListInit(&vfd->handles, 4);
#elif !defined(_POSIX_MAPPED_FILES)
	vfd->writable = false;
#endif
#if defined(__3DS__) && !defined(__LIBRETRO__)
	vfd->logicalPos = 0;
	vfd->logicalSize = stat.st_size;
	vfd->hasLogicalPos = false;
	vfd->syncError = false;
#endif

	return &vfd->d;
}

bool _vfdClose(struct VFile* vf) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	bool syncOk = _ctrSyncDrainVfd(vfd);
#else
	bool syncOk = true;
#endif
#ifdef _WIN32
	size_t i;
	for (i = 0; i < HandleMappingListSize(&vfd->handles); ++i) {
		UnmapViewOfFile(HandleMappingListGetPointer(&vfd->handles, i)->mapping);
		CloseHandle(HandleMappingListGetPointer(&vfd->handles, i)->handle);
	}
	HandleMappingListDeinit(&vfd->handles);
#endif
	if (close(vfd->fd) < 0) {
		return false;
	}
	free(vfd);
	return syncOk;
}

off_t _vfdSeek(struct VFile* vf, off_t offset, int whence) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (_ctrSyncReady && _ctrSyncThread) {
		LightLock_Lock(&_ctrSyncLock);
		bool active = (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd) || (_ctrSyncInFlightFd == vfd->fd);
		if (active && whence == SEEK_SET) {
			vfd->logicalPos = offset;
			vfd->hasLogicalPos = true;
			LightLock_Unlock(&_ctrSyncLock);
			return offset;
		}
		_ctrSyncDrainVfdLocked(vfd);
		LightLock_Unlock(&_ctrSyncLock);
		vfd->hasLogicalPos = false;
	}
#endif
	return lseek(vfd->fd, offset, whence);
}

ssize_t _vfdRead(struct VFile* vf, void* buffer, size_t size) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	_ctrSyncDrainVfd(vfd);
	if (vfd->hasLogicalPos) {
		if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
			return -1;
		}
		vfd->hasLogicalPos = false;
	}
#endif
	return read(vfd->fd, buffer, size);
}

ssize_t _vfdWrite(struct VFile* vf, const void* buffer, size_t size) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (_ctrSyncReady && _ctrSyncThread) {
		LightLock_Lock(&_ctrSyncLock);
		/* Only attach one trailing small write (e.g. 16B RTC footer) when no trail is already pending */
		if (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd && _ctrSyncPendingTrailSize == 0 &&
		    vfd->hasLogicalPos && size > 0 && size <= sizeof(_ctrSyncPendingTrailBuf) &&
		    vfd->logicalPos >= (off_t) (_ctrSyncPendingSize & ~0xFFu)) {
			memcpy(_ctrSyncPendingTrailBuf, buffer, size);
			_ctrSyncPendingTrailOff = vfd->logicalPos;
			_ctrSyncPendingTrailSize = size;
			vfd->logicalPos += (off_t) size;
			if (vfd->logicalPos > vfd->logicalSize) {
				vfd->logicalSize = (ssize_t) vfd->logicalPos;
			}
			LightLock_Unlock(&_ctrSyncLock);
			return (ssize_t) size;
		}
		_ctrSyncDrainVfdLocked(vfd);
		LightLock_Unlock(&_ctrSyncLock);
		if (vfd->hasLogicalPos) {
			if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
				return -1;
			}
			vfd->hasLogicalPos = false;
		}
	}
	ssize_t written = write(vfd->fd, buffer, size);
	if (written > 0) {
		off_t end = lseek(vfd->fd, 0, SEEK_CUR);
		if (end < 0) {
			vfd->syncError = true;
		} else if (end > vfd->logicalSize) {
			vfd->logicalSize = (ssize_t) end;
		}
	}
	return written;
#else
	return write(vfd->fd, buffer, size);
#endif
}

#ifdef _POSIX_MAPPED_FILES
static void* _vfdMap(struct VFile* vf, size_t size, int flags) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
	if (!size) {
		return NULL;
	}
	int mmapFlags = MAP_PRIVATE;
	if (flags & MAP_WRITE) {
		mmapFlags = MAP_SHARED;
	}
	void* mapped = mmap(0, size, PROT_READ | PROT_WRITE, mmapFlags, vfd->fd, 0);
	if (mapped == MAP_FAILED) {
		return NULL;
	}
	return mapped;
}

static void _vfdUnmap(struct VFile* vf, void* memory, size_t size) {
	UNUSED(vf);
	msync(memory, size, MS_SYNC);
	munmap(memory, size);
}
#elif defined(_WIN32)
static void* _vfdMap(struct VFile* vf, size_t size, int flags) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
	if (!size) {
		return NULL;
	}
	int createFlags = PAGE_WRITECOPY;
	int mapFiles = FILE_MAP_COPY;
	if (flags & MAP_WRITE) {
		createFlags = PAGE_READWRITE;
		mapFiles = FILE_MAP_WRITE;
	}
	size_t fileSize;
	struct stat stat;
	if (fstat(vfd->fd, &stat) < 0) {
		return 0;
	}
	fileSize = stat.st_size;
	if (size > fileSize) {
		size = fileSize;
	}
	struct HandleMappingTuple tuple = {0};
	tuple.handle = CreateFileMapping((HANDLE) _get_osfhandle(vfd->fd), 0, createFlags, 0, size & 0xFFFFFFFF, 0);
	tuple.mapping = MapViewOfFile(tuple.handle, mapFiles, 0, 0, size);
	*HandleMappingListAppend(&vfd->handles) = tuple;
	return tuple.mapping;
}

static void _vfdUnmap(struct VFile* vf, void* memory, size_t size) {
	UNUSED(size);
	struct VFileFD* vfd = (struct VFileFD*) vf;
	FlushViewOfFile(memory, size);
	size_t i;
	for (i = 0; i < HandleMappingListSize(&vfd->handles); ++i) {
		if (HandleMappingListGetPointer(&vfd->handles, i)->mapping == memory) {
			UnmapViewOfFile(memory);
			CloseHandle(HandleMappingListGetPointer(&vfd->handles, i)->handle);
			HandleMappingListShift(&vfd->handles, i, 1);
			break;
		}
	}
}
#else
static void* _vfdMap(struct VFile* vf, size_t size, int flags) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (!size) {
		vfd->writable = false;
		return NULL;
	}
	if (flags & MAP_WRITE) {
		vfd->writable = true;
	}
	void* mem = anonymousMemoryMap(size);
	if (!mem) {
		return NULL;
	}
	if (_ctrSyncReady && _ctrSyncThread) {
		LightLock_Lock(&_ctrSyncLock);
		if (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd && _ctrSyncPendingTrailSize == 0 &&
		    size <= _ctrSyncPendingSize) {
			memcpy(mem, _ctrSyncPendingBuf, size);
			LightLock_Unlock(&_ctrSyncLock);
			return mem;
		}
		if (_ctrSyncInFlightFd == vfd->fd && _ctrSyncActiveBuf && _ctrSyncActiveTrailSize == 0 &&
		    size <= _ctrSyncActiveSize) {
			memcpy(mem, _ctrSyncActiveBuf, size);
			LightLock_Unlock(&_ctrSyncLock);
			return mem;
		}
		_ctrSyncDrainVfdLocked(vfd);
		LightLock_Unlock(&_ctrSyncLock);
	}
	if (vfd->hasLogicalPos) {
		if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
			mappedMemoryFree(mem, size);
			return NULL;
		}
		vfd->hasLogicalPos = false;
	}
	off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
	if (pos < 0 || lseek(vfd->fd, 0, SEEK_SET) < 0) {
		mappedMemoryFree(mem, size);
		return NULL;
	}
	size_t done = 0;
	while (done < size) {
		ssize_t r = read(vfd->fd, (uint8_t*) mem + done, size - done);
		if (r < 0) {
			lseek(vfd->fd, pos, SEEK_SET);
			mappedMemoryFree(mem, size);
			return NULL;
		}
		if (r == 0) {
			break;
		}
		done += (size_t) r;
	}
	if (lseek(vfd->fd, pos, SEEK_SET) < 0) {
		mappedMemoryFree(mem, size);
		return NULL;
	}
	return mem;
#else
	if (!size) {
		vfd->writable = false;
		return NULL;
	}
	if (flags & MAP_WRITE) {
		vfd->writable = true;
	}
	void* mem = anonymousMemoryMap(size);
	if (!mem) {
		return NULL;
	}

	off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
	lseek(vfd->fd, 0, SEEK_SET);
	read(vfd->fd, mem, size);
	lseek(vfd->fd, pos, SEEK_SET);
	return mem;
#endif
}

static void _vfdUnmap(struct VFile* vf, void* memory, size_t size) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (vfd->writable && memory && size > 0 && size <= CTR_ASYNC_SYNC_MAX && _ctrSyncEnsure()) {
		LightLock_Lock(&_ctrSyncLock);
		/* Never discard a pending trailing write (e.g. RTC footer): drain first if present */
		if (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd && _ctrSyncPendingTrailSize > 0) {
			_ctrSyncDrainVfdLocked(vfd);
		}
		while ((_ctrSyncHasPending && _ctrSyncPendingFd != vfd->fd) ||
		       (_ctrSyncInFlightFd >= 0 && _ctrSyncInFlightFd != vfd->fd)) {
			CondVar_Wait(&_ctrSyncDoneCond, &_ctrSyncLock);
		}
		if (_ctrSyncPendingCap < size) {
			uint8_t* nb = realloc(_ctrSyncPendingBuf, size);
			if (nb) {
				_ctrSyncPendingBuf = nb;
				_ctrSyncPendingCap = size;
			}
		}
		if (_ctrSyncPendingCap >= size) {
			memcpy(_ctrSyncPendingBuf, memory, size);
			_ctrSyncPendingFd = vfd->fd;
			_ctrSyncPendingSize = size;
			_ctrSyncPendingTrailSize = 0;
			_ctrSyncHasPending = true;
			if (vfd->logicalSize < (ssize_t) size) {
				vfd->logicalSize = (ssize_t) size;
			}
			CondVar_Signal(&_ctrSyncWorkCond);
			LightLock_Unlock(&_ctrSyncLock);
			mappedMemoryFree(memory, size);
			return;
		}
		_ctrSyncDrainVfdLocked(vfd);
		LightLock_Unlock(&_ctrSyncLock);
	}
	_ctrSyncDrainVfd(vfd);
	if (vfd->hasLogicalPos) {
		if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
			vfd->syncError = true;
			mappedMemoryFree(memory, size);
			return;
		}
		vfd->hasLogicalPos = false;
	}
	if (vfd->writable) {
		off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
		if (pos < 0 || lseek(vfd->fd, 0, SEEK_SET) < 0 ||
		    !_ctrWriteAll(vfd->fd, (const uint8_t*) memory, size) ||
		    lseek(vfd->fd, pos, SEEK_SET) < 0) {
			vfd->syncError = true;
		}
	}
	mappedMemoryFree(memory, size);
	return;
#endif
	if (vfd->writable) {
		off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
		lseek(vfd->fd, 0, SEEK_SET);
		write(vfd->fd, memory, size);
		lseek(vfd->fd, pos, SEEK_SET);
	}
	mappedMemoryFree(memory, size);
}
#endif

static void _vfdTruncate(struct VFile* vf, size_t size) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (size > 0 && size <= CTR_ASYNC_SYNC_MAX && (ssize_t) size >= vfd->logicalSize && _ctrSyncEnsure()) {
		LightLock_Lock(&_ctrSyncLock);
		/* Never discard a pending trailing write (e.g. RTC footer): drain first if present */
		if (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd && _ctrSyncPendingTrailSize > 0) {
			_ctrSyncDrainVfdLocked(vfd);
		}
		while ((_ctrSyncHasPending && _ctrSyncPendingFd != vfd->fd) ||
		       (_ctrSyncInFlightFd >= 0 && _ctrSyncInFlightFd != vfd->fd)) {
			CondVar_Wait(&_ctrSyncDoneCond, &_ctrSyncLock);
		}
		if (_ctrSyncPendingCap < size) {
			uint8_t* nb = realloc(_ctrSyncPendingBuf, size);
			if (nb) {
				_ctrSyncPendingBuf = nb;
				_ctrSyncPendingCap = size;
			}
		}
		if (_ctrSyncPendingCap >= size) {
			size_t have = 0;
			if (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd) {
				have = _ctrSyncPendingSize;
			} else if (_ctrSyncInFlightFd == vfd->fd && _ctrSyncActiveBuf && _ctrSyncActiveTrailSize == 0) {
				have = _ctrSyncActiveSize < size ? _ctrSyncActiveSize : size;
				if (have > 0) {
					memcpy(_ctrSyncPendingBuf, _ctrSyncActiveBuf, have);
				}
			} else {
				_ctrSyncDrainVfdLocked(vfd);
				if (vfd->logicalSize > 0) {
					size_t cur = (size_t) vfd->logicalSize;
					if (cur > size) {
						cur = size;
					}
					off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
					if (pos < 0 || lseek(vfd->fd, 0, SEEK_SET) < 0) {
						vfd->syncError = true;
						LightLock_Unlock(&_ctrSyncLock);
						return;
					}
					bool rdOk = _ctrReadAll(vfd->fd, _ctrSyncPendingBuf, cur);
					if (lseek(vfd->fd, pos, SEEK_SET) < 0) {
						rdOk = false;
					}
					if (!rdOk) {
						/* Never zero-fill and overwrite existing save data on read/seek failure */
						vfd->syncError = true;
						LightLock_Unlock(&_ctrSyncLock);
						return;
					}
					have = cur;
				}
			}
			if (have < size) {
				memset(_ctrSyncPendingBuf + have, 0, size - have);
			}
			_ctrSyncPendingFd = vfd->fd;
			_ctrSyncPendingSize = size;
			_ctrSyncPendingTrailSize = 0;
			_ctrSyncHasPending = true;
			vfd->logicalSize = (ssize_t) size;
			CondVar_Signal(&_ctrSyncWorkCond);
			LightLock_Unlock(&_ctrSyncLock);
			return;
		}
		_ctrSyncDrainVfdLocked(vfd);
		LightLock_Unlock(&_ctrSyncLock);
	}
	_ctrSyncDrainVfd(vfd);
	if (vfd->hasLogicalPos) {
		if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
			vfd->syncError = true;
			return;
		}
		vfd->hasLogicalPos = false;
	}
	if (ftruncate(vfd->fd, size) < 0) {
		vfd->syncError = true;
		return;
	}
	vfd->logicalSize = (ssize_t) size;
	return;
#endif
	ftruncate(vfd->fd, size);
}

static ssize_t _vfdSize(struct VFile* vf) {
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (_ctrSyncReady && _ctrSyncThread) {
		LightLock_Lock(&_ctrSyncLock);
		bool active = (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd) || (_ctrSyncInFlightFd == vfd->fd);
		if (active && vfd->logicalSize >= 0) {
			ssize_t sz = vfd->logicalSize;
			LightLock_Unlock(&_ctrSyncLock);
			return sz;
		}
		LightLock_Unlock(&_ctrSyncLock);
	}
#endif
	struct stat stat;
	if (fstat(vfd->fd, &stat) < 0) {
		return -1;
	}
#if defined(__3DS__) && !defined(__LIBRETRO__)
	vfd->logicalSize = stat.st_size;
#endif
	return stat.st_size;
}

static bool _vfdSync(struct VFile* vf, void* buffer, size_t size) {
	UNUSED(buffer);
	UNUSED(size);
	struct VFileFD* vfd = (struct VFileFD*) vf;
#if defined(__3DS__) && !defined(__LIBRETRO__)
	if (buffer && size > 0 && size <= CTR_ASYNC_SYNC_MAX && _ctrSyncEnsure()) {
		LightLock_Lock(&_ctrSyncLock);
		/* Never discard a pending trailing write (e.g. RTC footer): drain first if present */
		if (_ctrSyncHasPending && _ctrSyncPendingFd == vfd->fd && _ctrSyncPendingTrailSize > 0) {
			_ctrSyncDrainVfdLocked(vfd);
		}
		if (_ctrSyncErrorFd == vfd->fd) {
			vfd->syncError = true;
			_ctrSyncErrorFd = -1;
		}
		while ((_ctrSyncHasPending && _ctrSyncPendingFd != vfd->fd) ||
		       (_ctrSyncInFlightFd >= 0 && _ctrSyncInFlightFd != vfd->fd)) {
			CondVar_Wait(&_ctrSyncDoneCond, &_ctrSyncLock);
		}
		if (_ctrSyncPendingCap < size) {
			uint8_t* nb = realloc(_ctrSyncPendingBuf, size);
			if (!nb) {
				_ctrSyncDrainVfdLocked(vfd);
				LightLock_Unlock(&_ctrSyncLock);
				goto sync_fallback;
			}
			_ctrSyncPendingBuf = nb;
			_ctrSyncPendingCap = size;
		}
		memcpy(_ctrSyncPendingBuf, buffer, size);
		_ctrSyncPendingFd = vfd->fd;
		_ctrSyncPendingSize = size;
		_ctrSyncPendingTrailSize = 0;
		_ctrSyncHasPending = true;
		if (vfd->logicalSize < (ssize_t) size) {
			vfd->logicalSize = (ssize_t) size;
		}
		CondVar_Signal(&_ctrSyncWorkCond);
		bool prevErr = vfd->syncError;
		LightLock_Unlock(&_ctrSyncLock);
		return !prevErr;
	}
	if (!_ctrSyncDrainVfd(vfd)) {
		return false;
	}
	if (vfd->hasLogicalPos) {
		if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
			vfd->syncError = true;
			return false;
		}
		vfd->hasLogicalPos = false;
	}
sync_fallback:
	if (vfd->hasLogicalPos) {
		if (lseek(vfd->fd, vfd->logicalPos, SEEK_SET) < 0) {
			vfd->syncError = true;
			return false;
		}
		vfd->hasLogicalPos = false;
	}
	if (buffer && size) {
		off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
		if (pos < 0 || lseek(vfd->fd, 0, SEEK_SET) < 0 ||
		    !_ctrWriteAll(vfd->fd, (const uint8_t*) buffer, size) ||
		    lseek(vfd->fd, pos, SEEK_SET) < 0) {
			vfd->syncError = true;
			return false;
		}
	}
	if (fsync(vfd->fd) != 0) {
		vfd->syncError = true;
		return false;
	}
	return !vfd->syncError;
#endif
#ifndef _WIN32
#ifdef HAVE_FUTIMENS
	futimens(vfd->fd, NULL);
#elif defined(HAVE_FUTIMES)
	futimes(vfd->fd, NULL);
#endif
	if (buffer && size) {
#ifdef _POSIX_MAPPED_FILES
		return msync(buffer, size, MS_ASYNC) == 0;
#else
		off_t pos = lseek(vfd->fd, 0, SEEK_CUR);
		lseek(vfd->fd, 0, SEEK_SET);
		ssize_t res = write(vfd->fd, buffer, size);
		lseek(vfd->fd, pos, SEEK_SET);
		if (res < 0) {
			return false;
		}
#endif
	}
	return fsync(vfd->fd) == 0;
#else
	HANDLE h = (HANDLE) _get_osfhandle(vfd->fd);
	FILETIME ft;
	SYSTEMTIME st;
	GetSystemTime(&st);
	SystemTimeToFileTime(&st, &ft);
	SetFileTime(h, NULL, &ft, &ft);
	if (buffer && size) {
		return FlushViewOfFile(buffer, size);
	}
	return FlushFileBuffers(h);
#endif
}
